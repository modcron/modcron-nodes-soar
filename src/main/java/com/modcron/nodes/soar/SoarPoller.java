package com.modcron.nodes.soar;

import com.modcron.kit.Why;
import com.modcron.node.AlreadyBeingTriggered;
import com.modcron.node.ContextFull;
import com.modcron.node.NodeError;
import com.modcron.node.Overloaded;
import com.modcron.node.Registration;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import java.time.Duration;
import java.util.concurrent.locks.ReentrantLock;
import tools.jackson.databind.JsonNode;

/**
 * Calls a round on an interval and handles what goes wrong the same way for every SOAR trigger. The
 * round keeps its own place (a cursor in the node context).
 *
 * <p>Rules: every poll is a tick of the engine's schedule, the poll at start too (so it runs
 * inside the engine's call into the node); a poll does nothing if the one before is still running;
 * a disabled trigger is stopped and keeps its place; enabling starts a new poller, which polls from
 * it one interval after the enable (the engine gives a schedule started by an enable its next run
 * on its beat, never one at once); a server start or a deploy polls at once. A failure is one
 * of three kinds ({@link #trouble}):
 *
 * <ul>
 *   <li>SOAR cannot be reached (no connection, a timeout, 429, any 5xx): never stops. The node's
 *       alarm is raised at every failed try; it tries again with a back-off of up to {@link
 *       #MAX_OUTAGE_WAIT}, skipping the ticks in between; the outage's start and end are in the
 *       node log.
 *   <li>The key or access is refused (401, 403): the alarm is raised at once, polling goes on at
 *       the normal interval, and the trigger is failed after {@link #SAME_FAILURES_TO_FAIL} in a
 *       row.
 *   <li>Anything else (404 no such table, an answer that cannot be read): the trigger is failed
 *       after {@link #SAME_FAILURES_TO_FAIL} polls in a row that fail the same way (the same
 *       status).
 * </ul>
 *
 * <p>Every poll that works clears the alarm.
 */
final class SoarPoller {
  /** One poll of SOAR. */
  interface Round {
    void run(SoarClient client) throws SoarException, NodeError;
  }

  /** The shortest interval a trigger may poll at. */
  static final int MIN_INTERVAL_SECONDS = 5;

  /** False in tests, which call the tick themselves: the first tick is then an interval on. */
  static volatile boolean immediate = true;

  private final TriggerHost<?> host;
  private final String service;
  private final int intervalSeconds;
  private final Round round;
  private final ReentrantLock lock = new ReentrantLock();
  private Registration registration;
  private volatile boolean stopped;

  /** After this many polls in a row that fail the same way, the trigger reports itself failed. */
  static final int SAME_FAILURES_TO_FAIL = 5;

  /** The longest wait between two polls while SOAR cannot be reached. */
  static final Duration MAX_OUTAGE_WAIT = Duration.ofMinutes(15);

  /** How a SOAR trigger handles failed polls, for the node descriptions. */
  static final String FAILURES_HELP =
      " A poller polls at once when the server starts or the flow is deployed. Enabled again, it"
          + " polls one interval after the enable and catches up from where it stopped. A trigger"
          + " has no"
          + " error output: a failed poll is written to the node log and tried again. While SOAR"
          + " cannot be reached (no connection, a timeout, throttling, any 5xx) it keeps trying,"
          + " waiting longer each time but at most 15 minutes; meanwhile the node's alarm is"
          + " raised, and the node log says when the outage began and when it ended. If SOAR"
          + " refuses the key (401) or access (403: a wrong key, or no rights to the table), the"
          + " alarm is raised at once and the trigger is reported as failed after five polls in a"
          + " row. Other errors (404 no such table or REST not enabled, an answer that cannot be"
          + " read) are tried again at the next poll, until the same error comes five polls in a"
          + " row: then the trigger is reported as failed. Either way it then stops polling until"
          + " it is reset or deployed. A poll that works clears the alarm. If the node's context is"
          + " full and the saved place cannot be written, the alarm says so, the place stays where"
          + " it was, the poll does not count towards the five, and the next poll tries again;"
          + " nothing is sent twice."
          + " If the flow is backed up, the server makes the poll wait for room or refuses a"
          + " message; a refusal is told: the alarm says so, the place stays where it was, the poll"
          + " does not count towards the five, and the next poll tries again. Either way nothing"
          + " is lost.";

  /** What kind of failure a poll had. */
  enum Trouble {
    /** SOAR could not be reached, or asked us to slow down: wait and try again, for ever. */
    UNREACHABLE,
    /** SOAR refused the key or access: alarm at once, fail after five in a row. */
    SIGN_IN,
    /** Anything else: fail the trigger when it repeats. */
    STUCK
  }

  private static final java.time.format.DateTimeFormatter HOUR_MINUTE =
      java.time.format.DateTimeFormatter.ofPattern("HH:mm 'UTC'")
          .withZone(java.time.ZoneOffset.UTC);

  // While SOAR cannot be reached (under the lock, in memory): since when, the tries since, and no
  // poll before when.
  private java.time.Instant outageSince;
  private int outageTries;
  private String outageText;

  /** The round raised an alarm this poll ({@link #alarmFromThisPoll}). */
  private boolean keepAlarm;

  /** SOAR refused the key or access: failures of that kind in a row. */
  private int signInTries;

  private java.time.Instant notBefore;
  private Duration every = Duration.ofSeconds(60);

  // Kept in memory; read and written under the lock. A poll only saves its place when it
  // succeeds, so every failure in a row is a failure at the same saved place.
  private String lastFailure;
  private int sameFailures;

  SoarPoller(TriggerHost<?> host, String service, Integer intervalSeconds, Round round) {
    this.host = host;
    this.service = service;
    this.intervalSeconds = intervalSeconds == null ? 60 : intervalSeconds;
    this.round = round;
  }

  void start() {
    int seconds = Math.max(MIN_INTERVAL_SECONDS, intervalSeconds);
    every = Duration.ofSeconds(seconds);
    // The first tick at once (the last run one interval ago), so the poll at start is a tick like
    // the others; after an enable the engine gives it on the schedule's beat instead. A tick due at
    // once from inside start() waits until start() has returned.
    registration =
        host.schedule().every(every, immediate ? host.now().minus(every) : null, run -> poll());
  }

  void stop() {
    stopped = true;
    stopping.countDown();
    // A poll under way (a tick's, the one at start too) is waiting on SOAR or for room in an emit:
    // the engine does not end it, so a stop (a disable, a reset, a deploy) interrupts it, which
    // ends its call. It checks `stopped` before reporting anything, and a stopped listener's host
    // refuses what is left. The poll first, then the schedule (the engine has
    // closed it before a stop already: the order is only a precaution).
    Thread t = polling;
    if (t != null && t != Thread.currentThread()) {
      t.interrupt();
    }
    if (registration != null) {
      registration.close();
      registration = null;
    }
  }

  /** The thread of the poll under way (a tick's or the one at start), or null. */
  private volatile Thread polling;

  boolean stopped() {
    return stopped;
  }

  /** Counted down by {@link #stop}: it ends a wait between the tries of a call at once. */
  private final java.util.concurrent.CountDownLatch stopping =
      new java.util.concurrent.CountDownLatch(1);

  /**
   * Waits between the tries of a SOAR call; a stop ends it at once.
   *
   * @throws InterruptedException if the trigger stops meanwhile (or already has)
   */
  private void pause(long millis) throws InterruptedException {
    if (stopped || stopping.await(millis, java.util.concurrent.TimeUnit.MILLISECONDS)) {
      throw new InterruptedException("The trigger is stopping");
    }
  }

  /**
   * Thrown between two steps of a round once the trigger is stopped, so a long round (many pages,
   * many events) ends soon after a stop and keeps nothing of the plugin alive.
   * Nothing is saved for the step not taken.
   */
  static final class Stopped extends RuntimeException {
    private static final long serialVersionUID = 1L;

    Stopped() {
      super("The trigger was stopped", null, false, false);
    }
  }

  /**
   * One poll now, triggered by hand: the same round, under the same lock, as a scheduled tick, so
   * the saved place moves (or stays, on a failure) exactly as it would for a tick. It runs at once,
   * also while waiting out an outage. Unlike a tick, a failure is thrown for the caller, never
   * reported as the trigger failing; the next tick deals with it as usual. A success ends an
   * outage.
   *
   * @throws AlreadyBeingTriggered if a poll is already running
   * @throws NodeError if the poll failed, or the payload is not null
   */
  void pollByHand(JsonNode payload) throws NodeError {
    if (payload != null) {
      throw new NodeError("This trigger takes no payload");
    }
    if (stopped) {
      throw new NodeError(
          "This trigger has stopped polling; it starts again by itself, or reset it");
    }
    if (!lock.tryLock()) {
      throw new AlreadyBeingTriggered();
    }
    try {
      round.run(SoarClients.of(host, service, this::pause));
      succeeded();
    } catch (SoarException e) {
      host.log().warn(e.describe() + " (triggered by hand)");
      throw new NodeError(e.describe(), e);
    } catch (ContextFull e) {
      String text = contextFullText(e);
      host.log().warn(text + " (triggered by hand)");
      raiseUnlessStale(text);
      throw new NodeError(text, e);
    } catch (Overloaded e) {
      busy(e);
      throw new NodeError("The server is busy: " + Why.of(e), e);
    } catch (Stopped e) {
      throw new NodeError("The trigger was stopped while it polled", e);
    } finally {
      lock.unlock();
    }
  }

  void poll() {
    if (stopped || !lock.tryLock()) {
      return;
    }
    java.time.Instant began = host.now();
    try {
      if (notBefore != null && began.isBefore(notBefore)) {
        return;
      }
      polling = Thread.currentThread();
      round.run(SoarClients.of(host, service, this::pause));
      succeeded();
    } catch (SoarException e) {
      if (!stopped) {
        failedUnlessStale(e.describe(), e, began);
      }
    } catch (NodeError e) {
      if (!stopped) { // a wait ended by stop ends the call too: not a failure of the trigger
        failedUnlessStale(Why.of(e), e, began);
      }
    } catch (ContextFull e) {
      if (!stopped) {
        String text = contextFullText(e);
        host.log().warn(text);
        raiseUnlessStale(text);
      }
    } catch (Overloaded e) {
      // Before TriggerDisabled: Overloaded is one. The flow or the memory is short, not stopped.
      if (!stopped) {
        busy(e);
      }
    } catch (TriggerDisabled e) {
      // A disabled trigger refuses; the place is kept and the poll goes on later.
    } catch (Stopped e) {
      // Stopped part-way: nothing more to do.
    } finally {
      polling = null;
      lock.unlock();
    }
  }

  /**
   * The server refused a message: the flow is backed up or the memory short ({@link Overloaded}).
   * Like a full context: the alarm names it, the place stays where it was, nothing is counted
   * towards the stuck rule, and the next poll tries again; the next poll that works clears the
   * alarm (an alarm the round raised earlier in this poll gives way to it).
   */
  private void busy(Overloaded e) {
    keepAlarm = false;
    String text = busyText(e);
    host.log().warn(text);
    raiseUnlessStale(text);
  }

  static String busyText(Overloaded e) {
    return "The server is busy ("
        + Why.of(e)
        + "): the trigger's place stays where it was, and the next poll tries again";
  }

  /**
   * The saved place (or the note of what was sent) could not be written: the node's context is full
   *. Like unreachable storage: the alarm names it, the poll ends with the place where it
   * was, nothing is counted towards the stuck rule, and the next poll tries again; the first poll
   * that works clears the alarm.
   */
  private static String contextFullText(ContextFull e) {
    return "Context is full: the trigger's place could not be saved; it stays where it was, and"
        + " the next poll tries again (events already sent are not sent again while the node"
        + " runs). Free room in the context or raise modcron.context.memory. "
        + Why.of(e);
  }

  /** The alarm, unless the listener went stale meanwhile (its host then refuses). */
  private void raiseUnlessStale(String text) {
    try {
      host.alarm(text);
    } catch (TriggerDisabled stale) {
      // the new listener polls on
    }
  }

  /**
   * As {@link #failed}; but if the listener went stale meanwhile (a reset or deploy), its host
   * refuses the alarm or the failure with TriggerDisabled: nothing more to do, and no uncaught
   * exception is left on the poll's thread.
   */
  private void failedUnlessStale(String what, Exception cause, java.time.Instant began) {
    try {
      failed(what, cause, began);
    } catch (TriggerDisabled stale) {
      // the new listener polls on
    }
  }

  /** What kind of failure this is; see {@link Trouble}. */
  static Trouble trouble(Exception e) {
    if (e instanceof SoarException s) {
      return switch (s.status()) {
        case 401, 403 -> Trouble.SIGN_IN;
        default -> s.status() == 429 || s.status() >= 500 ? Trouble.UNREACHABLE : Trouble.STUCK;
      };
    }
    // A call that could not be made or lost its answer is kept as the cause of the error the
    // client throws: the kind of failure is read from that, not from how its words begin.
    for (Throwable t = e; t != null; t = t.getCause()) {
      if (t instanceof SoarClient.Unsent || t instanceof SoarClient.Lost) {
        return Trouble.UNREACHABLE;
      }
      if (t.getCause() == t) break;
    }
    return Trouble.STUCK;
  }

  /** SOAR answered: an outage, if there was one, is over. */
  private void reached() {
    if (outageSince != null) {
      long minutes = Duration.between(outageSince, host.now()).toMinutes();
      outageEnded(
          host.node().name()
              + " reached SOAR again after "
              + (minutes < 1
                  ? "less than a minute"
                  : minutes + " minute" + (minutes == 1 ? "" : "s")));
      notBefore = null; // the outage's back-off is over too
    }
    outageSince = null;
    outageTries = 0;
    outageText = null;
  }

  /** After a poll that worked: the counts start again, an outage is over, the alarm cleared. */
  private void succeeded() {
    reached();
    notBefore = null;
    lastFailure = null;
    sameFailures = 0;
    signInTries = 0;
    if (keepAlarm) {
      keepAlarm = false; // raised by this poll: it stays until a poll that does not raise it
    } else {
      host.clearAlarm();
    }
  }

  /**
   * Called by the round: something the operator must know although the poll works (a view over the
   * record limit). Raises the node's alarm, with a warn line; it stays while polls keep raising it,
   * and the first poll that works without raising it clears it.
   */
  void alarmFromThisPoll(String text) {
    host.alarm(text);
    host.log().warn(text);
    keepAlarm = true;
  }

  private void failed(String what, Exception cause, java.time.Instant began) {
    keepAlarm = false;
    Trouble trouble = trouble(cause);
    if (trouble != Trouble.UNREACHABLE) {
      reached(); // it answered, if with an error: the outage is over
    }
    if (trouble != Trouble.SIGN_IN) {
      signInTries = 0;
    }
    switch (trouble) {
      case SIGN_IN -> signIn(what, cause);
      case UNREACHABLE -> unreachable(what, cause, began);
      case STUCK -> failedAgain(what, cause);
    }
  }

  /**
   * SOAR refused the key (401) or access (403): the alarm is raised at once and polling goes on at
   * the normal interval; after {@link #SAME_FAILURES_TO_FAIL} in a row the trigger is failed.
   */
  private void signIn(String what, Exception cause) {
    signInTries++;
    // A 403 has two causes SOAR does not tell apart; a 401 is a key SOAR does not know.
    boolean forbidden = cause instanceof SoarException s && s.status() == 403;
    String alarm =
        forbidden
            ? "SOAR refused access ("
                + what
                + "): the key of the service '"
                + service
                + "' may be wrong, or it has no rights to this table"
            : "The service '"
                + service
                + "' may need signing in again (SOAR refused the key): "
                + what;
    host.alarm(alarm);
    notBefore = null;
    if (signInTries < SAME_FAILURES_TO_FAIL) {
      host.log()
          .warn(
              alarm
                  + " ("
                  + signInTries
                  + " of "
                  + SAME_FAILURES_TO_FAIL
                  + " before the trigger fails)");
      return;
    }
    String text =
        forbidden
            ? alarm + ". Polling has stopped; fix it, then reset or deploy the node"
            : "The service '"
                + service
                + "' needs signing in again (SOAR refused the key): "
                + what
                + ". Polling has stopped; fix the key, then reset or deploy the node";
    host.log().error(text, cause);
    stop();
    host.fail(new IllegalStateException(text, cause));
  }

  /**
   * SOAR cannot be reached: never stops. Tries again after 2, 4, 8 ... seconds, at most {@link
   * #MAX_OUTAGE_WAIT}, skipping the ticks in between; a warn line per try, one error line when the
   * outage begins. It does not count towards {@link #SAME_FAILURES_TO_FAIL}.
   */
  private void unreachable(String what, Exception cause, java.time.Instant began) {
    outageTries++;
    if (outageSince == null) {
      outageSince = began;
      outageText =
          host.node().name()
              + " has not reached SOAR since "
              + HOUR_MINUTE.format(began)
              + " ("
              + what
              + "); still retrying";
      outageStarted(outageText, cause);
    } else {
      // Again at every try: an alarm ended meanwhile (the trigger was disabled and enabled)
      // comes back. Raising the same text again writes no event.
      host.alarm(outageText);
    }
    long seconds = 1L << Math.min(outageTries, 20);
    Duration wait =
        seconds >= MAX_OUTAGE_WAIT.toSeconds() ? MAX_OUTAGE_WAIT : Duration.ofSeconds(seconds);
    // Ticks come every interval: a longer wait skips them until about its end.
    notBefore = wait.compareTo(every) > 0 ? began.plus(wait).minus(every.dividedBy(2)) : null;
    host.log()
        .warn(
            "Could not reach SOAR (try "
                + outageTries
                + ", next in about "
                + Math.max(wait.toSeconds(), every.toSeconds())
                + " s): "
                + what);
  }

  /**
   * A poll that failed in a way that may pass: tried again, until it keeps failing the same way. A
   * poll only saves its place when it succeeds, so every failure in a row is at the same place.
   */
  private void failedAgain(String what, Exception cause) {
    String key = errorKey(cause);
    sameFailures = key.equals(lastFailure) ? sameFailures + 1 : 1;
    lastFailure = key;
    if (sameFailures >= SAME_FAILURES_TO_FAIL) {
      host.log()
          .error(what + ". Failed " + sameFailures + " times in a row; polling stops.", cause);
      stop();
      host.fail(
          new IllegalStateException(
              "Polling stopped after "
                  + sameFailures
                  + " failures in a row at the same place: "
                  + what,
              cause));
    } else {
      host.log().warn(what + ". Trying again at the next poll.");
    }
  }

  /**
   * What makes two failures "the same error": SOAR's status (its answers have no error code, and
   * the message may carry a request id); for other errors their kind and the text before the first
   * colon.
   */
  static String errorKey(Exception e) {
    if (e instanceof SoarException s) {
      return "soar " + s.status();
    }
    String m = e.getMessage() == null ? "" : e.getMessage();
    int colon = m.indexOf(':');
    return e.getClass().getName() + ": " + (colon < 0 ? m : m.substring(0, colon));
  }

  /**
   * The service has not been reached since the first failed try: the node's alarm is raised (it
   * shows under alarms, with an event) and one error line is written, for the whole outage.
   */
  private void outageStarted(String text, Throwable cause) {
    host.alarm(text);
    host.log().error(text, cause);
  }

  /** The service was reached again: the alarm ends, and one info line is written. */
  private void outageEnded(String text) {
    host.clearAlarm();
    host.log().info(text);
  }
}
