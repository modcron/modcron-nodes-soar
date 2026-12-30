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
 * of the kinds of {@link Trouble}: the node's alarm is raised at every failed try, and all but a
 * refused key are tried again for ever with a back-off, skipping the ticks in between. A refused
 * key: see {@link #signIn}.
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

  /** What a poll signs in with; a change of it is what may mend a refused key. */
  interface Credentials {
    String read() throws NodeError;
  }

  /** How a SOAR trigger handles failed polls, for the node descriptions. */
  static final String FAILURES_HELP =
      " A poller polls at once when the server starts or the flow is deployed. Enabled again, it"
          + " polls one interval after the enable and catches up from where it stopped. A trigger"
          + " has no"
          + " error output: a failed poll is written to the node log and tried again. While SOAR"
          + " cannot be reached (no connection, a timeout, throttling, any 5xx) it keeps trying,"
          + " waiting longer each time but at most 1 minute, or 15 minutes when SOAR, or a proxy"
          + " in front of it, answers but not with the records (throttling, any 5xx, an empty"
          + " answer, a web page); meanwhile the node's alarm is raised, and the node log says"
          + " when the outage began and when it ended. An answer without the records is never"
          + " taken for an empty view, so it sends no left and no entered. If a person must"
          + " change something (403: no rights to the table; 404: no such table or REST not"
          + " enabled), the alarm is raised at once and it keeps trying, at most 5 minutes apart,"
          + " so it goes on by itself once that is done. A refused key (401) raises the alarm at"
          + " once. At an interval of 150 seconds or more it keeps trying at every interval. At a shorter"
          + " one it stops after five or more refusals, no sooner than 16 intervals and 331 seconds after"
          + " the first (with 60 seconds, about 21 minutes), as more tries with a refused key can do harm. A"
          + " stopped trigger makes no call while the key stays the same, and goes on by itself"
          + " once the key or the SOAR address is changed. If the key was right all along, reset"
          + " the node, trigger it by hand, or change and deploy its flow. A poll that works clears the"
          + " alarm. If the node's context is full and the saved place cannot be written, the"
          + " alarm says so, the place stays where it was, and the next poll tries again; nothing"
          + " is sent twice."
          + " If the flow has no room, the server makes the poll wait for room or refuses a"
          + " message; a refusal is told: the alarm says so, the place stays where it was, and the"
          + " next poll tries again. Either way nothing is lost.";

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

  /**
   * Refused sign-ins with the same credentials since a poll that worked or got past the sign-in;
   * an outage in between says nothing about the key, so it leaves the count.
   */
  private int refusals;

  /** The first of those counted; null: none. */
  private java.time.Instant refusedSince;

  /** After a refusal: no try with the same credentials before this; null: the next tick. */
  private java.time.Instant nextTry;

  /** Refused at an interval at which the trigger does not stop: the log has said so. */
  private boolean refusedNoEnd;

  private final Credentials credentials;

  private final byte[] salt = new byte[16];

  /** The salted hash of what the poll under way signs in with (null: it cannot be read). */
  private byte[] signingInWith;

  /** The same of the last refused poll. Kept in memory only, not written anywhere. */
  private byte[] refusedWith;

  private java.time.Instant notBefore;
  private Duration every = Duration.ofSeconds(60);

  /** The kind of the last failed poll (null: it worked). */
  private Trouble last;

  /** SOAR refused the key too often: no call until the credentials change, or a poll by hand works. */
  private boolean gaveUp;

  SoarPoller(
      TriggerHost<?> host,
      String service,
      Integer intervalSeconds,
      Credentials credentials,
      Round round) {
    this.host = host;
    this.credentials = credentials;
    new java.security.SecureRandom().nextBytes(salt);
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
      throw new NodeError("The server has no room for this now: " + Why.of(e), e);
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
      // Taken before the poll: a key corrected while it is under way must not pass for the
      // refused one.
      signingInWith = fingerprint();
      if (gaveUp || (nextTry != null && began.isBefore(nextTry))) {
        if (signingInWith == null || java.util.Arrays.equals(signingInWith, refusedWith)) {
          return;
        }
        host.log().info("The key or address of the service '" + service + "' changed: trying again");
        forgetRefusals();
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

  private byte[] fingerprint() {
    try {
      java.security.MessageDigest digest = java.security.MessageDigest.getInstance("SHA-256");
      digest.update(salt);
      return digest.digest(
          credentials.read().getBytes(java.nio.charset.StandardCharsets.UTF_8));
    } catch (NodeError | TriggerDisabled e) {
      return null; // the poll says it; a trigger that waits goes on waiting
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e); // every Java has it
    }
  }

  private void forgetRefusals() {
    refusals = 0;
    refusedSince = null;
    nextTry = null;
    refusedNoEnd = false;
    gaveUp = false;
  }

  /**
   * The server refused a message: the flow has no room or the memory short ({@link Overloaded}).
   * Like a full context: the alarm names it, the place stays where it was, nothing is counted
   * as a failure, and the next poll tries again; the next poll that works clears the
   * alarm (an alarm the round raised earlier in this poll gives way to it).
   */
  private void busy(Overloaded e) {
    keepAlarm = false;
    String text = busyText(e);
    host.log().warn(text);
    raiseUnlessStale(text);
  }

  static String busyText(Overloaded e) {
    String why = Why.of(e).strip();
    while (why.endsWith(".")) {
      why = why.substring(0, why.length() - 1); // in brackets, with no full stop of its own
    }
    return "Polling SOAR was refused room, so it keeps its place and tries again at the next poll ("
        + why
        + ")";
  }

  /**
   * The saved place (or the note of what was sent) could not be written: the node's context is full
   *. Like unreachable storage: the alarm names it, the poll ends with the place where it
   * was, nothing is counted as a failure, and the next poll tries again; the first poll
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
    last = null;
    if (refusedNoEnd) {
      host.log().info("The sign-in at " + service + " is no longer refused");
    }
    forgetRefusals();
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
    Trouble kind = Trouble.of(cause);
    if (kind != last) {
      outageText = null; // another trouble: its own words, the alarm standing meanwhile
    }
    last = kind;
    if (kind == Trouble.SIGN_IN) {
      signIn(what, cause, began);
    } else {
      if (kind == Trouble.OPERATOR) {
        forgetRefusals(); // SOAR took the key, or the settings are what is wrong now
      }
      tryAgainLater(what, cause, began, kind);
    }
  }

  /**
   * SOAR refused the key (401): the alarm is raised at once. At an interval of 150 s or more the
   * polling goes on at every interval. At a shorter one the tries are spread over {@link
   * ReleasedSpan}, and after at least {@link Trouble#REFUSALS_TO_STOP} refusals, with the span
   * over, there is no call until the credentials change. The trigger is not reported as failed:
   * the server would start it again, and it would get no tick to see the change.
   */
  private void signIn(String what, Exception cause, java.time.Instant began) {
    if (!java.util.Arrays.equals(signingInWith, refusedWith)) {
      forgetRefusals(); // the count is of these credentials
    }
    refusedWith = signingInWith;
    refusals++;
    if (refusedSince == null) {
      refusedSince = began;
    }
    notBefore = null; // SOAR answered: what is waited for now is the next try
    if (!ReleasedSpan.ends(every)) {
      String alarm =
          "The sign-in at "
              + service
              + " is still being refused; the trigger tries again every "
              + ReleasedSpan.words(every)
              + ". Correct the table key in Settings \u203a Secrets. ("
              + what
              + ")";
      host.alarm(alarm);
      if (!refusedNoEnd) {
        refusedNoEnd = true;
        host.log().warn(alarm); // once, not at every try
      }
      return;
    }
    Duration elapsed = Duration.between(refusedSince, began);
    if (refusals < Trouble.REFUSALS_TO_STOP || elapsed.compareTo(ReleasedSpan.of(every)) < 0) {
      Duration wait = ReleasedSpan.waitAfter(refusals, elapsed, every);
      nextTry = wait.compareTo(every) > 0 ? began.plus(wait) : null;
      String alarm =
          "The service '" + service + "' may need signing in again (SOAR refused the key): " + what;
      host.alarm(alarm);
      host.log()
          .warn(
              alarm
                  + " (try "
                  + refusals
                  + " of "
                  + Math.max(Trouble.REFUSALS_TO_STOP, refusals + 1)
                  + " before polling stops, next in about "
                  + wait.toSeconds()
                  + " s)");
      return;
    }
    nextTry = null;
    gaveUp = true;
    // What brings it back is among the first 200 characters, all that Modcron shows of an alarm.
    String text =
        "SOAR refused the table key "
            + refusals
            + " times, so the trigger has stopped polling. Correct the table key in Settings"
            + " \u203a Secrets: the trigger then goes on by itself. If the key is right, reset the node.";
    host.alarm(text);
    host.log().error(text, cause);
  }

  /**
   * Any other failure: never stops. Tries again after 2, 4, 8 ... seconds, at most the kind's
   * longest wait, skipping the ticks in between; a warn line per try, one error line when it
   * begins.
   */
  private void tryAgainLater(
      String what, Exception cause, java.time.Instant began, Trouble kind) {
    outageTries++;
    if (outageSince == null) {
      outageSince = began;
    }
    if (outageText == null) {
      outageText = words(what, outageSince, kind, cause);
      outageStarted(outageText, cause);
    } else {
      // Again at every try: an alarm ended meanwhile (the trigger was disabled and enabled)
      // comes back. Raising the same text again writes no event.
      host.alarm(outageText);
    }
    Duration wait =
        kind.wait(outageTries, cause instanceof NodeError e ? Trouble.retryAfter(e) : null);
    // Ticks come every interval: a longer wait skips them until about its end.
    notBefore = wait.compareTo(every) > 0 ? began.plus(wait).minus(every.dividedBy(2)) : null;
    host.log()
        .warn(
            (kind == Trouble.UNREACHABLE ? "Could not reach SOAR" : "Could not read the table")
                + " (try "
                + outageTries
                + ", next in about "
                + Math.max(wait.toSeconds(), every.toSeconds())
                + " s): "
                + what);
  }

  /** The alarm's words for a failure that is tried again. */
  private String words(String what, java.time.Instant began, Trouble kind, Exception cause) {
    if (cause instanceof OddAnswer) {
      return what + "; still trying";
    }
    if (cause instanceof SoarException s && s.status() < 400) {
      return new OddAnswer("the table's records", "HTTP " + s.status(), null).getMessage()
          + "; still trying";
    }
    if (kind == Trouble.OPERATOR) {
      return cause instanceof SoarException s && s.status() == 403
          ? "SOAR refused access ("
              + what
              + "): the key of the service '"
              + service
              + "' may be wrong, or it has no rights to this table; still trying"
          : what + "; still trying";
    }
    return host.node().name()
        + " has not reached SOAR since "
        + HOUR_MINUTE.format(began)
        + " ("
        + what
        + "); still trying";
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
