package com.modcron.nodes.soar;

import com.modcron.kit.CallFailed;
import com.modcron.kit.Why;
import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.node.NodeError;
import com.modcron.node.Overloaded;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * One running event trigger (SOAR Group In, SOAR Datatable In (integration)): its place in SOAR's
 * event stream, saved after each hand-over, its queue of pages and the thread that hands them
 * over. A node type gives what is its own: what it wants of the stream, which events go into the
 * flow and their payload, and its words.
 */
abstract class EventReader implements EventStream.Member {
  /** The first SOAR with the event stream. */
  static final String FIRST_VERSION = "1.4.13";

  /** The node context key of the node's place in SOAR's stream. */
  static final String PLACE_KEY = "streamPosition";

  /** The node context key of what the node has still to read of entries SOAR did not know. */
  static final String BEHIND_KEY = "behind";

  /** After this many failed tries to read what was posted meanwhile, it is told as missed. */
  static final int CATCH_UP_TRIES = 5;

  /** The status line from the node's start until its place in SOAR's event stream is set. */
  static final String STARTING = "Starting…";

  /** The status line once the place is set: the node receives what comes after. */
  static final String LISTENING = "Listening";

  /** The version of the saved place's shape. */
  static final int PLACE_VERSION = 1;

  /** Pages a node holds that it has not handed over yet; when full it steps out. */
  static final int QUEUE = 4;

  /** How long a node waits after the flow refused a message: from 5 s, doubling, at most 60 s. */
  static final Duration BUSY_FIRST = Duration.ofSeconds(5);

  static final Duration BUSY_MAX = Duration.ofSeconds(60);

  /** How long a stop waits for a message handed over to be saved, then for the node's thread. */
  static final Duration STOP_WAIT = Duration.ofSeconds(5);

  /**
   * How long the alarm says at least that messages may have been missed in an entry;
   * then the next good poll ends it. The next poll alone can be milliseconds away.
   */
  static volatile Duration missedShown = Duration.ofMinutes(1);

  /** Tests only: when set, every wait of an event trigger is this long instead. */
  static volatile Duration testWait;

  /** What an event node does when SOAR cannot be read, for the node descriptions. */
  static final String TROUBLE_HELP =
      " cannot be reached it keeps trying, at most a minute apart, with its alarm raised. While"
          + " SOAR, or a proxy in front of it, answers but not with its events (429, any 5xx, an"
          + " empty answer, a web page) it waits longer each time, at most 15 minutes, or as long as"
          + " the answer asks (a 429 just after a restart is first tried again quietly for a"
          + " minute). It keeps its place meanwhile and goes on from there, so nothing is missed."
          + " What a person must change (the capability switched off, named; a SOAR that is too"
          + " old; a service that is missing or has no address or key) raises the alarm, and the"
          + " node keeps asking and goes on by itself once it is changed. A refused key (401) does not stop it either: it tries again every minute,"
          + " with the alarm raised, and takes a key corrected in the service by itself.";

  static final String NEWER =
      "This flow was last run by a newer SOAR plugin: update the plugin, or reset the node to"
          + " start from now.";

  static final String HOW_TO_CLEAR = " Reset the node, or change and deploy its flow, to clear this alarm.";

  // ---- the saved place ----

  /** What a saved place says when it is read at start. */
  enum Saved {
    /** No place yet: start from now. */
    NONE,
    /** A place on this SOAR. */
    HERE,
    /** A place on another SOAR address: it means nothing here, start from now. */
    OTHER_SOAR,
    /** Written by a newer plugin: refuse to guess. */
    NEWER
  }

  /** A saved place read: what it is, and the position when it is {@link Saved#HERE}. */
  record Read(Saved what, EventStream.Position position) {}

  /** Reads the saved place for the SOAR at {@code soar} (the integration API's base address). */
  static Read read(JsonNode saved, String soar) {
    if (saved == null || !saved.isObject()) {
      return new Read(Saved.NONE, EventStream.Position.FRESH);
    }
    int v = saved.path("v").asInt(0);
    if (v > PLACE_VERSION) {
      return new Read(Saved.NEWER, EventStream.Position.FRESH);
    }
    if (!soar.equals(saved.path("soar").asString(""))) {
      return new Read(Saved.OTHER_SOAR, EventStream.Position.FRESH);
    }
    JsonNode after = saved.get("after");
    if (after == null || after.isNull()) {
      return new Read(Saved.NONE, EventStream.Position.FRESH);
    }
    JsonNode last = saved.get("lastId");
    Long lastId = last != null && last.canConvertToLong() ? last.asLong() : null;
    return new Read(Saved.HERE, new EventStream.Position(after.deepCopy(), lastId));
  }

  /** The saved place's shape, version {@value #PLACE_VERSION}. */
  static ObjectNode place(String soar, EventStream.Position p) {
    ObjectNode o = Json.MAPPER.createObjectNode();
    o.put("v", PLACE_VERSION);
    o.put("soar", soar);
    o.set("after", p.after());
    if (p.lastId() == null) {
      o.putNull("lastId");
    } else {
      o.put("lastId", p.lastId());
    }
    return o;
  }

  /** Whether SOAR's version is older than the first with events; false when it cannot be read. */
  static boolean older(String version, String than) {
    int[] a = parts(version);
    int[] b = parts(than);
    if (a == null || b == null) {
      return false;
    }
    for (int i = 0; i < 3; i++) {
      if (a[i] != b[i]) {
        return a[i] < b[i];
      }
    }
    return false;
  }

  private static int[] parts(String v) {
    if (v == null) {
      return null;
    }
    java.util.regex.Matcher m =
        java.util.regex.Pattern.compile("^v?(\\d+)\\.(\\d+)(?:\\.(\\d+))?").matcher(v.strip());
    if (!m.find()) {
      return null;
    }
    return new int[] {
      Integer.parseInt(m.group(1)),
      Integer.parseInt(m.group(2)),
      m.group(3) == null ? 0 : Integer.parseInt(m.group(3))
    };
  }


  protected final TriggerHost<?> host;
  private final CountDownLatch stopping = new CountDownLatch(1);
  private final BlockingQueue<EventStream.Page> queue = new ArrayBlockingQueue<>(QUEUE);
  private volatile boolean stopped;
  private volatile Thread worker;
  protected SoarIntegrationService service;
  protected String soar;
  private EventStream stream;

  // Under `this`: the place saved (or in memory, when the context refused it), the place once
  // what is queued is handed over, whether it takes pages, and its groups.
  private EventStream.Position saved;
  private EventStream.Position planned;
  private boolean ready;
  private Set<String> entries;
  /** Entries SOAR does not know now, each with its name in words. */
  private final java.util.Map<String, String> unknown = new java.util.TreeMap<>();

  /** Names SOAR's list did not have when the node looked them up: looked up again later. */
  private final Set<String> notFound = new TreeSet<>();

  private long lookedUpAt;

  private long notFoundSince;

  /**
   * What the node has still to read of an entry the shared poll left out: from {@code from} (the
   * node's place then) to the event {@code until}, where the shared poll has it again (null: not
   * yet). {@code since}: when it was left out.
   */
  record Behind(Instant since, EventStream.Position from, Long until) {}

  /**
   * By entry, or by name for one SOAR's list does not have. Beside the node's place, which goes on
   * with its other entries; kept in the node's context, so a restart loses nothing of it.
   */
  private final java.util.Map<String, Behind> behind = new java.util.TreeMap<>();

  private int catchUpTries;

  private long catchUpNext = System.nanoTime();

  // The alarm: one that stays until a reset or deploy (missed events, unknown groups, a full
  // context), and the trouble of the last poll.
  private String gapWords;
  private int epoch;
  private String troubleWords;

  /** That messages may have been missed in an entry, and since when that is shown. */
  private String missedWords;

  private long missedSince;
  private String contextWords;

  /** The start check raised an alarm: the first good poll ends it. */
  private boolean checkAlarm;
  private Duration busyWait = BUSY_FIRST;

  EventReader(TriggerHost<?> host) {
    this.host = host;
  }

  // ---- what a node type gives ----

  /** The name of the service the node's config names. */
  protected abstract String serviceName();

  /** The capability its events need, such as events.group-messages. */
  protected abstract String capability();

  /**
   * What it wants of its type (null: every one), set before it joins; false, with {@link #failed}
   * called: ask again later. Called again while SOAR does not know a name ({@link #missing}).
   */
  protected abstract boolean resolve() throws InterruptedException;

  /** Whether an event goes into the flow (its type, its entries, the node's options). */
  protected abstract boolean wanted(JsonNode e);

  /** The message's payload for an event it wants. */
  protected abstract ObjectNode payload(JsonNode e);

  /** The message's tags. */
  protected abstract Set<String> tags();

  /** What it follows, in words: 'client-x', or every group. */
  protected abstract String following();

  /** An entry SOAR does not know, in words: a group's name (and id), a table:view. */
  protected abstract String shown(String entry);

  /** The words for the entries SOAR does not know. */
  protected abstract String unknownWords(String unknown);

  /** What the node sends, as a plural noun starting with a capital: Messages, Changes. */
  protected abstract String what();

  /** Called once at start with the node's context, before it reads anything. */
  protected void started(Context ctx) {}

  /** The first SOAR with this node's events, for a SOAR that does not say which it has. */
  protected String firstVersion() {
    return FIRST_VERSION;
  }

  /**
   * Called on the node's thread after the start check, before it joins the stream: false, with
   * {@link #failed} called, when the node cannot run now; it is called again later. May call SOAR.
   */
  protected boolean admit() throws InterruptedException {
    return true;
  }

  /**
   * Called after the node left the stream: when it stops, and before it starts again with another
   * key or address.
   */
  protected void left() {}

  /** Whether the node is stopping for good. */
  protected final boolean isStopped() {
    return stopped;
  }

  /** What it wants, as {@link #resolve} found it: null for every one. */
  protected final synchronized Set<String> wantedEntries() {
    return entries;
  }

  /** Sets what it wants (null: every one). */
  protected final synchronized void entries(Set<String> e) {
    entries = e == null ? null : new LinkedHashSet<>(e);
  }

  /**
   * The names SOAR's list does not have, as {@link #resolve} found them (empty: none): left out,
   * with the alarm, and looked up again later.
   */
  protected final void missing(java.util.Collection<String> names) {
    boolean changed;
    synchronized (this) {
      changed = !notFound.equals(new TreeSet<>(names));
      lookedUpAt = System.nanoTime();
      if (notFound.isEmpty()) {
        notFoundSince = lookedUpAt;
      }
      notFound.clear();
      notFound.addAll(names);
      if (!saved.fresh() && !notFound.isEmpty()) {
        // Not there at this look: what is posted once it is there comes after this place.
        for (String name : notFound) {
          behind.put(name, new Behind(Instant.now(), saved, null));
        }
        saveBehind();
      }
    }
    if (changed) {
      if (!names.isEmpty()) {
        host.log().warn(unknownWords());
      }
      showAlarm();
    }
  }

  /** A name is in SOAR's list, as this entry: what the node has to read of it goes by the entry. */
  protected final synchronized void found(String name, String entry) {
    Behind b = behind.remove(name);
    if (b != null) {
      behind.put(entry, b);
      saveBehind();
    }
  }

  // Failures while starting, on the node's thread only.
  private int startTries;
  private Duration startWait = Duration.ZERO;

  /** SOAR refuses the key: the node watches its service for another one. */
  private volatile boolean keyRefused;

  /** How often a node waiting to start with a refused key looks at its service. */
  private static final Duration keyLook = Duration.ofSeconds(5);

  /**
   * A step of the start failed: the alarm says so, and the step is tried again after the wait for
   * this kind of failure.
   */
  protected final void failed(String words, Trouble kind, Duration retryAfter) {
    startTries++;
    startWait =
        kind == Trouble.SIGN_IN ? EventStream.REFUSED_WAIT : kind.wait(startTries, retryAfter);
    if (kind == Trouble.SIGN_IN) {
      refused(words);
    } else {
      trouble(words);
    }
  }

  /** A step of the start that may be tried again. */
  private interface Step {
    boolean done() throws InterruptedException;
  }

  /**
   * Tries a step until it is done; false when the node stopped, or its service has another key or
   * address (the start then begins again with that).
   */
  private boolean untilDone(Step step) throws InterruptedException {
    while (!stopped) {
      if (step.done()) {
        return !stopped;
      }
      // It is not starting: its alarm says what it waits for.
      StatusLine.state(host, null);
      if (!keyRefused) {
        pause(startWait);
        continue;
      }
      for (Duration left = startWait; left.isPositive(); left = left.minus(keyLook)) {
        pause(left.compareTo(keyLook) < 0 ? left : keyLook);
        if (serviceChanged()) {
          return false;
        }
      }
    }
    return false;
  }

  /** Whether, the key being refused, the service now has another key or address. */
  private boolean serviceChanged() {
    if (!keyRefused) {
      return false;
    }
    try {
      return !Integration.service(host, serviceName()).equals(service);
    } catch (NodeError unusable) {
      return false; // nothing to try: it goes on as it is
    }
  }

  /**
   * Takes the service as it is now: out of the old key's stream and whatever it held under the old
   * key, then on from the saved place.
   */
  private void takeNewService() {
    SoarIntegrationService now;
    try {
      now = Integration.service(host, serviceName());
    } catch (NodeError changedAgain) {
      return;
    }
    stepOut();
    left();
    startTries = 0;
    String base = Integration.base(now.url());
    synchronized (this) {
      ready = false;
      if (!base.equals(soar)) {
        saved = EventStream.Position.FRESH; // a place means nothing on another SOAR
        planned = saved;
        behind.clear();
      }
    }
    service = now;
    soar = base;
    host.log().info("The key or address of the service '" + serviceName() + "' changed: trying again");
  }

  void start() {
    try {
      service = Integration.service(host, serviceName());
    } catch (NodeError e) {
      failed(e.getMessage(), Trouble.OPERATOR, null);
      if (!Support.blank(serviceName())) {
        // A person must add the service or fill it in; the node looks again now and then, so
        // it starts once that is done, without a reset. None chosen: only a changed deploy can.
        worker = Thread.ofVirtual().name("soar-events-" + type()).start(this::awaitService);
      }
      return;
    }
    begin();
  }

  /** Looks the service up again after each wait until it is usable, then starts the node. */
  private void awaitService() {
    try {
      while (true) {
        pause(startWait);
        try {
          service = Integration.service(host, serviceName());
          break;
        } catch (NodeError e) {
          failed(e.getMessage(), Trouble.OPERATOR, null);
        }
      }
    } catch (InterruptedException stopping) {
      return;
    } catch (TriggerDisabled replaced) {
      return;
    }
    try {
      if (!stopped) {
        begin();
      }
    } catch (TriggerDisabled replaced) {
      // a replaced instance: the new one starts by itself
    }
  }

  /** The start once the service is usable: the saved place, then the reading on its own thread. */
  private void begin() {
    soar = Integration.base(service.url());
    Context ctx = host.context(Context.Level.NODE);
    Read r = read(ctx.get(PLACE_KEY), soar);
    switch (r.what()) {
      case NEWER -> {
        host.log().warn(NEWER);
        host.alarm(NEWER);
        return;
      }
      case OTHER_SOAR ->
          host.log()
              .info(
                  "Where this node stopped reading is on another SOAR address: it starts from now on "
                      + Integration.base(service.url()).replace(Integration.API, ""));
      default -> {}
    }
    synchronized (this) {
      saved = r.position();
      planned = saved;
    }
    readBehind(ctx.get(BEHIND_KEY));
    StatusLine.state(host, STARTING);
    started(ctx);
    worker = Thread.ofVirtual().name("soar-events-" + type()).start(this::run);
  }

  void stop() {
    stopped = true;
    StatusLine.clear(host);
    stopping.countDown();
    EventStream s = stream;
    if (s != null) {
      s.leave(this);
    }
    Thread t = worker;
    if (t != null && t != Thread.currentThread()) {
      // A message handed over is saved before the node stops (what stop saves still counts),
      // so a restart does not send it again; a hand-over that waits for room is ended.
      try {
        if (handing) {
          t.join(STOP_WAIT.toMillis());
        }
        t.interrupt();
        t.join(STOP_WAIT.toMillis());
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    // The place again, from stop itself: the engine may refuse a change from the node's own
    // thread once the node is being replaced, but what stop saves counts.
    EventStream.Position last;
    synchronized (this) {
      last = saved;
    }
    if (soar != null && last != null && !last.fresh()) {
      try {
        host.context(Context.Level.NODE).set(PLACE_KEY, place(soar, last));
      } catch (ContextFull | TriggerDisabled e) {
        // kept as it was: at least once across this stop
      }
      saveBehind();
    }
    left();
  }

  /** True from just before an emit until its place is saved. */
  private volatile boolean handing;

  /**
   * The node's own reading, on its thread: this thread must not end while the node runs, or the
   * node would listen to nothing, unsaid. What the reading throws is told in the alarm, and after
   * a wait it starts again from the saved place; should anything end the thread otherwise (an
   * {@link Error}, which goes on to the thread's end unchanged), the alarm says so and a fresh
   * thread reads again after the wait.
   */
  private void run() {
    boolean ended = false;
    try {
      while (!stopped) {
        try {
          read();
          break;
        } catch (RuntimeException e) {
          stepOut();
          try {
            failed("Reading SOAR's events failed: " + Why.of(e), Trouble.OPERATOR, null);
          } catch (RuntimeException notNow) {
            // not even the alarm: tried again after the wait all the same
          }
          try {
            pause(EventStream.REFUSED_WAIT);
          } catch (InterruptedException stopping) {
            break;
          }
        }
      }
      ended = true;
    } finally {
      if (!ended && !stopped) {
        again();
      }
    }
  }

  /** Leaves the stream and drops what it held, to start the reading again from the saved place. */
  private void stepOut() {
    EventStream s = stream;
    stream = null;
    if (s != null) {
      s.leave(this);
    }
    synchronized (this) {
      queue.clear();
      planned = saved;
    }
  }

  /** What the alarm says when the node's reading thread ended unexpectedly. */
  static final String ENDED = EventStream.ENDED;

  /** After the reading thread ended unexpectedly: the alarm, and a fresh thread after the wait. */
  private void again() {
    try {
      stepOut();
      failed(ENDED, Trouble.OPERATOR, null);
    } catch (RuntimeException notNow) {
      // the fresh thread says it again if the trouble stays
    }
    worker =
        Thread.ofVirtual()
            .name("soar-events-" + type())
            .start(
                () -> {
                  try {
                    pause(EventStream.REFUSED_WAIT);
                  } catch (InterruptedException stopping) {
                    return;
                  }
                  run();
                });
  }

  private void read() {
    try {
      while (!stopped && follow()) {
        takeNewService();
      }
    } catch (InterruptedException | Stopped e) {
      // stopping
    } catch (TriggerDisabled e) {
      // a replaced instance: the new one goes on from the saved place
    }
  }

  /** Starts on the service and takes its events; true when the service has another key now. */
  private boolean follow() throws InterruptedException {
      if (!untilDone(this::check) || !untilDone(this::admit) || !untilDone(this::resolve)) {
        return !stopped; // else the service changed
      }
      if (startTries > 0) {
        fine(); // what failed while starting works now; the poll says what does not
      }
      synchronized (this) {
        ready = entries == null || !entries.isEmpty();
      }
      if (stopped) {
        return false;
      }
      boolean wildcard = false;
      if (EventStream.RECORD.equals(type()) && wantedEntries() == null) {
        JsonNode caps = null;
        try {
          caps = Integration.Shared.capabilities(host, service);
        } catch (NodeError | Overloaded e) {
          // an older SOAR then: its own poll
        }
        wildcard = EventStream.tablesWildcard(caps);
        if (!wildcard) {
          host.log().debug("This SOAR cannot ask for every table beside a view in one poll: this node has a poll of its own");
        }
      }
      stream = EventStream.join(service, this, wildcard);
      if (stopped) {
        stream.leave(this);
        return false;
      }
      if (!position().fresh()) {
        StatusLine.state(host, LISTENING);
      }
      while (!stopped) {
        EventStream.Page p = queue.poll(1, TimeUnit.SECONDS);
        if (p != null) {
          noteBehind(p);
          catchUp();
          hand(p);
        } else {
          catchUp();
          lookUpAgain();
          stepBackIn();
        }
        if (serviceChanged()) {
          return true;
        }
      }
      return false;
  }

  /** A name SOAR's list did not have is looked up again now and then: it may be there by now. */
  private void lookUpAgain() throws InterruptedException {
    synchronized (this) {
      if (notFound.isEmpty()
          || System.nanoTime() - lookedUpAt < EventStream.unknownWaitNanos(notFoundSince)) {
        return;
      }
      lookedUpAt = System.nanoTime();
    }
    Set<String> before = wantedEntries();
    if (resolve() && !java.util.Objects.equals(before, wantedEntries())) {
      Set<String> found = new TreeSet<>(wantedEntries());
      found.removeAll(before);
      isBack(found.stream().map(this::shown).toList());
      stream.nudge(this);
    }
  }

  /** After the queue overflowed: once it is empty, it steps back in from where it is. */
  private void stepBackIn() {
    boolean nudge = false;
    synchronized (this) {
      if (!ready && queue.isEmpty() && (entries == null || !entries.isEmpty()) && !holding) {
        planned = saved;
        ready = true;
        nudge = true;
      }
    }
    if (nudge && stream != null) {
      stream.nudge(this);
    }
  }

  private boolean holding;

  /** The start check: SOAR's version and capabilities. False when the node cannot run. */
  private boolean check() {
    // SOAR's age first (from the answer every node of the service shares), so a SOAR from
    // before events is never told it has switched the capability off.
    JsonNode caps;
    try {
      caps = Integration.Shared.capabilities(host, service);
    } catch (NodeError e) {
      if (Trouble.of(e) == Trouble.SIGN_IN) {
        // Not one call more with this key now: each is a sign-in.
        failed(e.getMessage().replace(service.key().strip(), "*****"), Trouble.SIGN_IN, null);
        return false;
      }
      caps = null;
    } catch (Overloaded e) {
      caps = null;
    }
    if (caps != null) {
      String version = caps.path("serverVersion").asString("");
      boolean listed = false;
      for (JsonNode cap : caps.path("capabilities")) {
        listed |= capability().equals(cap.path("id").asString(""));
      }
      // A SOAR that lists the capability has events, whatever its version says (a build before
      // the release). One that says which capabilities are switched off (`disabled`) and names
      // it in neither list is too old; without that list, one older than the first with events.
      boolean switchedOff = false;
      for (JsonNode d : caps.path("disabled")) {
        switchedOff |= capability().equals(d.asString(""));
      }
      boolean tooOld =
          caps.path("disabled").isArray()
              ? !listed && !switchedOff
              : !listed && older(version, firstVersion());
      if (tooOld) {
        String words =
            FIRST_VERSION.equals(firstVersion())
                ? "This SOAR (" + version + ") has no events: it needs " + FIRST_VERSION + " or later"
                : "This SOAR ("
                    + version
                    + ") has no '"
                    + Capabilities.title(capability())
                    + "': it needs "
                    + firstVersion()
                    + " or later";
        failed(words, Trouble.OPERATOR, null);
        return false;
      }
    }
    JsonNode checked = Integration.check(host, serviceName(), Set.of(capability()));
    boolean on = false;
    if (checked != null) {
      for (JsonNode cap : checked.path("capabilities")) {
        on |= capability().equals(cap.path("id").asString(""));
      }
    }
    if (!on) {
      // The capability is off (or SOAR could not be asked): the alarm says so, and the node
      // tries again by itself, but it is not starting.
      StatusLine.state(host, null);
      synchronized (this) {
        checkAlarm = true;
      }
    }
    return true; // anything else wrong, the poll says
  }

  /** The words for every entry SOAR does not know. */
  private synchronized String unknownWords() {
    Set<String> all = new TreeSet<>(notFound);
    all.addAll(unknown.values());
    return unknownWords(String.join(", ", all));
  }

  /** Waits; a stop ends it at once. */
  protected final void pause(Duration d) throws InterruptedException {
    Duration w = testWait != null ? testWait : d;
    if (stopped || stopping.await(w.toMillis(), TimeUnit.MILLISECONDS)) {
      throw new InterruptedException("The node is stopping");
    }
  }

  /** Thrown when the node stops part-way through a page. */
  private static final class Stopped extends RuntimeException {
    private static final long serialVersionUID = 1L;

    Stopped() {
      super(null, null, false, false);
    }
  }

  // ---- handing a page over ----

  private void hand(EventStream.Page page) throws InterruptedException {
    EventStream.Position start;
    int mine;
    synchronized (this) {
      start = saved;
      mine = epoch;
    }
    EventStream.Position at = start;
    for (JsonNode e : page.events()) {
      if (stopped) {
        throw new Stopped();
      }
      if (!at.takes(e)) {
        continue;
      }
      long id = EventStream.idOf(e);
      if (at.lastId() == null && page.from().equals(at.after())) {
        // Polled from its own cursor: everything before this event is behind it. Its place now
        // has an id, so the shared poll can order it against the others.
        at = new EventStream.Position(at.after(), id - 1);
      }
      synchronized (this) {
        if (epoch != mine) {
          return; // SOAR refused the place meanwhile (409): this page is from before
        }
      }
      if (wanted(e)) {
        handing = true;
        try {
          host.emit("out", host.newMessage(payload(e)).withTags(tags()));
        } catch (Overloaded busy) {
          handing = false;
          if (start.lastId() == null && at.lastId() != null) {
            save(mine, at);
          }
          busy(busy);
          return;
        }
        at = new EventStream.Position(at.after(), id);
        try {
          if (!save(mine, at)) {
            return; // SOAR refused the place meanwhile (409): its new place stays
          }
        } finally {
          handing = false;
        }
      } else {
        at = new EventStream.Position(at.after(), id);
      }
    }
    if (save(mine, start.after(page))) {
      synchronized (this) {
        busyWait = BUSY_FIRST;
      }
    }
  }

  /** A field of an event as text; null when it is missing, empty or not a text. */
  protected static String textOrNull(JsonNode e, String field) {
    String s = e.path(field).isString() ? e.path(field).asString() : "";
    return s.isEmpty() ? null : s;
  }

  /** A field of an event, copied; null when it is missing. */
  protected static JsonNode copy(JsonNode e, String field) {
    JsonNode v = e.get(field);
    return v == null ? Json.MAPPER.nullNode() : v.deepCopy();
  }

  /**
   * Saves the place unless SOAR refused the node's place since {@code mine} (a 409 moved it on:
   * the place written then must stay). False if it was not saved.
   */
  private synchronized boolean save(int mine, EventStream.Position p) {
    if (epoch != mine) {
      return false;
    }
    save(p);
    return true;
  }

  /** Saves the place; a full context keeps it in memory and says so, and nothing is lost. */
  private synchronized void save(EventStream.Position p) {
    saved = p;
    try {
      host.context(Context.Level.NODE).set(PLACE_KEY, place(soar, p));
      if (contextWords != null) {
        contextWords = null;
        showAlarm();
      }
    } catch (ContextFull full) {
      if (contextWords == null) {
        contextWords =
            "The node's context is full: its place in SOAR's events is kept in memory only,"
                + " so after a restart messages since it was last saved come again. Free"
                + " room in the context.";
        host.log().warn(contextWords + " (" + Why.of(full) + ")");
        showAlarm();
      }
    }
  }

  /**
   * The flow refused a message: this node keeps its place at the last message handed over,
   * drops what it holds, steps out of the stream, waits, and steps back in from there.
   */
  private void busy(Overloaded e) throws InterruptedException {
    Duration wait;
    synchronized (this) {
      ready = false;
      holding = true;
      queue.clear();
      planned = saved;
      wait = busyWait;
      busyWait = busyWait.multipliedBy(2).compareTo(BUSY_MAX) > 0 ? BUSY_MAX : busyWait.multipliedBy(2);
    }
    host.log().warn("A message was refused, the flow has no room: " + Why.of(e) + "; trying again in " + wait.toSeconds() + " s from that message");
    try {
      pause(wait);
    } finally {
      synchronized (this) {
        holding = false;
      }
    }
    stepBackIn();
  }

  // ---- the stream's calls ----

  @Override
  public TriggerHost<?> host() {
    return host;
  }

  @Override
  public synchronized EventStream.Position position() {
    return planned;
  }

  @Override
  public synchronized Set<String> entries() {
    return entries == null ? null : Set.copyOf(entries);
  }

  @Override
  public synchronized boolean ready() {
    return ready && !stopped;
  }

  @Override
  public void startAt(JsonNode cursor) {
    startAt(cursor, EventStream.idAt(cursor));
  }

  @Override
  public void startAt(JsonNode cursor, Long lastId) {
    EventStream.Position p = new EventStream.Position(cursor.deepCopy(), lastId);
    synchronized (this) {
      planned = p;
    }
    save(p);
    StatusLine.state(host, LISTENING);
    host.log().info("Listening to " + following() + " from now");
  }

  @Override
  public synchronized boolean offer(EventStream.Page page) {
    if (!ready || stopped) {
      return false;
    }
    if (!queue.offer(page)) {
      ready = false;
      return false;
    }
    planned = planned.after(page);
    return true;
  }

  @Override
  public void gap(JsonNode oldest, JsonNode current, Boolean ahead) {
    EventStream.Position p =
        new EventStream.Position(current.deepCopy(), EventStream.idAt(current));
    synchronized (this) {
      queue.clear();
      planned = p;
      epoch++;
      behind.clear(); // from before SOAR's current position too: what the alarm says covers it
      saveBehind();
      gapWords =
          Boolean.TRUE.equals(ahead)
              ? "SOAR's events went back (restored from a backup?): "
                  + what().toLowerCase(java.util.Locale.ROOT)
                  + " since then may have been missed. This node goes on from now."
                  + HOW_TO_CLEAR
              : ahead == null
                  ? what()
                      + " may have been missed: SOAR refused this node's place in its events (too"
                      + " old, or SOAR was restored). It goes on from now."
                      + HOW_TO_CLEAR
                  : what()
                      + " were missed: SOAR no longer keeps this node's place in its events (7 days"
                      + " unless set otherwise). It goes on from now."
                      + HOW_TO_CLEAR;
    }
    synchronized (this) {
      save(p);
    }
    host.log().warn(gapWords);
    showAlarm();
  }

  /**
   * What was posted in an entry since the shared poll left it out could not be read afterwards.
   * Said in the log and, for a while, in the alarm; the times come first there, as Modcron shows
   * only an alarm's first 200 characters.
   */
  private void mayBeMissing(String back, Instant from) {
    String words =
        what()
            + " between "
            + from.truncatedTo(ChronoUnit.SECONDS)
            + " and "
            + Instant.now().truncatedTo(ChronoUnit.SECONDS)
            + " may have been missed in "
            + back
            + ": SOAR did not have it for a while. This node follows it again.";
    synchronized (this) {
      missedWords = words;
      missedSince = System.nanoTime();
    }
    host.log().warn(words);
    showAlarm();
  }

  /** Says that entries are there again. */
  private void isBack(java.util.Collection<String> back) {
    host.log()
        .info(
            "SOAR has "
                + String.join(", ", back)
                + " again: this node follows it again, from where it stopped");
  }

  // ---- what was posted in an entry while the shared poll left it out ----

  /** Saves {@link #behind}; a context that is full keeps it in memory only. */
  private synchronized void saveBehind() {
    ObjectNode all = Json.MAPPER.createObjectNode();
    behind.forEach(
        (entry, b) -> {
          ObjectNode o = all.putObject(entry);
          o.put("since", b.since().toString());
          o.set("place", place(soar, b.from()));
          if (b.until() != null) {
            o.put("until", b.until());
          }
        });
    try {
      Context ctx = host.context(Context.Level.NODE);
      if (!all.isEmpty()) {
        ctx.set(BEHIND_KEY, all);
      } else if (ctx.get(BEHIND_KEY) != null) {
        ctx.delete(BEHIND_KEY);
      }
    } catch (ContextFull | TriggerDisabled e) {
      // in memory only
    }
  }

  private synchronized void readBehind(JsonNode kept) {
    if (kept == null || !kept.isObject()) {
      return;
    }
    kept.properties()
        .forEach(
            e -> {
              Read r = read(e.getValue().path("place"), soar);
              JsonNode until = e.getValue().path("until");
              try {
                Instant since = Instant.parse(e.getValue().path("since").asString(""));
                if (r.what() == Saved.HERE) {
                  behind.put(
                      e.getKey(),
                      new Behind(
                          since, r.position(), until.canConvertToLong() ? until.asLong() : null));
                }
              } catch (java.time.DateTimeException notATime) {
                // not this plugin's: left out
              }
            });
  }

  /**
   * The event id up to which a place has everything of what it was polled for: its cursor when it
   * moved past the last event taken, as pages without events move it; null when it has no order.
   */
  private static Long reached(EventStream.Position p) {
    Long cursor = EventStream.idAt(p.after());
    if (cursor == null || (p.lastId() != null && p.lastId() > cursor)) {
      return p.lastId();
    }
    return cursor;
  }

  /**
   * Before a page is handed over, for each entry the node wants: left out of this page, the node is
   * behind on it from its place now; in it again, only up to its place now, as the shared poll
   * brings what comes after.
   */
  private void noteBehind(EventStream.Page page) {
    List<Behind> lost = new ArrayList<>();
    List<String> lostIn = new ArrayList<>();
    synchronized (this) {
      if (saved.fresh() || (entries == null && !page.covers(type(), null))) {
        return;
      }
      // One the node no longer follows (its settings changed) is not read any more. A node that
      // follows every one (its settings changed to that) still reads what it was behind on.
      boolean changed =
          entries != null
              && behind.keySet().removeIf(e -> !entries.contains(e) && !notFound.contains(e));
      for (String name : notFound) {
        if (!behind.containsKey(name)) {
          behind.put(name, new Behind(Instant.now(), saved, null));
          changed = true;
        }
      }
      Long here = reached(saved);
      for (String entry : entries != null ? entries : new ArrayList<String>(behind.keySet())) {
        Behind b = behind.get(entry);
        if (!page.covers(type(), Set.of(entry))) {
          if (b != null && b.until() != null) {
            // Left out again before the rest was read: told as missed, and behind from here anew.
            lost.add(b);
            lostIn.add(shown(entry));
            b = null;
          }
          if (b == null) {
            behind.put(entry, new Behind(Instant.now(), saved, null));
            changed = true;
          }
        } else if (b != null && b.until() == null) {
          changed = true;
          Long from = reached(b.from());
          if (here == null) {
            behind.remove(entry); // places that cannot be ordered
            lost.add(b);
            lostIn.add(shown(entry));
          } else if (from != null && from >= here) {
            behind.remove(entry); // its place did not move meanwhile
          } else {
            behind.put(entry, new Behind(b.since(), b.from(), here));
            // A shared poll from further back for another node may bring events up to here again.
            saved = new EventStream.Position(saved.after(), here);
            catchUpTries = 0;
            catchUpNext = System.nanoTime();
          }
        }
      }
      if (changed) {
        saveBehind();
        save(saved);
      }
    }
    for (int i = 0; i < lost.size(); i++) {
      mayBeMissing(lostIn.get(i), lost.get(i).since());
    }
  }

  /** Reads what the node is behind on, one entry at a time, unless SOAR is in trouble now. */
  private void catchUp() throws InterruptedException {
    List<String> open = new ArrayList<>();
    synchronized (this) {
      if (troubleWords != null || System.nanoTime() - catchUpNext < 0) {
        return;
      }
      behind.forEach(
          (entry, b) -> {
            if (b.until() != null) {
              open.add(entry);
            }
          });
    }
    for (String entry : open) {
      if (!stream.leavesOut(type(), entry) && !catchUp(entry)) {
        return;
      }
    }
  }

  /** Reads what the node is behind on in one entry; false when it is to be tried again later. */
  private boolean catchUp(String entry) throws InterruptedException {
    Behind b;
    synchronized (this) {
      b = behind.get(entry);
    }
    int sent = 0;
    int limit = EventStream.MAX_LIMIT;
    while (b != null) {
      JsonNode page;
      try {
        page = stream.alone(this, entry, b.from().after(), limit);
      } catch (CallFailed f) {
        if (stopped || f.kind() == CallFailed.Kind.STOPPED) {
          throw new Stopped();
        }
        if (f.status() == 404) {
          return true; // not back after all: asked for again when the shared poll may
        }
        if (f.kind() == CallFailed.Kind.TOO_LARGE && limit > 1) {
          limit = Math.max(1, limit / 2);
          continue;
        }
        JsonNode oldest = f.status() == 409 ? oldest(f) : null;
        if (oldest != null) {
          // SOAR no longer keeps the first of them: told as missed, and the rest is read.
          mayBeMissing(shown(entry), b.since());
          Long id = EventStream.idAt(oldest);
          boolean rest = id != null && id < b.until() && !oldest.equals(b.from().after());
          b = keep(entry, rest ? new Behind(b.since(), new EventStream.Position(oldest, id), b.until()) : null);
          continue;
        }
        return later(entry, b, Trouble.of(f).wait(catchUpTries + 1, f.retryAfter()));
      } catch (NodeError e) {
        return later(entry, b, Trouble.of(e).wait(catchUpTries + 1, Trouble.retryAfter(e)));
      } catch (Overloaded e) {
        if (limit > 1) {
          limit = Math.max(1, limit / 2); // no room for a page this long: a shorter one may fit
          continue;
        }
        return putOff();
      }
      known(Set.of(entry));
      for (JsonNode e : page.path("events")) {
        if (stopped) {
          throw new Stopped();
        }
        long id = EventStream.idOf(e);
        if (!b.from().takes(e) || id > b.until()) {
          continue;
        }
        if (wanted(e)) {
          handing = true;
          try {
            host.emit("out", host.newMessage(payload(e)).withTags(tags()));
            sent++;
          } catch (Overloaded busy) {
            handing = false;
            return putOff(); // what is sent is saved: it goes on from there
          }
        }
        b = keep(entry, new Behind(b.since(), new EventStream.Position(b.from().after(), id), b.until()));
        handing = false;
        if (b == null) {
          return true; // SOAR refused the node's place meanwhile: its alarm says so
        }
      }
      JsonNode cursor = page.path("cursor");
      Long reached = EventStream.idAt(cursor);
      boolean more = reached != null && reached < b.until() && !cursor.equals(b.from().after());
      b =
          keep(
              entry,
              more
                  ? new Behind(
                      b.since(),
                      new EventStream.Position(cursor.deepCopy(), b.from().lastId()),
                      b.until())
                  : null);
    }
    host.log()
        .info(
            what()
                + " of "
                + shown(entry)
                + " from while SOAR did not have it were read afterwards: "
                + sent
                + " sent into the flow");
    return true;
  }

  /** Keeps how far the node is with an entry (null: done), unless a 409 ended it meanwhile. */
  private synchronized Behind keep(String entry, Behind b) {
    if (!behind.containsKey(entry)) {
      return null;
    }
    if (b == null) {
      behind.remove(entry);
    } else {
      behind.put(entry, b);
    }
    saveBehind();
    return b;
  }

  /** The try failed: again after the wait, or, after too many, told as missed. */
  private boolean later(String entry, Behind b, Duration wait) {
    if (++catchUpTries >= CATCH_UP_TRIES) {
      catchUpTries = 0;
      keep(entry, null);
      mayBeMissing(shown(entry), b.since());
      return true;
    }
    catchUpNext = System.nanoTime() + (testWait != null ? testWait : wait).toNanos();
    return false;
  }

  /** No room now, in the flow or in memory: again in a moment; not a failed try. */
  private boolean putOff() {
    catchUpNext = System.nanoTime() + (testWait != null ? testWait : BUSY_FIRST).toNanos();
    return false;
  }

  /** The oldest cursor SOAR still takes, from its 409, or null. */
  private static JsonNode oldest(CallFailed f) {
    try {
      JsonNode o = Json.MAPPER.readTree(f.answer()).path("oldest");
      return OddAnswer.isCursor(o) ? o : null;
    } catch (RuntimeException notJson) {
      return null;
    }
  }

  @Override
  public void unknown(Set<String> gone) {
    boolean all;
    synchronized (this) {
      if (unknown.keySet().containsAll(gone)) {
        return; // said already
      }
      for (String entry : gone) {
        unknown.put(entry, shown(entry));
      }
      all = entries != null && unknown.keySet().containsAll(entries);
    }
    if (all) {
      StatusLine.state(host, null); // it listens to nothing now; the alarm says why
    }
    host.log().warn(unknownWords());
    showAlarm();
  }

  @Override
  public void known(Set<String> named) {
    Set<String> back = new TreeSet<>();
    synchronized (this) {
      for (String entry : named) {
        String shown = unknown.remove(entry);
        if (shown != null) {
          back.add(shown);
        }
      }
    }
    if (back.isEmpty()) {
      return;
    }
    if (!position().fresh()) {
      StatusLine.state(host, LISTENING);
    }
    isBack(back);
    showAlarm();
  }

  @Override
  public void refused(String why) {
    String words =
        "The sign-in at "
            + serviceName()
            + " is still being refused; the trigger tries again every minute. Correct the"
            + " integration key in Settings \u203a Services. ("
            + why
            + ")";
    boolean begins = !keyRefused;
    keyRefused = true;
    synchronized (this) {
      troubleWords = words;
    }
    if (begins) {
      host.log().warn(words); // once, not at every try
    }
    showAlarm();
  }

  @Override
  public final void trouble(String words) {
    boolean first;
    synchronized (this) {
      first = !words.equals(troubleWords);
      troubleWords = words;
    }
    if (first) {
      host.log().warn(words);
    }
    showAlarm();
  }

  @Override
  public void fine() {
    boolean was;
    boolean shown = false;
    synchronized (this) {
      if (missedWords != null && System.nanoTime() - missedSince >= missedShown.toNanos()) {
        missedWords = null;
        shown = true;
      }
      was = troubleWords != null || checkAlarm;
      troubleWords = null;
      checkAlarm = false;
    }
    if (keyRefused) {
      keyRefused = false;
      host.log().info("The sign-in at " + serviceName() + " is no longer refused");
    }
    if (was) {
      host.log().info("SOAR's events can be read again");
      boolean listens;
      synchronized (this) {
        listens =
            !planned.fresh() && (entries == null || !unknown.keySet().containsAll(entries));
      }
      if (listens) {
        StatusLine.state(host, LISTENING); // a stop after refusals had cleared it
      }
    }
    if (was || shown) {
      showAlarm();
    }
  }

  /** The alarm: the trouble of the last poll, else what may be missing, else what stays. */
  protected final void showAlarm() {
    String words;
    synchronized (this) {
      if (troubleWords != null) {
        words = troubleWords;
      } else if (missedWords != null) {
        words = missedWords;
      } else if (gapWords != null) {
        words = gapWords;
      } else {
        words = unknown.isEmpty() && notFound.isEmpty() ? contextWords : unknownWords();
      }
    }
    try {
      if (words == null) {
        host.clearAlarm();
      } else {
        host.alarm(words);
      }
    } catch (TriggerDisabled replaced) {
      // a replaced instance: its alarm is no longer its own
    }
  }
}
