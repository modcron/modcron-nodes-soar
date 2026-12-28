package com.modcron.nodes.soar;

import com.modcron.kit.Why;
import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.node.NodeError;
import com.modcron.node.Overloaded;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import java.time.Duration;
import java.util.LinkedHashSet;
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

  /** Tests only: when set, every wait of an event trigger is this long instead. */
  static volatile Duration testWait;

  static final String NEWER =
      "This flow was last run by a newer SOAR plugin: update the plugin, or reset the node to"
          + " start from now.";

  static final String HOW_TO_CLEAR = " Reset the node or deploy its flow to clear this alarm.";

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
  private Thread worker;
  protected SoarIntegrationService service;
  protected String soar;
  private EventStream stream;

  // Under `this`: the place saved (or in memory, when the context refused it), the place once
  // what is queued is handed over, whether it takes pages, and its groups.
  private EventStream.Position saved;
  private EventStream.Position planned;
  private boolean ready;
  private Set<String> entries;
  private final Set<String> unknown = new TreeSet<>();

  // The alarm: one that stays until a reset or deploy (missed events, unknown groups, a full
  // context), and the trouble of the last poll.
  private String gapWords;
  private boolean hasUnknown;
  private int epoch;
  private String troubleWords;
  private String contextWords;
  private boolean outage;
  private Duration busyWait = BUSY_FIRST;

  EventReader(TriggerHost<?> host) {
    this.host = host;
  }

  // ---- what a node type gives ----

  /** The name of the service the node's config names. */
  protected abstract String serviceName();

  /** The capability its events need, such as events.group-messages. */
  protected abstract String capability();

  /** What it wants of its type (null: every one), set before it joins; false: ask again later. */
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
   * Called on the node's thread after the start check, before it joins the stream: false when the
   * node must not run (it has raised its alarm). May call SOAR.
   */
  protected boolean admit() throws InterruptedException {
    return true;
  }

  /** Called once when the node stops, after it left the stream. */
  protected void left() {}

  /** What it wants, as {@link #resolve} found it: null for every one. */
  protected final synchronized Set<String> wantedEntries() {
    return entries;
  }

  /** Sets what it wants (null: every one). */
  protected final synchronized void entries(Set<String> e) {
    entries = e == null ? null : new LinkedHashSet<>(e);
  }

  /** Entries it asked for that SOAR does not know, shown in words: left out, with the alarm. */
  protected final void missing(java.util.Collection<String> shownEntries) {
    if (shownEntries.isEmpty()) {
      return;
    }
    synchronized (this) {
      unknown.addAll(shownEntries);
      hasUnknown = true;
    }
    host.log().warn(unknownWords());
    showAlarm();
  }

  void start() {
    try {
      service = Integration.service(host, serviceName());
    } catch (NodeError e) {
      host.log().warn(Why.of(e));
      host.alarm(e.getMessage());
      return;
    }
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
    }
    left();
  }

  /** True from just before an emit until its place is saved. */
  private volatile boolean handing;

  private void run() {
    try {
      if (!check() || stopped || !admit()) {
        // It will not listen: the alarm says why, so no Starting… next to it.
        StatusLine.state(host, null);
        return;
      }
      while (!stopped && !resolve()) {
        pause(Duration.ofSeconds(30));
      }
      synchronized (this) {
        ready = entries == null || !entries.isEmpty();
      }
      if (stopped) {
        return;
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
        return;
      }
      if (!position().fresh()) {
        StatusLine.state(host, LISTENING);
      }
      while (!stopped) {
        EventStream.Page p = queue.poll(1, TimeUnit.SECONDS);
        if (p != null) {
          hand(p);
        } else {
          stepBackIn();
        }
      }
    } catch (InterruptedException | Stopped e) {
      // stopping
    } catch (TriggerDisabled e) {
      // a replaced instance: the new one goes on from the saved place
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
    } catch (NodeError | Overloaded e) {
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
        host.log().warn(words);
        host.alarm(words);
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
    }
    return true; // anything else wrong, the poll says
  }

  /** The words for every entry SOAR does not know. */
  private String unknownWords() {
    return unknownWords(String.join(", ", unknown));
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
    host.log().warn("A message was refused, the flow is backed up: " + Why.of(e) + "; trying again in " + wait.toSeconds() + " s from that message");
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
      gapWords =
          Boolean.TRUE.equals(ahead)
              ? "SOAR's event position went back (was SOAR restored from a backup?): this node"
                  + " goes on from SOAR's current position, and "
                  + what().toLowerCase(java.util.Locale.ROOT)
                  + " between the backup and now may have been missed."
                  + HOW_TO_CLEAR
              : ahead == null
                  ? what()
                      + " may have been missed: SOAR refused this node's place in its events"
                      + " (older than SOAR keeps them, 7 days unless set otherwise in SOAR, or"
                      + " SOAR's position went back after a restore from a backup). It goes on"
                      + " from SOAR's current position."
                      + HOW_TO_CLEAR
                  : what()
                      + " were missed: this node's place in SOAR's events is older than"
                      + " SOAR keeps them (7 days unless set otherwise in SOAR). It goes on from"
                      + " now."
                      + HOW_TO_CLEAR;
    }
    synchronized (this) {
      save(p);
    }
    host.log().warn(gapWords);
    showAlarm();
  }

  @Override
  public void unknown(Set<String> gone) {
    synchronized (this) {
      for (String entry : gone) {
        unknown.add(shown(entry));
      }
      if (entries != null) {
        entries.removeAll(gone);
        if (entries.isEmpty()) {
          ready = false;
        }
      }
      hasUnknown = true;
    }
    host.log().warn(unknownWords());
    showAlarm();
  }

  @Override
  public final void trouble(String words, boolean outage) {
    boolean first;
    synchronized (this) {
      first = !words.equals(troubleWords);
      troubleWords = words;
      this.outage = outage;
    }
    if (first) {
      host.log().warn(words);
    }
    showAlarm();
  }

  @Override
  public void fine() {
    boolean was;
    synchronized (this) {
      was = troubleWords != null;
      troubleWords = null;
    }
    if (was) {
      host.log().info("SOAR's events can be read again");
      showAlarm();
    }
  }

  /** The alarm: the trouble of the last poll, else what stays until a reset, else none. */
  protected final void showAlarm() {
    String words;
    synchronized (this) {
      words =
          troubleWords != null
              ? troubleWords
              : gapWords != null
                  ? gapWords
                  : hasUnknown ? unknownWords() : contextWords;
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
