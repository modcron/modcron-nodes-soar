package com.modcron.nodes.soar;

import com.modcron.kit.CallFailed;
import com.modcron.kit.KitAnswer;
import com.modcron.kit.KitHttp;
import com.modcron.kit.KitRequest;
import com.modcron.kit.Why;
import com.modcron.node.NodeError;
import com.modcron.node.TlsTrust;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import tools.jackson.databind.JsonNode;

/**
 * SOAR's event stream ({@code GET /events}) shared by every event trigger of one integration
 * service (the same SOAR address and key) in this server: one open long-poll per key, whatever the
 * number of triggers, as SOAR allows a key only {@value #SOAR_OPEN_POLLS} at once.
 *
 * <p>The stream keeps no place of its own. Each trigger ({@link Member}) keeps its own {@link
 * Position}, saved after each hand-over; the stream polls from the position of the ready member
 * that is furthest behind ({@link #order}), asks for the union of the ready members' event types
 * and, per type, of their groups or tables ({@link Ask}), and offers every page to every ready
 * member whose events it covers. A member skips the events it
 * already took (by event id), so a page polled for a member behind costs the others nothing but the
 * skip. A member that cannot take a page now (its flow is busy) steps out ({@link
 * Member#ready()} false) and keeps its saved position; when it steps back in, the stream goes back
 * to it. So a busy flow holds back only its own trigger.
 *
 * <p>The stream runs on a thread of its own while it has members, and ends when the last leaves.
 * It is keyed like {@link Integration.Shared}: the address and an HMAC of the key, never the key.
 */
final class EventStream {

  /** The capability SOAR's group message events need. */
  static final String CAPABILITY = "events.group-messages";

  /** The event type of a group message. */
  static final String TYPE = "group.message";

  /** The event type of a datatable record's change. */
  static final String RECORD = "datatable.record";

  /** The event type of a message a bot sent to one of the integration's addresses. */
  static final String OUTBOUND = "bot.outbound";

  /** The capability SOAR's events for messages to the integration's addresses need. */
  static final String OUTBOUND_CAPABILITY = "events.bot-outbound";

  /** The feature SOAR lists on {@code events.datatables} when its {@code tables=} takes {@code *}. */
  static final String TABLES_WILDCARD = "tables-wildcard";

  /** Tests only: when set, whether every SOAR takes {@code tables=*}. */
  static volatile Boolean wildcardForTests;

  /**
   * Whether the SOAR whose capabilities these are takes {@code tables=*} (every table, next to
   * other entries): its {@code events.datatables} lists the feature {@value #TABLES_WILDCARD}. No
   * {@code features}, or the feature not in them (SOAR 1.4.13): a node on every table polls on its
   * own (one more of SOAR's 16 polls per key), without a word beyond one debug line.
   */
  static boolean tablesWildcard(JsonNode caps) {
    if (wildcardForTests != null) {
      return wildcardForTests;
    }
    if (caps == null) {
      return false;
    }
    for (JsonNode c : caps.path("capabilities")) {
      if (SoarIntegrationDatatableIn.CAPABILITY.equals(c.path("id").asString(""))) {
        for (JsonNode f : c.path("features")) {
          if (TABLES_WILDCARD.equals(f.asString(""))) {
            return true;
          }
        }
      }
    }
    return false;
  }

  /** The {@code tables=} entry for every table. */
  static final String EVERY_TABLE = "*";

  /**
   * Which poll of its service a member joins: one for all (each filter applies only to its own
   * event type), except a node on every table on a SOAR without {@code tables=*}. The place each
   * member keeps is the same whatever poll it is on.
   */
  static String laneOf(String type, Set<String> entries, boolean wildcard) {
    if (!wildcard && RECORD.equals(type) && entries == null) {
      return "every-table";
    }
    return "";
  }


  /** How long a held poll waits for more fresh members before it is ended for all of them. */
  static final Duration JOIN_WINDOW = Duration.ofMillis(250);

  /** How many long-polls SOAR lets one key hold open at once. */
  static final int SOAR_OPEN_POLLS = 16;

  /** How long SOAR is asked to hold a poll with nothing new (SOAR allows 0 to 60). */
  static volatile int waitSeconds = 30;

  /** How much longer than SOAR's hold the stream waits for its answer. */
  static final Duration ANSWER_GRACE = Duration.ofSeconds(15);

  /** The most events asked for per poll; halved while an answer is larger than the cap. */
  static final int MAX_LIMIT = 100;

  /** Tests only: the limit a new stream starts with. */
  static volatile int startLimit = MAX_LIMIT;

  /**
   * The most bytes of one answer: 2 MB, as for SOAR Action's reads, so the smallest server can read
   * and parse it.
   */
  static final long ANSWER_CAP = 2L * 1024 * 1024;

  /** The wait after a refusal that waiting will not fix by itself (a refused key, a bad request). */
  static final Duration REFUSED_WAIT = Duration.ofSeconds(60);

  /**
   * How long an entry SOAR does not know (404) is left out before it is asked for again: about a
   * minute at first, as most are back soon, and later, with a poll SOAR may hold in between, within
   * five minutes.
   */
  static volatile Duration unknownWaitFirst = Duration.ofSeconds(55);

  static volatile Duration unknownWait = Duration.ofSeconds(270);

  /** How long an entry is asked for at the shorter wait. */
  static final Duration UNKNOWN_FIRST = Duration.ofMinutes(10);

  /** The wait before an entry is asked for again that was first not known at this moment. */
  static long unknownWaitNanos(long first) {
    boolean early = System.nanoTime() - first < UNKNOWN_FIRST.toNanos();
    return (early ? unknownWaitFirst : unknownWait).toNanos();
  }

  /**
   * The least time from one poll to the next after an answer that brought no events although SOAR
   * was asked to hold the poll: whatever answers like that must not be asked in a tight loop. A
   * page with events is followed by the next poll at once.
   */
  static volatile Duration floor = Duration.ofSeconds(1);

  /** How long one event type SOAR refused (403) is left out of a shared poll; tests shorten it. */
  static volatile Duration switchedOffWait = REFUSED_WAIT;

  /**
   * How long 429s are tried again quietly before the alarm: longer than SOAR holds a poll (60 s)
   * plus the grace, so the polls of a server restarted a moment ago have ended.
   */
  static volatile Duration quiet429 = Duration.ofSeconds(60).plus(ANSWER_GRACE);

  /** Tests only: waits between tries are this long instead when set. */
  static volatile Duration testWait;

  /**
   * Where a member stands: SOAR's cursor to poll from ({@code after}, opaque, as SOAR sent it) and
   * the id of the last event it took or skipped ({@code lastId}), null until it has seen one.
   */
  record Position(JsonNode after, Long lastId) {

    static final Position FRESH = new Position(null, null);

    boolean fresh() {
      return after == null || after.isNull() || after.isMissingNode();
    }

    /**
     * Where the member stands after a page, by the rule every member applies: it takes the events
     * with an id above its {@code lastId}; it moves to the page's cursor when the page was polled
     * from its own cursor, or when the page held an event past its {@code lastId} (then the page
     * reached past where it stood). Otherwise the page was all behind it and nothing changes.
     */
    Position after(Page page) {
      boolean inStep = !fresh() && page.from().equals(after);
      long max = Long.MIN_VALUE;
      boolean past = false;
      for (JsonNode e : page.events()) {
        long id = idOf(e);
        max = Math.max(max, id);
        if (lastId != null && id > lastId) {
          past = true;
        }
      }
      if (!inStep && !past) {
        return this;
      }
      Long last = lastId;
      if (max != Long.MIN_VALUE) {
        last = last == null ? max : Math.max(last, max);
      }
      return new Position(page.cursor(), last);
    }

    /** Whether this member takes an event: its id is above the last one it took. */
    boolean takes(JsonNode event) {
      return lastId == null || idOf(event) > lastId;
    }
  }

  /** An event's id: its place in SOAR's order (never its {@code seq}, the message's place). */
  static long idOf(JsonNode event) {
    return event.path("id").asLong(Long.MIN_VALUE);
  }

  /**
   * What one poll asks SOAR for: these event types, and for group messages these groups, for
   * datatable records these tables or {@code table:view} entries, for messages to the
   * integration's addresses these addresses (null: every one of that type).
   */
  record Ask(Set<String> types, Set<String> groups, Set<String> tables, Set<String> names) {
    /** An ask without messages to addresses. */
    Ask(Set<String> types, Set<String> groups, Set<String> tables) {
      this(types, groups, tables, null);
    }

    /** An ask for group messages of these groups (null: every group). */
    static Ask groups(Set<String> groups) {
      return new Ask(Set.of(TYPE), groups, null);
    }

    /** What it asks for of one type: groups, tables or addresses (null: every one). */
    Set<String> of(String type) {
      return switch (type) {
        case TYPE -> groups;
        case RECORD -> tables;
        case OUTBOUND -> names;
        default -> null;
      };
    }

    /** Whether the ask brings every event of this type and these entries (null: all). */
    boolean covers(String type, Set<String> wanted) {
      if (!types.contains(type)) {
        return false;
      }
      Set<String> asked = of(type);
      return asked == null
          || (RECORD.equals(type) && asked.contains(EVERY_TABLE))
          || (wanted != null && asked.containsAll(wanted));
    }
  }

  /** One answer of SOAR: polled from {@code from} for {@code ask}, ending at {@code cursor}. */
  record Page(JsonNode from, JsonNode cursor, Ask ask, List<JsonNode> events) {
    /** Whether the page brings every event the member wants. */
    boolean covers(String type, Set<String> wanted) {
      return ask.covers(type, wanted);
    }
  }

  /** One event trigger on the stream. Called from the stream's thread. */
  interface Member {
    /** The host whose HTTP client and memory the stream's calls use while it is a member. */
    TriggerHost<?> host();

    /**
     * Where it stands once it has handled what it was offered: the stream polls from the one
     * furthest behind.
     */
    Position position();

    /** Its event type: {@link #TYPE}, {@link #RECORD} or {@link #OUTBOUND}. */
    String type();

    /**
     * What it wants of its type: group ids, tables and {@code table:view} entries, or addresses;
     * null for every one.
     */
    Set<String> entries();

    /** Whether it takes pages now. A member stepping out keeps its saved position. */
    boolean ready();

    /**
     * A fresh member (no saved position) is given SOAR's current cursor: from now. It saves it at
     * once, so a restart cannot skip what comes after.
     */
    void startAt(JsonNode cursor);

    /** As {@link #startAt(JsonNode)}, at another node's place (cursor and last event id). */
    void startAt(JsonNode cursor, Long lastId);

    /** A page, never blocking: false if it cannot take it now (then it steps out by itself). */
    boolean offer(Page page);

    /**
     * SOAR refused its position (409): too old for SOAR's replay window, or above SOAR's current
     * position (SOAR restored from a backup; {@code ahead} null when that cannot be told). It
     * starts again from {@code current}.
     */
    void gap(JsonNode oldest, JsonNode current, Boolean ahead);

    /**
     * SOAR knows none of these entries (404): the stream leaves them out for a while, and the
     * member says so. May be told again while it lasts.
     */
    void unknown(Set<String> entries);

    /** SOAR answered a poll that named these entries: any it did not know before, it knows now. */
    default void known(Set<String> entries) {}

    /** SOAR refused the key so often that the stream stopped polling; the words are for the alarm. */
    default void stoppedPolling(String words) {
      trouble(words);
    }

    /** A poll failed; the words are for its alarm and log. */
    void trouble(String words);

    /** A poll worked. */
    void fine();
  }

  // ---- the streams of this server, one per service key ----

  private static final Map<String, EventStream> STREAMS = new HashMap<>();

  /** Joins the stream of this service, starting it if it is the first member. */
  static EventStream join(SoarIntegrationService service, Member m, boolean wildcard) {
    String lane = laneOf(m.type(), m.entries(), wildcard);
    String key = Integration.Shared.keyOf(service) + (lane.isEmpty() ? "" : " " + lane);
    EventStream s;
    synchronized (STREAMS) {
      s = STREAMS.get(key);
      if (s == null) {
        s = new EventStream(key, service);
        STREAMS.put(key, s);
      }
      s.add(m);
    }
    return s;
  }

  /** Tests only: how many held polls this stream has ended for a member. */
  int endedPolls() {
    lock.lock();
    try {
      return endedPolls;
    } finally {
      lock.unlock();
    }
  }

  /** Tests only: the stream of this service, or null. */
  static EventStream of(SoarIntegrationService service) {
    synchronized (STREAMS) {
      return STREAMS.get(Integration.Shared.keyOf(service));
    }
  }

  /** Tests only: how many streams are running. */
  static int running() {
    synchronized (STREAMS) {
      return STREAMS.size();
    }
  }

  // ---- one stream ----

  private final String key;
  private final SoarIntegrationService service;
  private final ReentrantLock lock = new ReentrantLock();
  private final Condition changed = lock.newCondition();
  private final List<Member> members = new ArrayList<>();
  /** Per event type, the entries SOAR said it does not know (404), and when it said so. */
  private final Map<String, Map<String, Long>> dropped = new HashMap<>();

  /** Per event type, since when SOAR has not known an entry, over every time it was asked for. */
  private final Map<String, Map<String, Long>> unknownSince = new HashMap<>();

  /**
   * Per event type, when SOAR last refused it (403: its capability switched off) in a poll that
   * also asked for other types: left out for {@link #switchedOffWait}, so the other nodes go on.
   */
  private final Map<String, Long> switchedOff = new HashMap<>();
  private Thread thread;
  private boolean polling;
  private boolean interruptPending;
  private int endedPolls;
  private boolean endedAny;
  /** When the first fresh member that is not yet given its place joined (0: none waits). */
  private long freshSince;
  private long endedAt;
  private Position polledFrom;
  private Ask polledAsk;
  private boolean wake;
  private int limit = startLimit;
  /** Failed polls in a row, and how many of the last ones in a row were a refused key. */
  private int tries;

  private int refusals;

  /** SOAR refused the key too often: no poll until a member joins (a reset or a deploy). */
  private boolean gaveUp;

  /** No poll before this moment, after an answer that brought no events ({@link #floor}). */
  private long floorUntil = System.nanoTime();

  private long throttledSince;
  private Member lastBase;

  private EventStream(String key, SoarIntegrationService service) {
    this.key = key;
    this.service = service;
  }

  /**
   * Adds a member. A person may have mended something before a reset or a deploy, so what SOAR
   * refused before is asked again now: the entries this member wants, and the key.
   */
  private void add(Member m) {
    lock.lock();
    try {
      members.add(m);
      if (freshSince == 0 && m.position().fresh()) {
        freshSince = System.nanoTime();
      }
      if (m.entries() != null) {
        dropped.computeIfAbsent(m.type(), t -> new HashMap<>()).keySet().removeAll(m.entries());
        unknownSince.computeIfAbsent(m.type(), t -> new HashMap<>()).keySet().removeAll(m.entries());
      }
      gaveUp = false;
      refusals = 0;
      if (thread == null) {
        thread = Thread.ofVirtual().name("soar-events").start(this::run);
      }
      nudgeFor(m);
    } finally {
      lock.unlock();
    }
  }

  /** Leaves the stream; the last member out ends it. */
  void leave(Member m) {
    lock.lock();
    try {
      members.remove(m);
      if (members.isEmpty()) {
        synchronized (STREAMS) {
          if (STREAMS.get(key) == this) {
            STREAMS.remove(key);
          }
        }
        Thread t = thread;
        thread = null;
        if (t != null && t != Thread.currentThread()) {
          t.interrupt();
        }
      }
      changed.signalAll();
    } finally {
      lock.unlock();
    }
  }

  /**
   * A member stepped back in, or its groups changed: the stream goes back to it if the poll under
   * way does not serve it (it is behind that poll, or wants a group the poll left out).
   */
  void nudge(Member m) {
    lock.lock();
    try {
      nudgeFor(m);
    } finally {
      lock.unlock();
    }
  }

  private void nudgeFor(Member m) {
    wake = true;
    changed.signalAll();
    if (polling && thread != null && !serves(m)) {
      if (m.position().fresh()) {
        interruptSoon();
      } else if (mayEnd()) {
        // Behind the poll that runs: ended for it, once in a wait like any ending; if one was
        // spent, this member waits for the running poll.
        endedAny = true;
        endedAt = System.nanoTime();
        endedPolls++;
        thread.interrupt();
      }
    }
  }

  /**
   * Ends the held poll for the fresh members that join in {@link #JOIN_WINDOW}, all with one
   * ending (a member that steps back in behind the poll ends it likewise), but never twice in one
   * wait: SOAR keeps the slot of a poll until the poll ends by
   * itself, so an ended poll still holds its slot there for up to the wait, and a second ending
   * would hold a third. A fresh member that joins after the ending waits for the poll running
   * then (at most the wait) and has its place when that returns.
   */
  private void interruptSoon() {
    if (interruptPending || !mayEnd()) {
      return;
    }
    interruptPending = true;
    Thread.ofVirtual()
        .name("soar-events-join")
        .start(
            () -> {
              try {
                Thread.sleep(JOIN_WINDOW.toMillis());
              } catch (InterruptedException stopping) {
                // the stream ended: looked at below
              }
              lock.lock();
              try {
                interruptPending = false;
                boolean fresh = false;
                for (Member x : members) {
                  fresh |= x.ready() && x.position().fresh();
                }
                if (fresh && polling && thread != null && mayEnd()) {
                  endedAny = true;
                  endedAt = System.nanoTime();
                  endedPolls++;
                  thread.interrupt();
                }
              } finally {
                lock.unlock();
              }
            });
  }

  /** Whether no poll this stream ended can still hold its slot at SOAR (under the lock). */
  private boolean mayEnd() {
    return !endedAny || System.nanoTime() - endedAt >= Duration.ofSeconds(waitSeconds).toNanos();
  }

  private boolean serves(Member m) {
    Position p = m.position();
    if (p.fresh()) {
      // No poll serves a member without a place: it needs SOAR's current cursor, which a held
      // poll cannot give, so the held poll ends and the stream asks for it at once.
      return false;
    }
    if (polledFrom == null) {
      return true;
    }
    return polledAsk != null
        && polledAsk.covers(m.type(), live(m))
        && order(polledFrom) <= order(p);
  }

  /**
   * The id a fresh place at {@code cursor} has taken everything up to: the cursor itself, so a
   * page polled from further back for another node gives it nothing from before; null for a
   * cursor that is not a number.
   */
  static Long idAt(JsonNode cursor) {
    if (cursor == null) {
      return null;
    }
    long o = order(new Position(cursor, null));
    return o == Long.MAX_VALUE ? null : o;
  }

  /**
   * The order of positions, to find the one furthest behind: the last event id when there is one;
   * else the cursor itself, else (a cursor that is not a number) as far ahead as can be.
   *
   * <p>This and {@link #idAt} are the only places a cursor is compared with an event id. SOAR's
   * API promises it may be: every event of an answer has an id above its {@code after} and at most
   * its {@code cursor}, one increasing counter. A plugin that could not rely on that would need
   * more than these two: a new node and a node after a 409 would have no id to skip by.
   */
  static long order(Position p) {
    if (p.lastId() != null) {
      return p.lastId();
    }
    if (p.after() != null && p.after().canConvertToLong()) {
      return p.after().asLong();
    }
    if (p.after() != null && p.after().isString()) {
      try {
        return Long.parseLong(p.after().asString().strip());
      } catch (NumberFormatException notNumber) {
        // opaque: as far ahead as can be
      }
    }
    return Long.MAX_VALUE;
  }

  /**
   * The shared poll thread. It must not end while members are there, or every node of the stream
   * would listen to nothing, unsaid: what a poll throws is told and the loop goes on, and should
   * anything end the loop otherwise (an {@link Error}, which goes on to the thread's end
   * unchanged), the nodes are told and a fresh thread polls again after the wait.
   */
  private void run() {
    boolean ended = false;
    try {
      poll();
      ended = true;
    } finally {
      if (!ended) {
        again();
      }
    }
  }

  /** After the poll thread ended unexpectedly: the nodes are told, and a fresh thread follows. */
  private void again() {
    List<Member> told;
    lock.lock();
    try {
      if (thread != Thread.currentThread()) {
        return;
      }
      told = new ArrayList<>(members);
      thread =
          Thread.ofVirtual()
              .name("soar-events")
              .unstarted(
                  () -> {
                    rest();
                    run();
                  });
      thread.start();
    } finally {
      lock.unlock();
    }
    for (Member m : told) {
      try {
        m.trouble(ENDED);
      } catch (RuntimeException notNow) {
        // the fresh thread tells it again if the trouble stays
      }
    }
  }

  /** What the nodes are told when the poll thread ended unexpectedly. */
  static final String ENDED =
      "Reading SOAR's events ended unexpectedly; it starts again in a minute";

  private void poll() {
    while (true) {
      List<Member> ready;
      lock.lock();
      try {
        if (thread != Thread.currentThread()) {
          return;
        }
        Thread.interrupted();
        ready = new ArrayList<>();
        forgetOldUnknowns();
        for (Member m : members) {
          if (m.ready() && !gaveUp) {
            ready.add(m);
          }
        }
        if (ready.isEmpty()) {
          wake = false;
          try {
            changed.await(5, java.util.concurrent.TimeUnit.SECONDS);
          } catch (InterruptedException stopping) {
            // looked at again above
          }
          continue;
        }
        if (freshSince != 0) {
          // New nodes start together (a deploy): they are given their place by one call, so
          // the one that joins a moment later does not have to end the poll this one starts.
          long left = JOIN_WINDOW.toNanos() - (System.nanoTime() - freshSince);
          if (left > 0) {
            try {
              while (left > 0 && thread == Thread.currentThread()) {
                left = changed.awaitNanos(left);
              }
            } catch (InterruptedException stopping) {
              // looked at again above
            }
            continue;
          }
          freshSince = 0;
        }
        wake = false;
      } finally {
        lock.unlock();
      }
      try {
        round(ready);
      } catch (Stopping s) {
        // a member left or stepped in: looked at again above
      } catch (TriggerDisabled e) {
        // A member is being stopped: the server refuses its host's calls before the member has
        // left. The poll is every member's, so it goes on with the others.
        pauseForALeave();
      } catch (RuntimeException e) {
        // Whatever it was, this thread must not end: the nodes would listen to nothing, unsaid.
        try {
          failed(ready, Trouble.OPERATOR, "Reading SOAR's events failed: " + Why.of(e), null);
        } catch (Stopping | TriggerDisabled s) {
          pauseForALeave();
        }
      }
    }
  }

  /** Waits as after a refused poll, without a word; a change of members or a stop ends it. */
  private void rest() {
    try {
      idle(REFUSED_WAIT);
    } catch (Stopping s) {
      // looked at again by the caller
    }
  }

  /** Waits a moment for a member that is being stopped to leave. */
  private void pauseForALeave() {
    lock.lock();
    try {
      changed.await(100, java.util.concurrent.TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      // looked at again by the caller
    } finally {
      lock.unlock();
    }
  }

  /** Thrown when a wait or a call was ended by a change of members or a stop. */
  private static final class Stopping extends RuntimeException {
    private static final long serialVersionUID = 1L;

    Stopping() {
      super(null, null, false, false);
    }
  }

  /** What a member wants less what SOAR does not know now; null for every one. */
  private Set<String> live(Member m) {
    Set<String> all = m.entries();
    if (all == null) {
      return null;
    }
    Set<String> live = new TreeSet<>(all);
    lock.lock();
    try {
      live.removeAll(dropped.getOrDefault(m.type(), Map.of()).keySet());
    } finally {
      lock.unlock();
    }
    return live;
  }

  /** Entries left out long enough are asked for again (under the lock). */
  private void forgetOldUnknowns() {
    long now = System.nanoTime();
    dropped.forEach(
        (type, d) ->
            d.entrySet()
                .removeIf(
                    x ->
                        now - x.getValue()
                            >= unknownWaitNanos(unknownSince.get(type).get(x.getKey()))));
  }

  /** SOAR said (404) it does not know these entries of this type. */
  private void drop(String type, Set<String> entries) {
    lock.lock();
    try {
      long now = System.nanoTime();
      for (String e : entries) {
        dropped.computeIfAbsent(type, x -> new HashMap<>()).put(e, now);
        unknownSince.computeIfAbsent(type, x -> new HashMap<>()).putIfAbsent(e, now);
      }
    } finally {
      lock.unlock();
    }
  }

  /** Whether the shared poll leaves this entry out now, as SOAR does not know it. */
  boolean leavesOut(String type, String entry) {
    lock.lock();
    try {
      return dropped.getOrDefault(type, Map.of()).containsKey(entry);
    } finally {
      lock.unlock();
    }
  }

  /**
   * One page of one entry's events alone, answered at once: for a member that reads what it could
   * not while SOAR did not know the entry. On the member's own thread and host.
   */
  JsonNode alone(Member m, String entry, JsonNode after, int limit) throws NodeError {
    String filter = TYPE.equals(m.type()) ? "groups" : RECORD.equals(m.type()) ? "tables" : "names";
    KitRequest get =
        KitRequest.get("/events")
            .query("types", m.type())
            .query("after", after.isString() ? after.asString() : after.toString())
            .query("wait", "0")
            .query("limit", Integer.toString(limit))
            .query(filter, entry);
    try (KitHttp http = client(m.host(), ANSWER_GRACE);
        KitAnswer a = http.send(get)) {
      JsonNode j = OddAnswer.object(a, "its events", "events", true);
      lock.lock();
      try {
        unknownSince.computeIfAbsent(m.type(), t -> new HashMap<>()).remove(entry);
      } finally {
        lock.unlock();
      }
      return j;
    } catch (CallFailed f) {
      if (f.status() == 404) {
        drop(m.type(), Set.of(entry));
      }
      throw f;
    }
  }

  /**
   * Tells each member which of its entries SOAR does not know (one that was not ready when SOAR
   * said so too), and leaves out the members that then have nothing to ask for: their place stays,
   * and must not pull the shared poll back to it.
   */
  private List<Member> withSomethingToAsk(List<Member> ready) {
    List<Member> asking = new ArrayList<>();
    for (Member m : ready) {
      Set<String> all = m.entries();
      Set<String> live = live(m);
      if (all != null && live.size() < all.size()) {
        Set<String> gone = new TreeSet<>(all);
        gone.removeAll(live);
        m.unknown(gone);
      }
      if (live == null || !live.isEmpty()) {
        asking.add(m);
      }
    }
    return asking;
  }

  private void round(List<Member> all) {
    List<Member> ready = withSomethingToAsk(all);
    if (ready.isEmpty()) {
      idle(Duration.ofSeconds(5));
      return;
    }
    List<Member> fresh = new ArrayList<>();
    for (Member m : ready) {
      if (m.position().fresh()) {
        fresh.add(m);
      }
    }
    TriggerHost<?> host = ready.getFirst().host();
    if (!fresh.isEmpty()) {
      // From now: SOAR answers a poll without `after` at once with its current cursor.
      JsonNode answer = call(host, ready, null, askFor(ready), 0);
      if (answer == null) {
        return;
      }
      JsonNode cursor = answer.path("cursor");
      for (Member m : fresh) {
        m.startAt(cursor);
      }
      return;
    }
    // The one furthest behind; among equals, the one after the last base, in turn, so a node
    // whose place cannot be ordered (no event id yet) is not passed over for ever.
    long min = Long.MAX_VALUE;
    for (Member m : ready) {
      min = Math.min(min, order(m.position()));
    }
    List<Member> lowest = new ArrayList<>();
    for (Member m : ready) {
      if (order(m.position()) == min) {
        lowest.add(m);
      }
    }
    int next = lowest.indexOf(lastBase) + 1;
    Member base = lowest.get(next % lowest.size());
    lastBase = base;
    Position from = base.position();
    Ask asked = askFor(ready);
    if (asked == null) {
      // Everything asked for is unknown to SOAR: nothing to poll for until that changes.
      idle(REFUSED_WAIT);
      return;
    }
    lock.lock();
    try {
      polling = true;
      polledFrom = from;
      polledAsk = asked;
    } finally {
      lock.unlock();
    }
    JsonNode answer;
    try {
      answer = call(host, ready, from.after(), asked, waitSeconds);
    } finally {
      lock.lock();
      try {
        polling = false;
        polledFrom = null;
        polledAsk = null;
      } finally {
        lock.unlock();
      }
    }
    if (answer == null) {
      return;
    }
    List<JsonNode> events = new ArrayList<>();
    for (JsonNode e : answer.path("events")) {
      events.add(e);
    }
    Page page = new Page(from.after(), answer.path("cursor"), asked, List.copyOf(events));
    for (Member m : ready) {
      if (m.ready() && page.covers(m.type(), live(m))) {
        m.offer(page);
      }
    }
  }

  /**
   * The union of what these members want: their types, and per type their entries (null when one
   * wants every one) less what SOAR said it does not know. Null when nothing is left to ask for.
   */
  private Ask askFor(List<Member> ready) {
    Set<String> types = new TreeSet<>();
    Map<String, Set<String>> per = new HashMap<>();
    Set<String> every = new HashSet<>();
    for (Member m : ready) {
      types.add(m.type());
      if (m.entries() == null) {
        every.add(m.type());
      } else {
        per.computeIfAbsent(m.type(), t -> new TreeSet<>()).addAll(m.entries());
      }
    }
    Map<String, Set<String>> asked = new HashMap<>();
    lock.lock();
    try {
      long now = System.nanoTime();
      long out = switchedOffWait.toNanos();
      switchedOff.values().removeIf(since -> now - since >= out);
      for (String t : List.copyOf(types)) {
        if (switchedOff.containsKey(t)) {
          types.remove(t);
          continue;
        }
        if (every.contains(t) && OUTBOUND.equals(t)) {
          // Never every address: SOAR counts an address as read only while a poll names it, so
          // the poll names exactly the addresses of the running nodes.
          if (!per.containsKey(t)) {
            types.remove(t);
            continue;
          }
        } else if (every.contains(t)) {
          // A node on every table beside nodes on tables or views (on its own poll unless this
          // SOAR takes tables=*): every table, plus the others' entries for their view matching.
          if (RECORD.equals(t) && per.containsKey(t)) {
            Set<String> e = new TreeSet<>(per.get(t));
            e.removeAll(dropped.getOrDefault(t, Map.of()).keySet());
            if (!e.isEmpty()) {
              e.add(EVERY_TABLE);
              asked.put(t, e);
            }
          }
          continue;
        }
        Set<String> e = new TreeSet<>(per.getOrDefault(t, Set.of()));
        e.removeAll(dropped.getOrDefault(t, Map.of()).keySet());
        if (e.isEmpty()) {
          types.remove(t);
        } else {
          asked.put(t, e);
        }
      }
    } finally {
      lock.unlock();
    }
    if (types.isEmpty()) {
      return null;
    }
    return new Ask(Set.copyOf(types), asked.get(TYPE), asked.get(RECORD), asked.get(OUTBOUND));
  }

  /**
   * One call of {@code /events}: SOAR's answer, or null after a failure was handled (members told,
   * the wait before the next try waited).
   */
  private JsonNode call(
      TriggerHost<?> host, List<Member> ready, JsonNode after, Ask ask, int wait) {
    if (ask == null) {
      idle(REFUSED_WAIT);
      return null;
    }
    waitForFloor();
    KitRequest get = KitRequest.get("/events").query("types", String.join(",", new TreeSet<>(ask.types())));
    if (after != null) {
      get = get.query("after", after.isString() ? after.asString() : after.toString());
      get = get.query("wait", Integer.toString(wait)).query("limit", Integer.toString(limit));
    }
    if (ask.types().contains(TYPE) && ask.groups() != null) {
      get = get.query("groups", String.join(",", ask.groups()));
    }
    if (ask.types().contains(RECORD) && ask.tables() != null) {
      get = get.query("tables", String.join(",", ask.tables()));
    }
    if (ask.types().contains(OUTBOUND) && ask.names() != null) {
      get = get.query("names", String.join(",", ask.names()));
    }
    Duration timeout = Duration.ofSeconds(wait).plus(ANSWER_GRACE);
    String secret = service.key().strip();
    long asked = System.nanoTime();
    try (KitHttp http = client(host, timeout);
        KitAnswer a = http.send(get)) {
      JsonNode j = OddAnswer.object(a, "its events", "events", true);
      tries = 0;
      refusals = 0;
      throttledSince = 0;
      if (after != null && j.path("events").isEmpty()) {
        floorUntil = asked + Math.min(floor.toNanos(), Duration.ofSeconds(wait).toNanos());
      }
      for (Member m : ready) {
        if (ask.types().contains(m.type())) {
          m.fine();
          Set<String> named = ask.of(m.type());
          if (named != null) {
            m.known(named);
            lock.lock();
            try {
              unknownSince.computeIfAbsent(m.type(), t -> new HashMap<>()).keySet().removeAll(named);
            } finally {
              lock.unlock();
            }
          }
        }
      }
      if (limit < startLimit) {
        limit = Math.min(startLimit, limit * 2);
      }
      return j;
    } catch (CallFailed f) {
      if (f.kind() == CallFailed.Kind.STOPPED || Thread.currentThread().isInterrupted()) {
        throw new Stopping();
      }
      handle(f, ready, after, ask);
      return null;
    } catch (OddAnswer e) {
      failed(ready, Trouble.NOT_NOW, e.getMessage() + "; still trying", e.retryAfter());
      return null;
    } catch (NodeError e) {
      failed(
          ready,
          Trouble.of(e),
          "Reading SOAR's events failed: " + Why.of(e).replace(secret, "*****"),
          null);
      return null;
    } catch (com.modcron.node.Overloaded e) {
      if (limit > 1) {
        // No working memory for a page this long: a shorter one may fit.
        limit = Math.max(1, limit / 2);
        return null;
      }
      // No working memory for the answer now: wait a little, nothing is lost.
      for (Member m : ready) {
        m.trouble("Reading SOAR's events was put off: " + Why.of(e));
      }
      idle(Duration.ofSeconds(5));
      return null;
    }
  }

  private void handle(CallFailed f, List<Member> ready, JsonNode after, Ask ask) {
    int status = f.status();
    JsonNode body = null;
    try {
      body = Json.MAPPER.readTree(f.answer());
    } catch (RuntimeException notJson) {
      // the kit's words then
    }
    if (status == 409 && body != null && OddAnswer.isCursor(body.path("current"))) {
      JsonNode current = body.path("current");
      JsonNode oldest = body.path("oldest");
      // Whether the place was above SOAR's current one (a restore).
      Boolean ahead =
          after != null && order(new Position(after, null)) > order(new Position(current, null));
      for (Member m : ready) {
        if (after != null && after.equals(m.position().after())) {
          m.gap(oldest, current, ahead);
        }
      }
      floorUntil = System.nanoTime() + floor.toNanos();
      return;
    }
    if (status == 404 && body != null && body.path("unknown").isArray()) {
      Set<String> unknown = new TreeSet<>();
      for (JsonNode u : body.path("unknown")) {
        unknown.add(u.asString(""));
      }
      Map<String, Set<String>> perType = unknownPerType(ask, unknown, body.path("error").asString(""));
      if (!perType.isEmpty()) {
        perType.forEach(this::drop); // each is left out of the type that asked for it
        withSomethingToAsk(ready); // told now, not at the next poll
        return;
      }
    }
    if (status == 400 && f.answer() != null && f.answer().contains("limit") && limit > 1) {
      limit = Math.max(1, limit / 2);
      return;
    }
    if (f.kind() == CallFailed.Kind.TOO_LARGE && limit > 1) {
      limit = Math.max(1, limit / 2);
      return;
    }
    String type = typeOf(Integration.capabilityOf(f));
    if (status == 403 && type != null && ask.types().contains(type) && ask.types().size() > 1) {
      // Only this type's capability is off: its nodes get the alarm, the others go on at once.
      lock.lock();
      try {
        switchedOff.put(type, System.nanoTime());
      } finally {
        lock.unlock();
      }
      for (Member m : ready) {
        if (type.equals(m.type())) {
          m.trouble(f.getMessage());
        }
      }
      return;
    }
    Trouble kind = Trouble.of(f);
    String words = f.getMessage();
    if (status == 429) {
      // Right after a fast restart or deploy the old polls stay open at SOAR up to their wait:
      // tried again quietly, with the alarm only once it lasts longer than such a poll can.
      long now = System.nanoTime();
      if (throttledSince == 0) {
        throttledSince = now;
      }
      if (now - throttledSince < quiet429.toNanos()) {
        // SOAR says when to come again (Retry-After, 1 s); else a second.
        Duration w = f.retryAfter() != null ? f.retryAfter() : Duration.ofSeconds(1);
        idle(w);
        return;
      }
      words =
          words
              + " (SOAR lets one integration key hold "
              + SOAR_OPEN_POLLS
              + " event polls at once: another server, or another tool, is using this key's)";
    }
    failed(ready, kind, words, f.retryAfter());
  }

  /** A poll failed: the members are told, and the wait before the next try is waited. */
  private void failed(List<Member> ready, Trouble kind, String words, Duration retryAfter) {
    tries++;
    boolean stop;
    lock.lock();
    try {
      refusals = kind == Trouble.SIGN_IN ? refusals + 1 : 0;
      stop = refusals >= Trouble.REFUSALS_TO_STOP;
      gaveUp = stop;
    } finally {
      lock.unlock();
    }
    if (stop) {
      for (Member m : ready) {
        m.stoppedPolling(STOPPED);
      }
      return;
    }
    for (Member m : ready) {
      m.trouble(words);
    }
    // A refused key or request is not asked again sooner than it was before.
    idle(
        kind == Trouble.SIGN_IN || kind == Trouble.OPERATOR
            ? REFUSED_WAIT
            : kind.wait(tries, retryAfter));
  }

  /**
   * The alarm once the key was refused too often. Modcron shows the first 200 characters of an
   * alarm: what brings the node back must be among them.
   */
  static final String STOPPED =
      "SOAR refused the integration key "
          + Trouble.REFUSALS_TO_STOP
          + " times in a row, so this node has stopped polling. Put the right key in the service,"
          + " then reset the node, or change and deploy its flow.";

  /** Waits out {@link #floor} after an answer without events; a change of members does not end it. */
  private void waitForFloor() {
    long left = floorUntil - System.nanoTime();
    if (left <= 0) {
      return;
    }
    try {
      Thread.sleep(Duration.ofNanos(left));
    } catch (InterruptedException e) {
      throw new Stopping();
    }
  }

  /**
   * Which type each entry of a 404 belongs to: the type whose entries asked for it. An entry
   * asked for by more than one type (a table and an address of the same name) goes to the type
   * SOAR's words name ("no address", "no table" or "no view", "no group"), or to every one of them
   * when the words name none.
   */
  static Map<String, Set<String>> unknownPerType(Ask ask, Set<String> unknown, String error) {
    String said = error == null ? "" : error.strip().toLowerCase(java.util.Locale.ROOT);
    String named =
        said.startsWith("no address")
            ? OUTBOUND
            : said.startsWith("no table") || said.startsWith("no view")
                ? RECORD
                : said.startsWith("no group") ? TYPE : null;
    Map<String, Set<String>> per = new HashMap<>();
    for (String u : unknown) {
      List<String> askers = new ArrayList<>();
      for (String t : List.of(TYPE, RECORD, OUTBOUND)) {
        Set<String> asked = ask.types().contains(t) ? ask.of(t) : null;
        if (asked != null && asked.contains(u)) {
          askers.add(t);
        }
      }
      if (askers.size() > 1 && named != null && askers.contains(named)) {
        askers = List.of(named);
      }
      for (String t : askers) {
        per.computeIfAbsent(t, x -> new TreeSet<>()).add(u);
      }
    }
    return per;
  }

  /** The event type a capability brings, or null. */
  static String typeOf(String capability) {
    if (capability == null) {
      return null;
    }
    return switch (capability) {
      case CAPABILITY -> TYPE;
      case SoarIntegrationDatatableIn.CAPABILITY -> RECORD;
      case OUTBOUND_CAPABILITY -> OUTBOUND;
      default -> null;
    };
  }

  private static Duration waitOf(Duration d) {
    return testWait != null ? testWait : d;
  }

  /** Waits before the next try; a change of members ends it early. */
  private void idle(Duration d) {
    Duration w = waitOf(d);
    lock.lock();
    try {
      wake = false;
      long left = w.toNanos();
      while (left > 0 && !wake && thread == Thread.currentThread()) {
        left = changed.awaitNanos(left);
      }
    } catch (InterruptedException e) {
      throw new Stopping();
    } finally {
      lock.unlock();
    }
  }

  private KitHttp client(TriggerHost<?> host, Duration timeout) throws NodeError {
    String k = service.key().strip();
    try {
      return KitHttp.of(host, Integration.base(service.url()), TlsTrust.VERIFIED)
          .waits(d -> Thread.sleep(d))
          .answerCap(ANSWER_CAP)
          .service(Integration.SOAR)
          .timeout(timeout)
          .maxTries(1)
          .secret(k)
          .secretHeader("Authorization", "Bearer " + k)
          .header("Accept", "application/json")
          .errorWords(Integration::words)
          .build();
    } catch (IllegalArgumentException e) {
      throw new NodeError("The SOAR address is not usable: " + Why.of(e));
    }
  }
}
