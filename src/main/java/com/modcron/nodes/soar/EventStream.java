package com.modcron.nodes.soar;

import com.modcron.kit.CallFailed;
import com.modcron.kit.KitAnswer;
import com.modcron.kit.KitHttp;
import com.modcron.kit.KitRequest;
import com.modcron.kit.Why;
import com.modcron.node.NodeError;
import com.modcron.node.TlsTrust;
import com.modcron.node.TriggerHost;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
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
 * that is furthest behind ({@link #order}), asks for the union of the ready members' groups, and
 * offers every page to every ready member whose groups it covers. A member skips the events it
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

  /**
   * Whether a cursor is in the order of event ids: SOAR's API promises it (every event of an answer
   * has an id above its {@code after} and at most its {@code cursor}: one increasing counter). True: a node with no event id yet
   * is ordered by its cursor, and a new node starts from SOAR's current cursor. False (if SOAR will
   * not say so): a new node starts where the furthest node on the stream stands, and asks SOAR for
   * its current cursor only when no node on the stream has a place. False is not kept working:
   * a new node and a node after a 409 would then have no id to skip by (their tests say so), so
   * it would need more than this switch.
   */
  static final boolean CURSOR_IN_ID_ORDER = true;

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

  /** The longest wait between two polls while SOAR cannot be reached. */
  static final Duration MAX_OUTAGE_WAIT = SoarPoller.MAX_OUTAGE_WAIT;

  /** The wait after a refusal that waiting will not fix by itself (a refused key, a bad request). */
  static final Duration REFUSED_WAIT = Duration.ofSeconds(60);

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
   * One answer of SOAR: polled from {@code from}, for these groups (null: every group), ending at
   * {@code cursor}.
   */
  record Page(JsonNode from, JsonNode cursor, Set<String> groups, List<JsonNode> events) {
    /** Whether the page asked for every group the member wants. */
    boolean covers(Set<String> wanted) {
      return groups == null || (wanted != null && groups.containsAll(wanted));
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

    /** The group ids it wants; null for every group. */
    Set<String> groups();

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

    /** SOAR knows none of these group ids (404): it leaves them out and says so. */
    void unknown(Set<String> groupIds);

    /** A poll failed; the words are for its alarm and log. */
    void trouble(String words, boolean outage);

    /** A poll worked. */
    void fine();
  }

  // ---- the streams of this server, one per service key ----

  private static final Map<String, EventStream> STREAMS = new HashMap<>();

  /** Joins the stream of this service, starting it if it is the first member. */
  static EventStream join(SoarIntegrationService service, Member m) {
    String key = Integration.Shared.keyOf(service);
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
  private final Set<String> dropped = new TreeSet<>();
  private Thread thread;
  private boolean polling;
  private Position polledFrom;
  private Set<String> polledGroups;
  private boolean wake;
  private int limit = startLimit;
  private int outageTries;
  private long throttledSince;
  private Member lastBase;

  private EventStream(String key, SoarIntegrationService service) {
    this.key = key;
    this.service = service;
  }

  private void add(Member m) {
    lock.lock();
    try {
      members.add(m);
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
      thread.interrupt();
    }
  }

  private boolean serves(Member m) {
    Position p = m.position();
    if (p.fresh() || polledFrom == null) {
      return !p.fresh() || polledFrom != null;
    }
    boolean groupsOk = polledGroups == null || (m.groups() != null && polledGroups.containsAll(m.groups()));
    return groupsOk && order(polledFrom) <= order(p);
  }

  /**
   * The order of positions, to find the one furthest behind: the last event id when there is one;
   * else the cursor itself, which SOAR's note places in the same order (every event of an answer
   * has an id above its {@code after} and at most its {@code cursor}); else (a cursor that is not
   * a number) as far ahead as can be. The only place a cursor is compared with an id.
   */
  /**
   * The id a fresh place at {@code cursor} has taken everything up to: the cursor itself when
   * cursors are in the order of ids (SOAR's promise), so a page polled from further back for
   * another node gives it nothing from before; else null.
   */
  static Long idAt(JsonNode cursor) {
    if (!CURSOR_IN_ID_ORDER || cursor == null) {
      return null;
    }
    long o = order(new Position(cursor, null));
    return o == Long.MAX_VALUE ? null : o;
  }

  static long order(Position p) {
    if (p.lastId() != null) {
      return p.lastId();
    }
    if (!CURSOR_IN_ID_ORDER) {
      return Long.MAX_VALUE;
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

  private void run() {
    while (true) {
      List<Member> ready;
      lock.lock();
      try {
        if (thread != Thread.currentThread()) {
          return;
        }
        Thread.interrupted();
        ready = new ArrayList<>();
        for (Member m : members) {
          if (m.ready()) {
            ready.add(m);
          }
        }
        if (ready.isEmpty() || (!wake && ready.isEmpty())) {
          wake = false;
          try {
            changed.await(5, java.util.concurrent.TimeUnit.SECONDS);
          } catch (InterruptedException stopping) {
            // looked at again above
          }
          continue;
        }
        wake = false;
      } finally {
        lock.unlock();
      }
      try {
        round(ready);
      } catch (Stopping s) {
        // a member left or stepped in: looked at again above
      }
    }
  }

  /** Thrown when a wait or a call was ended by a change of members or a stop. */
  private static final class Stopping extends RuntimeException {
    private static final long serialVersionUID = 1L;

    Stopping() {
      super(null, null, false, false);
    }
  }

  private void round(List<Member> ready) {
    List<Member> fresh = new ArrayList<>();
    for (Member m : ready) {
      if (m.position().fresh()) {
        fresh.add(m);
      }
    }
    TriggerHost<?> host = ready.getFirst().host();
    if (!fresh.isEmpty() && !CURSOR_IN_ID_ORDER) {
      Position furthest = null;
      for (Member m : ready) {
        Position p = m.position();
        if (!p.fresh() && p.lastId() != null && (furthest == null || p.lastId() > furthest.lastId())) {
          furthest = p;
        }
      }
      if (furthest != null) {
        for (Member m : fresh) {
          m.startAt(furthest.after(), furthest.lastId());
        }
        return;
      }
    }
    if (!fresh.isEmpty()) {
      // From now: SOAR answers a poll without `after` at once with its current cursor.
      JsonNode answer = call(host, ready, null, null, 0);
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
    Set<String> groups = new LinkedHashSet<>();
    boolean all = false;
    for (Member m : ready) {
      if (m.groups() == null) {
        all = true;
      } else {
        groups.addAll(m.groups());
      }
    }
    Set<String> asked = all ? null : new TreeSet<>(groups);
    if (asked != null) {
      asked.removeAll(dropped);
      if (asked.isEmpty()) {
        // Every group asked for is unknown to SOAR: nothing to poll for until that changes.
        idle(REFUSED_WAIT);
        return;
      }
    }
    lock.lock();
    try {
      polling = true;
      polledFrom = from;
      polledGroups = asked;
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
        polledGroups = null;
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
      if (m.ready() && page.covers(m.groups())) {
        m.offer(page);
      }
    }
  }

  /**
   * One call of {@code /events}: SOAR's answer, or null after a failure was handled (members told,
   * the wait before the next try waited).
   */
  private JsonNode call(
      TriggerHost<?> host, List<Member> ready, JsonNode after, Set<String> groups, int wait) {
    KitRequest get = KitRequest.get("/events").query("types", TYPE);
    if (after != null) {
      get = get.query("after", after.isString() ? after.asString() : after.toString());
      get = get.query("wait", Integer.toString(wait)).query("limit", Integer.toString(limit));
    }
    if (groups != null) {
      get = get.query("groups", String.join(",", groups));
    }
    Duration timeout = Duration.ofSeconds(wait).plus(ANSWER_GRACE);
    String secret = service.key().strip();
    try (KitHttp http = client(host, timeout);
        KitAnswer a = http.send(get)) {
      JsonNode j = Integration.json(a);
      outageTries = 0;
      throttledSince = 0;
      for (Member m : ready) {
        m.fine();
      }
      if (limit < startLimit) {
        limit = Math.min(startLimit, limit * 2);
      }
      return j;
    } catch (CallFailed f) {
      if (f.kind() == CallFailed.Kind.STOPPED || Thread.currentThread().isInterrupted()) {
        throw new Stopping();
      }
      handle(f, ready, after, groups);
      return null;
    } catch (NodeError e) {
      String words = Why.of(e).replace(secret, "*****");
      for (Member m : ready) {
        m.trouble("Reading SOAR's events failed: " + words, false);
      }
      idle(REFUSED_WAIT);
      return null;
    } catch (com.modcron.node.Overloaded e) {
      // No working memory for the answer now: wait a little, nothing is lost.
      for (Member m : ready) {
        m.trouble("Reading SOAR's events was put off: " + Why.of(e), false);
      }
      idle(Duration.ofSeconds(5));
      return null;
    }
  }

  private void handle(CallFailed f, List<Member> ready, JsonNode after, Set<String> groups) {
    int status = f.status();
    JsonNode body = null;
    try {
      body = Json.MAPPER.readTree(f.answer());
    } catch (RuntimeException notJson) {
      // the kit's words then
    }
    if (status == 409 && body != null && body.has("current")) {
      JsonNode current = body.path("current");
      JsonNode oldest = body.path("oldest");
      // Whether the place was above SOAR's current one (a restore): known only when cursors are in
      // the order of ids; else null, and the words say both.
      Boolean ahead =
          !CURSOR_IN_ID_ORDER
              ? null
              : after != null && order(new Position(after, null)) > order(new Position(current, null));
      for (Member m : ready) {
        if (after != null && after.equals(m.position().after())) {
          m.gap(oldest, current, ahead);
        }
      }
      return;
    }
    if (status == 404 && body != null && body.path("unknown").isArray()) {
      Set<String> unknown = new TreeSet<>();
      for (JsonNode u : body.path("unknown")) {
        unknown.add(u.asString(""));
      }
      lock.lock();
      try {
        dropped.addAll(unknown);
      } finally {
        lock.unlock();
      }
      for (Member m : ready) {
        Set<String> mine = m.groups();
        if (mine != null) {
          Set<String> hit = new TreeSet<>(mine);
          hit.retainAll(unknown);
          if (!hit.isEmpty()) {
            m.unknown(hit);
          }
        }
      }
      return;
    }
    if (status == 400 && f.answer() != null && f.answer().contains("limit") && limit > 1) {
      limit = Math.max(1, limit / 2);
      return;
    }
    if (f.kind() == CallFailed.Kind.TOO_LARGE && limit > 1) {
      limit = Math.max(1, limit / 2);
      return;
    }
    boolean outage = f.kind().outage();
    String words = f.getMessage();
    if (status == 429) {
      // Right after a fast restart or deploy the old polls stay open at SOAR up to their wait:
      // tried again quietly, with the alarm only once it lasts longer than such a poll can.
      long now = System.nanoTime();
      if (throttledSince == 0) {
        throttledSince = now;
      }
      if (now - throttledSince < quiet429.toNanos()) {
        Duration w = Duration.ofSeconds(5);
        if (f.retryAfter() != null && f.retryAfter().compareTo(w) > 0) {
          w = f.retryAfter();
        }
        idle(w);
        return;
      }
      words =
          words
              + " (SOAR lets one integration key hold "
              + SOAR_OPEN_POLLS
              + " event polls at once: another server, or another tool, is using this key's)";
    }
    for (Member m : ready) {
      m.trouble(words, outage);
    }
    if (outage) {
      outageTries++;
      long seconds = Math.min(MAX_OUTAGE_WAIT.toSeconds(), 1L << Math.min(outageTries, 10));
      Duration w = Duration.ofSeconds(seconds);
      if (f.retryAfter() != null && f.retryAfter().compareTo(w) > 0) {
        w = f.retryAfter();
      }
      idle(w);
    } else {
      idle(REFUSED_WAIT);
    }
  }

  /** Waits before the next try; a change of members ends it early. */
  private void idle(Duration d) {
    Duration w = testWait != null ? testWait : d;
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
