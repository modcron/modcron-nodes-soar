package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * What the stream asks for, and offers, once SOAR said (404) it does not know a group or a table.
 * The members are stand-ins that the test controls (when each is ready, what it wants), so a member
 * that was not asked when SOAR answered, and steps back in after, can be told apart from one that
 * was told; SOAR is its recorded stand-in, with the one made-up answer each test names.
 */
class EventStreamUnknownEntriesTest {
  RecordedEvents soar;
  final List<Fake> members = new ArrayList<>();
  EventStream stream;

  /** A member whose readiness and entries the test sets. */
  static class Fake implements EventStream.Member {
    final TestHost<?> host;
    final String type;
    final Set<String> entries;
    volatile boolean ready;
    volatile EventStream.Position position;
    final List<Set<String>> told = new CopyOnWriteArrayList<>();
    final List<EventStream.Page> offered = new CopyOnWriteArrayList<>();

    Fake(TestHost<?> host, String type, Set<String> entries, boolean ready, long at) {
      this.host = host;
      this.type = type;
      this.entries = entries == null ? null : new TreeSet<>(entries);
      this.ready = ready;
      this.position =
          new EventStream.Position(Json.MAPPER.getNodeFactory().numberNode(at), at);
    }

    @Override
    public TestHost<?> host() {
      return host;
    }

    @Override
    public EventStream.Position position() {
      return position;
    }

    @Override
    public String type() {
      return type;
    }

    @Override
    public synchronized Set<String> entries() {
      return entries == null ? null : Set.copyOf(entries);
    }

    @Override
    public boolean ready() {
      return ready;
    }

    @Override
    public void startAt(JsonNode cursor) {
      position = new EventStream.Position(cursor, EventStream.idAt(cursor));
    }

    @Override
    public void startAt(JsonNode cursor, Long lastId) {
      position = new EventStream.Position(cursor, lastId);
    }

    @Override
    public boolean offer(EventStream.Page page) {
      position = position.after(page);
      offered.add(page);
      return true;
    }

    @Override
    public void gap(JsonNode oldest, JsonNode current, Boolean ahead) {}

    @Override
    public synchronized void unknown(Set<String> gone) {
      told.add(Set.copyOf(gone));
      if (entries != null) {
        entries.removeAll(gone);
        if (entries.isEmpty()) {
          ready = false;
        }
      }
    }

    @Override
    public void trouble(String words) {}

    @Override
    public void fine() {}
  }

  @BeforeEach
  void up() throws Exception {
    soar = new RecordedEvents();
    soar.capabilities = "datatables/capabilities";
    EventStream.waitSeconds = 1;
    EventStream.testWait = Duration.ofMillis(50);
    Integration.Shared.forget();
  }

  @AfterEach
  void down() {
    for (Fake m : members) {
      if (stream != null) {
        stream.leave(m);
      }
    }
    soar.close();
    EventStream.waitSeconds = 30;
    EventStream.testWait = null;
    SoarGroupInTest.await(() -> EventStream.running() == 0, "every stream ended");
  }

  Fake member(String type, Set<String> entries, boolean ready, long at) {
    var h = new TestHost<SoarIntegrationDatatableIn.Config>(
        new SoarIntegrationDatatableIn.Config("soar", null, null, List.of(), false));
    h.services.put("soar", soar.service());
    var m = new Fake(h, type, entries, ready, at);
    members.add(m);
    stream = EventStream.join(soar.service(), m, true);
    return m;
  }

  static final String G = EventStream.TYPE;
  static final String T = EventStream.RECORD;

  static String notFound(String... unknown) {
    var names = new StringBuilder();
    for (String u : unknown) {
      names.append(names.isEmpty() ? "" : ",").append('"').append(u).append('"');
    }
    return "raw:404:{\"ok\":false,\"error\":\"not known\",\"unknown\":[" + names + "]}";
  }

  /** The polls asked after this many were asked. */
  List<Map<String, String>> pollsFrom(int from) {
    return List.copyOf(soar.polls.subList(from, soar.polls.size()));
  }

  /**
   * Where the polls asked with the latest change start: the one stream has at most one poll in
   * flight, and that one may have been asked before the change, though it is counted after it.
   */
  int afterTheOneInFlight() {
    return soar.polls.size() + 1;
  }

  void awaitPolls(int atLeast) {
    SoarGroupInTest.await(() -> soar.polls.size() >= atLeast, atLeast + " polls");
  }

  /**
   * An Error on the poll thread that every node of the service shares (here a stack overflow while
   * one node is told that a poll worked) ends that thread, but the nodes are told, and a fresh
   * thread polls again after the wait.
   */
  @Test
  void anErrorOnTheSharedPollThreadIsToldAndThePollsGoOn() {
    var troubles = new CopyOnWriteArrayList<String>();
    var fine = new java.util.concurrent.atomic.AtomicInteger();
    var once = new java.util.concurrent.atomic.AtomicBoolean(true);
    var h = new TestHost<SoarIntegrationDatatableIn.Config>(
        new SoarIntegrationDatatableIn.Config("soar", null, null, List.of(), false));
    h.services.put("soar", soar.service());
    var m =
        new Fake(h, T, Set.of("orders"), true, 5) {
          @Override
          public void fine() {
            if (once.getAndSet(false)) {
              throw new StackOverflowError();
            }
            fine.incrementAndGet();
          }

          @Override
          public void trouble(String words) {
            troubles.add(words);
          }
        };
    members.add(m);
    stream = EventStream.join(soar.service(), m, true);
    SoarGroupInTest.await(() -> fine.get() >= 2, "two good polls after the error");
    assertThat(troubles).containsExactly(EventStream.ENDED);
  }

  /**
   * After an Error ended the shared poll thread, the fresh thread waits before it polls, so an
   * Error that comes back at once cannot poll in a tight loop: no poll in the wait, polls after it.
   */
  @Test
  void theFreshPollThreadAfterAnErrorWaitsBeforeItPolls() throws Exception {
    EventStream.testWait = Duration.ofSeconds(2);
    var once = new java.util.concurrent.atomic.AtomicBoolean(true);
    var fine = new java.util.concurrent.atomic.AtomicInteger();
    var endedAt = new java.util.concurrent.atomic.AtomicInteger(-1);
    var h = new TestHost<SoarIntegrationDatatableIn.Config>(
        new SoarIntegrationDatatableIn.Config("soar", null, null, List.of(), false));
    h.services.put("soar", soar.service());
    var m =
        new Fake(h, T, Set.of("orders"), true, 5) {
          @Override
          public void fine() {
            if (once.getAndSet(false)) {
              throw new StackOverflowError();
            }
            fine.incrementAndGet();
          }

          @Override
          public void trouble(String words) {
            if (words.equals(EventStream.ENDED)) {
              endedAt.compareAndSet(-1, soar.polls.size());
            }
          }
        };
    members.add(m);
    stream = EventStream.join(soar.service(), m, true);
    SoarGroupInTest.await(() -> endedAt.get() >= 0, "the nodes told");
    Thread.sleep(1000); // half the wait
    assertThat(soar.polls.size()).as("no poll in the wait").isEqualTo(endedAt.get());
    SoarGroupInTest.await(() -> fine.get() >= 1, "a good poll after the wait");
  }

  /** A member that leaves during the wait after such an Error ends it: no fresh thread polls. */
  @Test
  void aLeaveDuringTheWaitAfterAnErrorStartsNoFreshPoll() throws Exception {
    EventStream.testWait = Duration.ofSeconds(1);
    var fine = new java.util.concurrent.atomic.AtomicInteger();
    var once = new java.util.concurrent.atomic.AtomicBoolean(true);
    var troubles = new CopyOnWriteArrayList<String>();
    var h = new TestHost<SoarIntegrationDatatableIn.Config>(
        new SoarIntegrationDatatableIn.Config("soar", null, null, List.of(), false));
    h.services.put("soar", soar.service());
    var m =
        new Fake(h, T, Set.of("orders"), true, 5) {
          @Override
          public void fine() {
            if (once.getAndSet(false)) {
              throw new StackOverflowError();
            }
            fine.incrementAndGet();
          }

          @Override
          public void trouble(String words) {
            troubles.add(words);
          }
        };
    stream = EventStream.join(soar.service(), m, true);
    SoarGroupInTest.await(() -> troubles.contains(EventStream.ENDED), "the nodes told");
    int polls = soar.polls.size();
    stream.leave(m);
    Thread.sleep(1500); // past the wait the leave ended
    assertThat(soar.polls.size()).isEqualTo(polls);
    assertThat(fine.get()).isZero();
    SoarGroupInTest.await(() -> EventStream.running() == 0, "no stream left");
  }

  /**
   * A member that was not asked when SOAR said 'invoices' is unknown steps back in, still wanting
   * it: the next polls must not ask for it, and must still ask for the rest.
   */
  @Test
  void aTableSoarDoesNotKnowIsLeftOutOfTheNextPollEvenForAMemberThatWasNotToldAndStepsBackIn() {
    soar.then(notFound("invoices"));
    soar.when = q -> "invoices,orders".equals(q.get("tables"));
    var told = member(T, Set.of("invoices"), true, 5);
    var away = member(T, Set.of("invoices"), false, 5);
    var rest = member(T, Set.of("orders"), true, 5);
    SoarGroupInTest.await(() -> !told.told.isEmpty(), "SOAR's 404 reached the first node");
    assertThat(away.told).isEmpty();
    soar.when = null;
    away.ready = true;
    stream.nudge(away);
    int from = afterTheOneInFlight();
    awaitPolls(from + 2);
    SoarGroupInTest.quiet();
    assertThat(pollsFrom(from)).isNotEmpty().allSatisfy(q -> assertThat(q).containsEntry("tables", "orders"));
    assertThat(rest.told).isEmpty();
  }

  /** The same, beside every table: the unknown one is left out, `*` goes on alone. */
  @Test
  void besideEveryTableATableSoarDoesNotKnowIsLeftOutOfTheNextPollForAMemberThatStepsBackIn() {
    soar.then(notFound("invoices"));
    soar.when = q -> "*,invoices".equals(q.get("tables"));
    var every = member(T, null, true, 5);
    var told = member(T, Set.of("invoices"), true, 5);
    var away = member(T, Set.of("invoices"), false, 5);
    SoarGroupInTest.await(() -> !told.told.isEmpty(), "SOAR's 404 reached the first node");
    soar.when = null;
    away.ready = true;
    stream.nudge(away);
    int from = afterTheOneInFlight();
    awaitPolls(from + 2);
    SoarGroupInTest.quiet();
    assertThat(pollsFrom(from)).isNotEmpty().allSatisfy(q -> assertThat(q).doesNotContainKey("tables"));
    assertThat(every.told).isEmpty();
  }

  /** One 404 naming the group g-9 and the table nope; both asked for in one poll. */
  void aGroupAndATableAreUnknown() {
    soar.then(notFound("g-9", "nope"));
    soar.when = q -> "g-1,g-9".equals(q.get("groups")) && "nope,orders".equals(q.get("tables"));
    var group = member(G, Set.of("g-1", "g-9"), true, 5);
    var table = member(T, Set.of("nope", "orders"), true, 5);
    SoarGroupInTest.await(() -> !group.told.isEmpty() && !table.told.isEmpty(), "both told");
    assertThat(group.told).containsExactly(Set.of("g-9"));
    assertThat(table.told).containsExactly(Set.of("nope"));
    soar.when = null;
  }

  @Test
  void aGroupAndATableOfTheSameNameAreToldApartBySoarsWordsInTheStream() {
    soar.then(
        "raw:404:{\"ok\":false,\"error\":\"no group 'shared'\",\"unknown\":[\"shared\"]}");
    soar.when =
        q -> "g-1,shared".equals(q.get("groups")) && "orders,shared".equals(q.get("tables"));
    var group = member(G, Set.of("g-1", "shared"), true, 5);
    var table = member(T, Set.of("orders", "shared"), true, 5);
    SoarGroupInTest.await(() -> !group.told.isEmpty(), "the group node told");
    soar.when = null;
    int from = afterTheOneInFlight();
    awaitPolls(from + 2);
    SoarGroupInTest.quiet();
    assertThat(group.told).containsExactly(Set.of("shared"));
    assertThat(table.told).isEmpty();
    assertThat(pollsFrom(from))
        .isNotEmpty()
        .allSatisfy(
            q -> assertThat(q).containsEntry("groups", "g-1").containsEntry("tables", "orders,shared"));
  }

  @Test
  void aTableNamedInTheSame404IsNotTakenForAnUnknownGroup() {
    aGroupAndATableAreUnknown();
    // a group that has the table's name (SOAR knows it) joins after
    var late = member(G, Set.of("g-1", "nope"), true, 5);
    int from = afterTheOneInFlight();
    awaitPolls(from + 2);
    SoarGroupInTest.quiet();
    assertThat(late.told).isEmpty();
    assertThat(pollsFrom(from))
        .isNotEmpty()
        .allSatisfy(q -> assertThat(q).containsEntry("groups", "g-1,nope").containsEntry("tables", "orders"));
  }

  @Test
  void aGroupNamedInTheSame404IsNotTakenForAnUnknownTable() {
    aGroupAndATableAreUnknown();
    // a table that has the group's name (SOAR knows it) joins after
    var late = member(T, Set.of("g-9", "orders"), true, 5);
    int from = afterTheOneInFlight();
    awaitPolls(from + 2);
    SoarGroupInTest.quiet();
    assertThat(late.told).isEmpty();
    assertThat(pollsFrom(from))
        .isNotEmpty()
        .allSatisfy(q -> assertThat(q).containsEntry("groups", "g-1").containsEntry("tables", "g-9,orders"));
  }

  /**
   * A page asked only for table T is not offered to a node on U that stepped back in while U is
   * unknown: it would move U's place past events of U that the page never held.
   */
  @Test
  void aPageThatDidNotAskForANodesTableIsNotOfferedToIt() {
    soar.then(notFound("u"));
    soar.when = q -> "t,u".equals(q.get("tables"));
    var onT = member(T, Set.of("t"), true, 5);
    var onUtold = member(T, Set.of("u"), true, 5);
    var onUaway = member(T, Set.of("u"), false, 5);
    SoarGroupInTest.await(() -> !onUtold.told.isEmpty(), "SOAR's 404 reached the node on u");
    // the next poll asks t alone; SOAR's page for it ends at 9
    var back = new java.util.concurrent.atomic.AtomicBoolean();
    // a few, as a poll cut off by the node stepping back in may have used one up
    for (int i = 0; i < 6; i++) {
      soar.then("raw:200:{\"ok\":true,\"cursor\":9,\"events\":[]}");
    }
    soar.when = q -> back.get() && "t".equals(q.get("tables"));
    onUaway.ready = true;
    stream.nudge(onUaway);
    back.set(true);
    SoarGroupInTest.await(() -> onT.position.after().asLong() == 9, "the page for t");
    SoarGroupInTest.quiet();
    assertThat(onT.position.after().asLong()).isEqualTo(9);
    assertThat(onUaway.offered).isEmpty();
    assertThat(onUaway.position.after().asLong()).isEqualTo(5);
  }
}
