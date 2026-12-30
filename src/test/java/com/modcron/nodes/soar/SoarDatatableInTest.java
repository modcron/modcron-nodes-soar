package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Message;
import com.modcron.node.ScheduledRun;
import com.modcron.nodes.soar.FakeSoar.Reply;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.api.Test;

class SoarDatatableInTest extends SoarTestBase {
  static final String ROWS = "/api/public/datatables/tasks/records";
  String[] page = {"[]"};

  /** When set, the rows answer this instead. */
  volatile Reply failure;

  void rows(String json) {
    page[0] = json;
  }

  /** What happens while a poll that is answered with a failure is under way. */
  volatile Runnable duringRefusedPoll = () -> {};

  void serve() {
    soar.on(
        "GET",
        ROWS,
        s -> {
          if (failure != null) {
            duringRefusedPoll.run();
            return failure;
          }
          int offset = Integer.parseInt(s.params().getOrDefault("offset", "0"));
          // rows is the whole table; serve it in pages of the requested size
          var all = FakeSoar.J.readTree(page[0]);
          int limit = Integer.parseInt(s.params().get("limit"));
          var out = FakeSoar.J.createArrayNode();
          for (int i = offset; i < Math.min(all.size(), offset + limit); i++) out.add(all.get(i));
          return ok("{\"table\":\"tasks\",\"total\":" + all.size() + ",\"rows\":" + out + "}");
        });
  }

  static String row(int n, String title, int version) {
    return "{\"#\":" + n + ",\"title\":\"" + title + "\",\"_version\":" + version + "}";
  }

  TestHost<SoarDatatableIn.Config> started(SoarDatatableIn node, String events, String firstRun) {
    var h = host(new SoarDatatableIn.Config("soar", "tasks", "key", events, 30, firstRun));
    node.start(h);
    return h;
  }

  static void tick(TestHost<?> h) {
    h.tick.accept(new ScheduledRun(Instant.now(), Instant.now()));
  }

  List<String> events(TestHost<?> h) {
    return h.emitted.stream()
        .map(e ->
            ((Message) e[1]).tags().iterator().next()
                + ":"
                + ((Message) e[1]).payload().path("#").asInt())
        .toList();
  }

  @Test
  void aStartOnTheSavedPlaceOfTheReleasedVersionPollsAtOnceInATickWithNothingLostOrTwice()
      throws Exception {
    serve();
    rows("[" + row(1, "a", 1) + "]");
    var released = new SoarDatatableIn();
    var h = started(released, "all", "from-now");
    tick(h); // the first run: the node context as the released version saved it
    released.stop(h);
    rows("[" + row(1, "a", 1) + "," + row(2, "b", 1) + "]");
    SoarPoller.immediate = true;
    var upgraded = new SoarDatatableIn(); // the new code, started on that context
    upgraded.start(h);
    // On a tick of the engine's schedule, counted from a last run one interval ago: due at once.
    assertThat(h.lastRun.plus(h.every)).isBeforeOrEqualTo(h.now());
    long end = System.currentTimeMillis() + 5000;
    while (h.emitted.isEmpty() && System.currentTimeMillis() < end) {
      Thread.sleep(20);
    }
    Thread.sleep(100);
    tick(h); // and on: nothing again
    upgraded.stop(h);
    assertThat(events(h)).containsExactly("entered:2");
    assertThat(h.failures).isEmpty();
  }

  @Test
  void fromNowThenEnteredChangedAndLeft() throws Exception {
    serve();
    rows("[" + row(1, "a", 1) + "," + row(2, "b", 1) + "]");
    var h = started(new SoarDatatableIn(), "all", "from-now");
    assertThat(h.every).hasSeconds(30);
    tick(h);
    assertThat(h.emitted).isEmpty(); // what is there is not news
    assertThat(soar.seen.getFirst().headers().get("authorization")).isEqualTo("Bearer KEY-123");

    rows("[" + row(2, "b!", 2) + "," + row(3, "c", 1) + "]"); // 1 left, 2 changed, 3 entered
    tick(h);
    assertThat(events(h)).containsExactly("changed:2", "entered:3", "left:1");
    var left = (Message) h.emitted.get(2)[1];
    assertThat(left.payload().size()).isEqualTo(1);

    tick(h); // nothing changed since
    assertThat(h.emitted).hasSize(3);
  }

  @Test
  void aVersionChangeOutsideTheViewsColumnsIsNotAChange() throws Exception {
    serve();
    rows("[" + row(1, "a", 1) + "]");
    var h = started(new SoarDatatableIn(), "all", "from-now");
    tick(h);
    rows("[" + row(1, "a", 2) + "]"); // same columns, only _version differs
    tick(h);
    assertThat(h.emitted).isEmpty();
  }

  @Test
  void emitExistingSendsEverythingOnce() throws Exception {
    serve();
    rows("[" + row(1, "a", 1) + "," + row(2, "b", 1) + "]");
    var h = started(new SoarDatatableIn(), "all", "emit-existing");
    tick(h);
    assertThat(events(h)).containsExactly("entered:1", "entered:2");
    tick(h);
    assertThat(h.emitted).hasSize(2);
  }

  @Test
  void theSelectedEventsOnly() throws Exception {
    serve();
    rows("[" + row(1, "a", 1) + "]");
    var h = started(new SoarDatatableIn(), "entered-or-changed", "from-now");
    tick(h);
    rows("[" + row(2, "b", 1) + "]");
    tick(h);
    assertThat(events(h)).containsExactly("entered:2"); // 1 left: not wanted
  }

  @Test
  void pagesThroughALongView() throws Exception {
    serve();
    StringBuilder b = new StringBuilder("[");
    for (int i = 1; i <= 1200; i++) b.append(i > 1 ? "," : "").append(row(i, "t" + i, 1));
    rows(b.append("]").toString());
    var h = started(new SoarDatatableIn(), "all", "emit-existing");
    tick(h);
    assertThat(h.emitted).hasSize(1200);
    assertThat(soar.seen).hasSize(3);
  }

  @Test
  void theSavedPlaceSurvivesARestartAndADifferentTableStartsOver() throws Exception {
    serve();
    rows("[" + row(1, "a", 1) + "]");
    var h = started(new SoarDatatableIn(), "all", "from-now");
    tick(h);
    // a new node instance with the same node context
    var h2 = host(new SoarDatatableIn.Config("soar", "tasks", "key", "all", 30, "from-now"));
    h2.contexts.putAll(h.contexts);
    new SoarDatatableIn().start(h2);
    rows("[" + row(1, "a", 1) + "," + row(2, "b", 1) + "]");
    tick(h2);
    assertThat(events(h2)).containsExactly("entered:2");
  }

  @Test
  void aRefusedKeyStopsThePollingAnOutageIsRetried() throws Exception {
    soar.on("GET", ROWS, Reply.error(503, "down"));
    var h = started(new SoarDatatableIn(), "all", "from-now");
    tick(h);
    assertThat(h.failures).isEmpty();
    assertThat(h.logLines).anyMatch(l -> l.startsWith("warn: Could not read the table"));

    var other = new FakeSoar();
    try {
      other.on("GET", ROWS, Reply.error(401, "bad key"));
      var h2 = host(new SoarDatatableIn.Config("soar", "tasks", "key", "all", 30, "from-now"));
      h2.services.put("soar", new SoarService(other.base()));
      new SoarDatatableIn().start(h2);
      tick(h2);
      assertThat(h2.alarm).contains("SOAR answered 401: bad key").doesNotContain("stopped");
      for (int i = 0; i < 40; i++) {
        h2.advance(java.time.Duration.ofSeconds(30));
        tick(h2);
      }
      assertThat(h2.alarm).contains("has stopped polling");
      assertThat(h2.failures).isEmpty(); // a failed trigger is started again, and signs in again
    } finally {
      other.close();
    }
  }

  /** A missing table once stopped the trigger after five polls: it could not come back by itself. */
  @Test
  void aMissingTableIsAskedForUntilItIsThereAgain() throws Exception {
    serve();
    rows("[" + row(1, "a", 1) + "]");
    var h = started(new SoarDatatableIn(), "all", "from-now");
    tick(h);
    failure = Reply.error(404, "no such table");
    for (int i = 0; i < 20; i++) {
      tick(h);
      assertThat(h.alarm).isEqualTo("SOAR answered 404: no such table; still trying");
      h.advance(java.time.Duration.ofMinutes(5)); // the longest wait: each tick polls
    }
    assertThat(count(h, "warn: Could not read the table")).isEqualTo(20);
    assertThat(h.failures).isEmpty();
    failure = null;
    rows("[" + row(1, "a", 1) + "," + row(2, "b", 1) + "]");
    tick(h);
    assertThat(h.alarm).isNull();
    assertThat(events(h)).containsExactly("entered:2");
  }

  /**
   * An answer without the records (from a proxy, while SOAR is away) was once read as an empty
   * view: every record left, and entered again after.
   */
  @org.junit.jupiter.params.ParameterizedTest(name = "{0}")
  @org.junit.jupiter.params.provider.CsvSource(
      delimiter = '|',
      value = {
        "empty 200|200|''",
        "204|204|''",
        "302 with no body|302|''",
        "JSON without rows|200|{\"ok\":true}",
        "rows that is no list|200|{\"rows\":{},\"total\":0}",
        "a web page|200|<html>sign in</html>"
      })
  void anAnswerWithoutTheRecordsIsNoEmptyView(String shape, int status, String body)
      throws Exception {
    serve();
    rows("[" + row(1, "a", 1) + "," + row(2, "b", 1) + "]");
    var h = started(new SoarDatatableIn(), "all", "from-now");
    tick(h);
    failure = new Reply(status, body.getBytes(), java.util.Map.of());
    for (int i = 0; i < 8; i++) {
      tick(h);
      assertThat(h.alarm).as("the alarm stands").contains("still");
      h.advance(java.time.Duration.ofMinutes(15));
    }
    assertThat(events(h)).isEmpty();
    failure = null;
    tick(h);
    assertThat(events(h)).as("the last view was kept").isEmpty();
    assertThat(h.alarm).isNull();
    assertThat(h.failures).isEmpty();
    rows("[" + row(2, "b", 1) + "]");
    tick(h);
    assertThat(events(h)).as("a real change still shows").containsExactly("left:1");
  }

  @Test
  void aServerThatCannotBeReachedIsTriedAtLeastOnceAMinute() throws Exception {
    serve();
    rows("[]");
    var h = started(new SoarDatatableIn(), "all", "from-now");
    tick(h);
    soar.down();
    for (int i = 0; i < 12; i++) {
      tick(h);
      h.advance(java.time.Duration.ofMinutes(1));
    }
    assertThat(count(h, "warn: Could not reach SOAR")).isEqualTo(12);
    assertThat(h.logLines.getLast()).contains("next in about 60 s");
  }

  /**
   * A refusal that comes after the stop (the engine ends a wait for room at a stop with one) is not
   * a busy flow: no alarm, no line, no failure, nothing sent, and the next start carries on from the
   * same place.
   */
  @Test
  void aRefusalAfterTheStopRaisesNoAlarm() throws Exception {
    serve();
    rows("[" + row(1, "a", 1) + "]");
    var node = new SoarDatatableIn();
    var h = started(node, "all", "from-now");
    tick(h);
    rows("[" + row(1, "a", 1) + "," + row(2, "b", 1) + "]");
    h.beforeRefusal = () -> node.stop(h);
    h.noRoom = "'t' was stopped while its message waited for room in 'b'; nothing was emitted";
    tick(h);
    Thread.interrupted(); // the tick ran on this thread
    assertThat(h.alarm).isNull();
    assertThat(h.logLines).noneMatch(l -> l.contains("was refused room"));
    assertThat(h.failures).isEmpty();
    assertThat(h.emitted).isEmpty();
    h.noRoom = null;
    h.beforeRefusal = null;
    new SoarDatatableIn().start(h); // a new start carries on from the saved place
    tick(h);
    assertThat(events(h)).containsExactly("entered:2");
  }

  /**
   * A flow that has no room refuses the row: the poll says so in the log and the alarm, never
   * fails the trigger, and the next poll after the flow takes messages sends it once and clears the
   * alarm.
   */
  @Test
  void aBackedUpFlowRaisesTheAlarmAndLosesNoRow() throws Exception {
    serve();
    rows("[" + row(1, "a", 1) + "]");
    var h = started(new SoarDatatableIn(), "all", "from-now");
    tick(h);
    rows("[" + row(1, "a", 1) + "," + row(2, "b", 1) + "]");
    String why = "the inbox of Output out is closed for want of memory";
    h.noRoom = why;
    for (int i = 0; i < 6; i++) {
      tick(h);
    }
    String text =
        "Polling SOAR was refused room, so it keeps its place and tries again at the next poll ("
            + why
            + ")";
    assertThat(h.alarm).isEqualTo(text);
    assertThat(h.logLines).filteredOn(l -> l.equals("warn: " + text)).hasSize(6);
    assertThat(h.failures).isEmpty();
    assertThat(h.emitted).isEmpty();
    h.noRoom = null;
    tick(h);
    assertThat(events(h)).containsExactly("entered:2");
    assertThat(h.alarm).isNull();
    tick(h);
    assertThat(events(h)).containsExactly("entered:2");
  }

  /** Polled by hand while the flow has no room: the caller is told, and the alarm is raised. */
  @Test
  void aBackedUpFlowFailsAPollByHandInWords() throws Exception {
    serve();
    rows("[" + row(1, "a", 1) + "]");
    var node = new SoarDatatableIn();
    var h = started(node, "all", "emit-existing");
    h.noRoom = "the inbox of Output out is closed for want of memory";
    assertThatThrownBy(() -> node.trigger(h, null))
        .isInstanceOf(com.modcron.node.NodeError.class)
        .hasMessage("The server has no room for this now: the inbox of Output out is closed for want of memory");
    assertThat(h.alarm)
        .startsWith("Polling SOAR was refused room, so it keeps its place and tries again at the next poll (the inbox of Output out");
    h.noRoom = null;
    node.trigger(h, null);
    assertThat(events(h)).containsExactly("entered:1");
    assertThat(h.alarm).isNull();
  }

  @Test
  void triggeredByHandItPollsOnceNowAsATickWould() throws Exception {
    serve();
    rows("[" + row(1, "a", 1) + "]");
    var node = new SoarDatatableIn();
    var h = started(node, "all", "from-now");
    node.trigger(h, null);
    assertThat(h.emitted).isEmpty(); // a first run from now, as a tick would make it
    rows("[" + row(1, "a", 1) + "," + row(2, "b", 1) + "]");
    node.trigger(h, null);
    assertThat(events(h)).containsExactly("entered:2");
    tick(h); // the tick goes on from the same place
    assertThat(h.emitted).hasSize(1);
    assertThatThrownBy(() -> node.trigger(h, FakeSoar.J.createObjectNode()))
        .isInstanceOf(com.modcron.node.NodeError.class)
        .hasMessage("This trigger takes no payload");
  }

  @Test
  void aFailedPollByHandIsTheCallersAndKeepsThePlace() throws Exception {
    serve();
    rows("[" + row(1, "a", 1) + "]");
    var node = new SoarDatatableIn();
    var h = started(node, "all", "from-now");
    node.trigger(h, null);
    var place =
        h.context(com.modcron.node.Context.Level.NODE).get(SoarDatatableIn.STATE_KEY).deepCopy();
    failure = Reply.error(401, "bad key");
    assertThatThrownBy(() -> node.trigger(h, null))
        .isInstanceOf(com.modcron.node.NodeError.class)
        .hasMessageContaining("401");
    assertThat(h.failures).isEmpty(); // a tick would fail the trigger; by hand it only reports
    assertThat(h.registrationClosed).isFalse();
    assertThat(h.context(com.modcron.node.Context.Level.NODE).get(SoarDatatableIn.STATE_KEY))
        .isEqualTo(place);
    assertThat(h.logLines).anyMatch(l -> l.contains("triggered by hand"));
  }

  @Test
  void aPollRunningRefusesATriggerByHand() throws Exception {
    var inPoll = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    soar.on(
        "GET",
        ROWS,
        s -> {
          inPoll.countDown();
          try {
            release.await(10, java.util.concurrent.TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return ok("{\"table\":\"tasks\",\"total\":0,\"rows\":[]}");
        });
    var node = new SoarDatatableIn();
    var h = started(node, "all", "from-now");
    var scheduled = java.util.concurrent.CompletableFuture.runAsync(() -> tick(h));
    assertThat(inPoll.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    assertThatThrownBy(() -> node.trigger(h, null))
        .isInstanceOf(com.modcron.node.AlreadyBeingTriggered.class)
        .hasMessage("It is already being triggered");
    release.countDown();
    scheduled.get(10, java.util.concurrent.TimeUnit.SECONDS);
    node.trigger(h, null);
  }

  @Test
  void validates() {
    var node = new SoarDatatableIn();
    var d = TestHost.draft(false, false, Set.of("key"));
    assertThat(
            node.validate(new SoarDatatableIn.Config("soar", "t", "key", "all", 60, "from-now"), d))
        .isEmpty();
    assertThat(node.validate(new SoarDatatableIn.Config("soar", "", "", "x", 2, "y"), d))
        .extracting("field")
        .contains("table", "secret", "events", "intervalSeconds", "firstRun");
  }

  /** A table of n rows served in pages; {@code between} runs when the second page is asked for. */
  List<tools.jackson.databind.node.ObjectNode> table(int n) throws Exception {
    List<tools.jackson.databind.node.ObjectNode> table = new java.util.ArrayList<>();
    for (int i = 1; i <= n; i++) {
      table.add((tools.jackson.databind.node.ObjectNode) FakeSoar.J.readTree(row(i, "t" + i, 1)));
    }
    return table;
  }

  void serveTable(
      List<tools.jackson.databind.node.ObjectNode> table, java.util.function.BooleanSupplier hook) {
    soar.on(
        "GET",
        ROWS,
        s -> {
          int offset = Integer.parseInt(s.params().getOrDefault("offset", "0"));
          int limit = Integer.parseInt(s.params().get("limit"));
          synchronized (table) {
            if (offset > 0) {
              hook.getAsBoolean();
            }
            var out = FakeSoar.J.createArrayNode();
            for (int i = offset; i < Math.min(table.size(), offset + limit); i++) {
              out.add(table.get(i));
            }
            return ok("{\"total\":" + table.size() + ",\"rows\":" + out + "}");
          }
        });
  }

  @Test
  void aDeleteBetweenPagesGivesNoFalseLeftAndTheRealLeftComesOnePollLater() throws Exception {
    var table = table(1000);
    boolean[] armed = {false};
    serveTable(
        table,
        () -> {
          if (armed[0]) {
            armed[0] = false;
            table.removeFirst(); // record 1 is deleted while the node is between pages
          }
          return true;
        });
    var h = started(new SoarDatatableIn(), "all", "from-now");
    tick(h);
    armed[0] = true;
    tick(h);
    assertThat(events(h))
        .as("the view is read again, record 1 is only provisionally gone")
        .isEmpty();
    tick(h);
    assertThat(events(h)).containsExactly("left:1");
    tick(h);
    assertThat(events(h)).containsExactly("left:1");
  }

  @Test
  void aDeleteAndAnInsertBetweenPagesDoNotMakeARecordLeaveAndEnter() throws Exception {
    var table = table(1000);
    boolean[] armed = {false};
    serveTable(
        table,
        () -> {
          if (armed[0]) {
            armed[0] = false;
            table.removeFirst(); // the total stays 1,000, so only the rows tell
            table.add(
                (tools.jackson.databind.node.ObjectNode)
                    FakeSoar.J.readTree(row(1001, "t1001", 1)));
          }
          return true;
        });
    var h = started(new SoarDatatableIn(), "all", "from-now");
    tick(h);
    armed[0] = true;
    tick(h);
    tick(h);
    assertThat(events(h)).doesNotContain("left:501", "entered:501");
  }

  @Test
  void theSavedPlaceIsWrittenOnlyWhenItChanged() throws Exception {
    serve();
    rows("[" + row(1, "a", 1) + "," + row(2, "b", 1) + "]");
    int[] sets = {0};
    var h =
        new TestHost<>(new SoarDatatableIn.Config("soar", "tasks", "key", "all", 30, "from-now")) {
          @Override
          public com.modcron.node.Context context(com.modcron.node.Context.Level level) {
            var c = super.context(level);
            return new com.modcron.node.Context() {
              public tools.jackson.databind.JsonNode get(String k) {
                return c.get(k);
              }

              public void set(String k, tools.jackson.databind.JsonNode v) {
                if (k.equals(SoarDatatableIn.STATE_KEY)) {
                  sets[0]++; // the place; the outbox and its count are small or one-off
                }
                c.set(k, v);
              }

              public void delete(String k) {
                c.delete(k);
              }

              public tools.jackson.databind.JsonNode update(
                  String k, java.util.function.UnaryOperator<tools.jackson.databind.JsonNode> f) {
                return c.update(k, f);
              }

              public Set<String> keys() {
                return c.keys();
              }
            };
          }
        };
    h.secrets.put("key", "KEY-123");
    h.services.put("soar", new SoarService(soar.base()));
    new SoarDatatableIn().start(h);
    tick(h);
    tick(h);
    tick(h);
    assertThat(sets[0]).isEqualTo(1);
    rows("[" + row(1, "a", 1) + "," + row(2, "b!", 2) + "]");
    tick(h);
    assertThat(sets[0]).isEqualTo(2);
    assertThat(events(h)).containsExactly("changed:2");
  }

  /** a stopped trigger's poll ends between two pages and saves nothing half-read. */
  @Test
  void aStopEndsThePollBetweenTwoPagesAndSavesNothingHalfRead() throws Exception {
    var node = new SoarDatatableIn();
    TestHost<?>[] hold = {null};
    boolean[] stopOnRead = {false};
    soar.on(
        "GET",
        ROWS,
        s -> {
          int offset = Integer.parseInt(s.params().getOrDefault("offset", "0"));
          if (stopOnRead[0]) {
            node.stop((TestHost<SoarDatatableIn.Config>) hold[0]); // stopped while page 1 is read
          }
          var page = new StringBuilder("[");
          for (int i = offset + 1; i <= Math.min(700, offset + 500); i++) {
            page.append(i > offset + 1 ? "," : "").append(row(i, stopOnRead[0] ? "new" : "r", 1));
          }
          return Reply.ok("{\"table\":\"tasks\",\"total\":700,\"rows\":" + page + "]}");
        });
    var h = started(node, "all", "from-now");
    hold[0] = h;
    tick(h);
    var place = h.contexts.get(com.modcron.node.Context.Level.NODE).get(SoarDatatableIn.STATE_KEY);
    stopOnRead[0] = true; // every record changed, but the poll is stopped after page 1
    tick(h);
    assertThat(h.emitted).isEmpty();
    assertThat(h.contexts.get(com.modcron.node.Context.Level.NODE).get(SoarDatatableIn.STATE_KEY))
        .isEqualTo(place);
    assertThat(soar.seen.stream().filter(x -> x.path().equals(ROWS))).hasSize(2 + 1);
  }

  /** a poll cut short (disabled part-way) used to send all again. */
  @Test
  void aPollCutShortSendsNothingTwice() throws Exception {
    serve();
    rows("[" + row(1, "a", 1) + "]");
    var h = started(new SoarDatatableIn(), "all", "from-now");
    tick(h);
    rows(
        "["
            + row(1, "a", 1)
            + ","
            + row(2, "b", 1)
            + ","
            + row(3, "c", 1)
            + ","
            + row(4, "d", 1)
            + "]");
    int[] emits = {0};
    var cut =
        new TestHost<>(new SoarDatatableIn.Config("soar", "tasks", "key", "all", 30, "from-now")) {
          @Override
          public void emit(String output, com.modcron.node.Message message) {
            if (++emits[0] == 3) {
              throw new com.modcron.node.TriggerDisabled("disabled"); // the third is refused
            }
            super.emit(output, message);
          }
        };
    cut.secrets.putAll(h.secrets);
    cut.services.putAll(h.services);
    cut.contexts.putAll(h.contexts);
    cut.recordFailures = true;
    var node = new SoarDatatableIn();
    node.start(cut);
    tick(cut); // sends 2 and 3, then the trigger is disabled
    tick(cut); // sends 4 only, from where it stopped
    tick(cut); // nothing new
    assertThat(events(cut)).containsExactly("entered:2", "entered:3", "entered:4");
    assertThat(cut.contexts.get(com.modcron.node.Context.Level.NODE))
        .doesNotContainKeys(SoarDatatableIn.OUTBOX_KEY, SoarDatatableIn.SENT_KEY);
  }

  /** the record limit is an alarm, and records past it never "leave". */
  @Test
  void overTheRecordLimitTheAlarmSaysSoAndRecordsPastItDoNotLeave() throws Exception {
    serve();
    int max = SoarDatatableIn.MAX_RECORDS;
    StringBuilder all = new StringBuilder("[");
    for (int i = 1; i <= max - 2; i++) {
      all.append(i > 1 ? "," : "").append(row(i, "r", 1));
    }
    rows(all + "]");
    var h = started(new SoarDatatableIn(), "all", "from-now");
    tick(h);
    assertThat(h.alarm).isNull();
    // Five more: the view has max + 3, the last three are past the limit.
    for (int i = max - 1; i <= max + 3; i++) {
      all.append(",").append(row(i, "r", 1));
    }
    rows(all + "]");
    tick(h);
    assertThat(events(h)).containsExactly("entered:" + (max - 1), "entered:" + max);
    assertThat(h.alarm)
        .startsWith("Test node follows only the first " + max + " records of the view, which has")
        .contains("records after #" + max);
    assertThat(h.logLines).anyMatch(l -> l.startsWith("warn: Test node follows only"));
    tick(h); // still over: the alarm stays, nothing leaves
    assertThat(h.alarm).isNotNull();
    assertThat(events(h)).hasSize(2);
    // Back under the limit: the alarm ends, and the records past it are new to the trigger.
    StringBuilder fewer = new StringBuilder("[");
    for (int i = 4; i <= max + 3; i++) {
      fewer.append(i > 4 ? "," : "").append(row(i, "r", 1));
    }
    rows(fewer + "]");
    tick(h);
    assertThat(h.alarm).isNull();
    assertThat(events(h)).doesNotContain("left:" + (max + 1));
  }

  /**
   * A poll that raised the record-limit alarm and was then refused by a flow with no room: the busy
   * alarm takes its place, and the next poll that works without either clears it.
   */
  @Test
  void theBusyAlarmClearsAfterAPollThatAlsoRaisedTheRecordLimit() throws Exception {
    serve();
    int max = SoarDatatableIn.MAX_RECORDS;
    StringBuilder all = new StringBuilder("[");
    for (int i = 1; i <= max + 3; i++) {
      all.append(i > 1 ? "," : "").append(row(i, "r", 1));
    }
    rows(all + "]");
    var h = started(new SoarDatatableIn(), "all", "emit-existing");
    h.noRoom = "the inbox of Output out is closed for want of memory";
    tick(h); // over the limit (its alarm), then the first row refused (the busy alarm)
    assertThat(h.alarm).startsWith("Polling SOAR was refused room, so it keeps its place");
    rows("[" + row(1, "r", 1) + "]"); // back under the limit
    h.noRoom = null;
    tick(h); // the events the first poll found are sent now, each once
    assertThat(events(h)).startsWith("entered:1").doesNotHaveDuplicates();
    assertThat(h.alarm).isNull();
  }

  // ------------------------------------------------- outages and the key (the poller rule)

  long count(TestHost<?> h, String prefix) {
    return h.logLines.stream().filter(l -> l.startsWith(prefix)).count();
  }

  @Test
  void anOutageNeverFailsTheTriggerAndLogsOneLineAtItsStartAndOneAtItsEnd() throws Exception {
    serve();
    rows("[" + row(1, "a", 1) + "]");
    var h = started(new SoarDatatableIn(), "all", "from-now");
    h.clock =
        java.time.Clock.fixed(Instant.parse("2026-12-03T01:02:00Z"), java.time.ZoneOffset.UTC);
    tick(h);
    soar.down();
    for (int i = 0; i < 10; i++) {
      tick(h);
      h.advance(java.time.Duration.ofMinutes(15)); // past any back-off, so each tick polls
    }
    assertThat(h.failures).isEmpty();
    assertThat(count(h, "warn: Could not reach SOAR")).isEqualTo(10);
    assertThat(h.logLines.stream().filter(l -> l.startsWith("error: ")))
        .singleElement()
        .asString()
        .startsWith("error: Test node has not reached SOAR since 01:02 UTC (")
        .endsWith("; still trying");
    // The node's alarm is raised at every try, always with the same text, and stays up.
    assertThat(h.alarms).hasSize(10);
    assertThat(h.alarms.stream().distinct())
        .singleElement()
        .asString()
        .startsWith("Test node has not reached SOAR since 01:02 UTC (");
    assertThat(h.alarm).isNotNull();
    soar.up();
    rows("[" + row(1, "a", 1) + "," + row(2, "b", 1) + "]");
    tick(h);
    assertThat(events(h)).containsExactly("entered:2");
    assertThat(h.logLines.stream().filter(l -> l.startsWith("info: Test node reached")))
        .containsExactly("info: Test node reached SOAR again after 150 minutes");
    assertThat(h.alarm).isNull();
    assertThat(h.alarmsCleared.get()).isPositive();
    tick(h);
    assertThat(count(h, "info: Test node reached")).isEqualTo(1);
  }

  @Test
  void duringAnOutageTheWaitGrowsToFifteenMinutesAndNoMore() throws Exception {
    serve();
    rows("[]");
    var h = started(new SoarDatatableIn(), "all", "from-now");
    h.clock =
        java.time.Clock.fixed(Instant.parse("2026-12-03T01:00:00Z"), java.time.ZoneOffset.UTC);
    tick(h);
    failure = Reply.error(503, "down");
    for (int i = 0; i < 12; i++) { // 2 s, 4 s ... 4096 s: the waits reach the cap
      tick(h);
      h.advance(java.time.Duration.ofMinutes(15));
    }
    assertThat(count(h, "warn: Could not read the table")).isEqualTo(12);
    assertThat(h.logLines.getLast()).contains("next in about 900 s", "503");
    tick(h); // a try now; the next one 15 minutes less half the 30 s interval later
    h.advance(java.time.Duration.ofMinutes(14));
    tick(h);
    assertThat(count(h, "warn: Could not read the table")).isEqualTo(13);
    h.advance(java.time.Duration.ofSeconds(45));
    tick(h);
    assertThat(count(h, "warn: Could not read the table")).isEqualTo(14);
    assertThat(h.failures).isEmpty();
  }

  /** A node whose key is refused, ticked at every interval for {@code seconds}; tries' offsets. */
  private java.util.List<Long> triedAt(TestHost<?> h, int interval, int seconds) {
    var at = new java.util.ArrayList<Long>();
    for (int t = 0; t <= seconds; t += interval) {
      int before = soar.requests("GET", ROWS).size();
      tick(h);
      if (soar.requests("GET", ROWS).size() > before) {
        at.add((long) t);
      }
      h.advance(java.time.Duration.ofSeconds(interval));
    }
    return at;
  }

  private TestHost<SoarDatatableIn.Config> refused(SoarDatatableIn node, int interval)
      throws Exception {
    serve();
    rows("[]");
    var h = host(new SoarDatatableIn.Config("soar", "tasks", "key", "all", interval, "from-now"));
    node.start(h);
    tick(h);
    failure = Reply.error(401, "bad key");
    return h;
  }

  /**
   * The releases that failed the node went on for 16 intervals and 331 s; stopping after five
   * polls in a row was sooner than that.
   */
  @ParameterizedTest(name = "every {0} s")
  @CsvSource({"5, 411", "10, 491", "60, 1291", "149, 2715"})
  void aRefusedKeyIsTriedNoLessLongThanReleasedThenNotWhileItStays(int interval, int span)
      throws Exception {
    var h = refused(new SoarDatatableIn(), interval);
    var at = triedAt(h, interval, span + 40 * interval);
    assertThat(at).hasSizeBetween(5, 6);
    assertThat(at.get(1)).as("the first retry after one interval").isEqualTo(interval);
    assertThat(at.getLast() - at.getFirst()).isBetween((long) span, (long) span + 3 * interval);
    assertThat(h.alarm)
        .isEqualTo(
            "SOAR refused the table key "
                + at.size()
                + " times, so the trigger has stopped polling. Correct the table key in Settings"
                + " \u203a Secrets: the trigger then goes on by itself. If the key is right, reset the node.")
        .hasSizeLessThan(200);
    assertThat(h.failures).isEmpty();
  }

  @Test
  void fromAnIntervalOf150SecondsARefusedKeyIsTriedForEverAndSaidOnce() throws Exception {
    var h = refused(new SoarDatatableIn(), 150);
    assertThat(triedAt(h, 150, 150 * 29)).hasSize(30);
    assertThat(h.alarm)
        .startsWith(
            "The sign-in at soar is still being refused; the trigger tries again every 150"
                + " seconds. Correct the table key in Settings \u203a Secrets.");
    assertThat(h.logLines).filteredOn(l -> l.startsWith("warn: The sign-in at soar")).hasSize(1);
    failure = null;
    tick(h);
    assertThat(h.alarm).isNull();
    assertThat(h.logLines).filteredOn(l -> l.contains("is no longer refused")).hasSize(1);
  }

  @Test
  void aKeyCorrectedBetweenTwoTriesIsTriedAtTheNextTick() throws Exception {
    var h = refused(new SoarDatatableIn(), 60);
    triedAt(h, 60, 120); // two refusals: the next is minutes away
    int before = soar.requests("GET", ROWS).size();
    failure = null;
    h.secrets.put("key", "KEY-456");
    tick(h);
    assertThat(soar.requests("GET", ROWS)).hasSize(before + 1);
    assertThat(h.alarm).isNull();
  }

  @Test
  void aStoppedTriggerGoesOnByItselfOnceTheKeyIsChangedAndAWrongOneGetsItsOwnTries()
      throws Exception {
    var h = refused(new SoarDatatableIn(), 5);
    triedAt(h, 5, 600);
    int stopped = soar.requests("GET", ROWS).size();
    h.secrets.put("key", "KEY-still-wrong");
    var at = triedAt(h, 5, 600);
    assertThat(at).hasSizeBetween(5, 6);
    assertThat(soar.requests("GET", ROWS)).hasSize(stopped + at.size());
    failure = null;
    rows("[" + row(1, "a", 1) + "]");
    h.secrets.put("key", "KEY-right");
    tick(h);
    tick(h);
    assertThat(events(h)).containsExactly("entered:1");
    assertThat(h.alarm).isNull();
  }

  /** A stopped trigger whose key was right all along comes back by a poll by hand. */
  @Test
  void aPollByHandThatWorksEndsTheStop() throws Exception {
    var node = new SoarDatatableIn();
    var h = refused(node, 5);
    triedAt(h, 5, 600);
    failure = null;
    int stopped = soar.requests("GET", ROWS).size();
    tick(h);
    assertThat(soar.requests("GET", ROWS)).as("not by itself").hasSize(stopped);
    node.trigger(h, null);
    assertThat(h.alarm).isNull();
    tick(h);
    assertThat(soar.requests("GET", ROWS)).hasSize(stopped + 2);
  }

  /** A key corrected while a poll is under way must not pass for the one that was refused. */
  @Test
  void aKeyCorrectedWhileARefusedPollRunsIsTriedAtTheNextTick() throws Exception {
    var h = refused(new SoarDatatableIn(), 60);
    tick(h);
    h.advance(java.time.Duration.ofSeconds(60));
    duringRefusedPoll = () -> h.secrets.put("key", "KEY-456");
    tick(h); // the second refusal: with the same key, the next try would be minutes away
    duringRefusedPoll = () -> {};
    int before = soar.requests("GET", ROWS).size();
    h.advance(java.time.Duration.ofSeconds(60));
    tick(h);
    assertThat(soar.requests("GET", ROWS)).hasSize(before + 1);
  }

  /** The span alone does not stop it: a refusal or two after a long gap are not five. */
  @Test
  void aSpanThatIsOverDoesNotStopItBeforeTheFifthRefusal() throws Exception {
    var h = refused(new SoarDatatableIn(), 5);
    tick(h);
    for (int i = 2; i <= 4; i++) {
      h.advance(java.time.Duration.ofMinutes(15));
      tick(h);
      assertThat(h.alarm).contains("may need signing in again");
    }
    h.advance(java.time.Duration.ofMinutes(15));
    tick(h);
    assertThat(h.alarm).contains("has stopped polling");
  }

  @Test
  void aStoppedTriggerWhoseKeyCannotBeReadMakesNoCallAndStaysStopped() throws Exception {
    var h = refused(new SoarDatatableIn(), 5);
    triedAt(h, 5, 600);
    int stopped = soar.requests("GET", ROWS).size();
    String key = h.secrets.remove("key");
    tick(h);
    h.secrets.put("key", key);
    tick(h);
    assertThat(soar.requests("GET", ROWS)).hasSize(stopped);
    assertThat(h.logLines).noneMatch(l -> l.contains("trying again"));
  }

  /** A 403 is not a refused key: SOAR took the key, so the refusals before it are over. */
  @Test
  void anAnswerThatAnOperatorMustActOnStartsTheCountAgain() throws Exception {
    var h = refused(new SoarDatatableIn(), 5);
    triedAt(h, 5, 300);
    failure = Reply.error(403, "no access");
    h.advance(java.time.Duration.ofMinutes(15));
    tick(h);
    failure = Reply.error(401, "bad key");
    h.advance(java.time.Duration.ofMinutes(15));
    tick(h);
    assertThat(h.alarm).contains("may need signing in again");
  }

  @Test
  void aStoppedTriggerGoesOnOnceTheSoarAddressIsChanged() throws Exception {
    var h = refused(new SoarDatatableIn(), 5);
    triedAt(h, 5, 600);
    try (var other = new FakeSoar()) {
      other.on("GET", ROWS, Reply.error(401, "bad key"));
      h.services.put("soar", new SoarService(other.base()));
      tick(h);
      assertThat(other.requests("GET", ROWS)).hasSize(1);
    }
  }

  /** An extra try must not be followed by another one interval later until the span is over. */
  @Test
  void afterFiveRefusalsBeforeTheSpanIsOverTheWaitIsTheRestOfIt() {
    var five = java.time.Duration.ofSeconds(5);
    assertThat(ReleasedSpan.waitAfter(5, java.time.Duration.ofSeconds(100), five))
        .isEqualTo(java.time.Duration.ofSeconds(311));
  }

  /** An outage says nothing about the key: the refusals before it stay counted. */
  @Test
  void anOutageBetweenRefusalsDoesNotStartTheCountAgain() throws Exception {
    var h = refused(new SoarDatatableIn(), 5);
    triedAt(h, 5, 300);
    failure = Reply.error(503, "down");
    triedAt(h, 5, 300);
    failure = Reply.error(401, "bad key");
    h.advance(java.time.Duration.ofMinutes(15));
    // The span is over and four are counted: one more stops it, a new count would not.
    tick(h);
    assertThat(h.alarm).contains("has stopped polling");
  }

  @Test
  void a403NamesBothCausesAndIsTriedForEver() throws Exception {
    serve();
    rows("[]");
    var h = started(new SoarDatatableIn(), "all", "from-now");
    tick(h);
    failure = Reply.error(403, "no access to this table");
    for (int i = 0; i < 12; i++) {
      tick(h);
      h.advance(java.time.Duration.ofMinutes(5));
    }
    assertThat(h.alarm)
        .isEqualTo(
            "SOAR refused access (SOAR answered 403: no access to this table): the key of the"
                + " service 'soar' may be wrong, or it has no rights to this table; still trying");
    assertThat(count(h, "warn: Could not read the table")).isEqualTo(12);
    assertThat(h.failures).isEmpty();
    failure = null;
    tick(h);
    assertThat(h.alarm).isNull();
  }

  /** From one trouble to another the alarm stands, in the words of the one that is there now. */
  @Test
  void whenOneTroubleFollowsAnotherTheAlarmStandsAndNamesTheOneThereNow() throws Exception {
    serve();
    rows("[]");
    var h = started(new SoarDatatableIn(), "all", "from-now");
    tick(h);
    failure = Reply.error(500, "Internal error, request 1");
    for (int i = 0; i < 8; i++) {
      tick(h);
      h.advance(java.time.Duration.ofMinutes(15));
    }
    assertThat(h.failures).isEmpty();
    assertThat(h.alarm).contains("has not reached SOAR");
    int cleared = h.alarmsCleared.get();
    failure = Reply.error(404, "No such table");
    tick(h);
    assertThat(h.alarm).isEqualTo("SOAR answered 404: No such table; still trying");
    assertThat(h.alarmsCleared.get()).as("never cleared in between").isEqualTo(cleared);
    assertThat(h.failures).isEmpty();
  }

  @Test
  void triggeredByHandDuringAnOutageItTriesAtOnceAndReportsTheRealError() throws Exception {
    serve();
    rows("[]");
    var node = new SoarDatatableIn();
    var h = started(node, "all", "from-now");
    tick(h);
    soar.down();
    for (int i = 0; i < 8; i++) {
      tick(h); // the waits grow beyond the interval: later ticks are skipped
    }
    assertThatThrownBy(() -> node.trigger(h, null))
        .isInstanceOf(com.modcron.node.NodeError.class)
        .hasMessageStartingWith("The call to SOAR failed");
    soar.up();
    node.trigger(h, null);
    assertThat(count(h, "info: Test node reached SOAR again")).isEqualTo(1);
    assertThat(h.failures).isEmpty();
  }

  /** A listener gone stale during a reset refuses the alarm: a failed poll ends quietly. */
  @Test
  void aStaleHostThatRefusesTheAlarmEndsAFailedPollQuietly() throws Exception {
    soar.on("GET", ROWS, Reply.error(503, "down"));
    var h =
        new TestHost<>(new SoarDatatableIn.Config("soar", "tasks", "key", "all", 30, "from-now")) {
          @Override
          public void alarm(String text) {
            throw new com.modcron.node.TriggerDisabled("stale");
          }
        };
    h.secrets.put("key", "KEY-123");
    h.services.put("soar", new SoarService(soar.base()));
    h.recordFailures = true;
    new SoarDatatableIn().start(h);
    var uncaught = new java.util.concurrent.atomic.AtomicReference<Throwable>();
    Thread t =
        Thread.ofVirtual()
            .uncaughtExceptionHandler((th, e) -> uncaught.set(e))
            .start(() -> tick(h));
    t.join();
    assertThat(uncaught.get()).isNull();
  }
}
