package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Context;
import com.modcron.node.Message;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * SOAR Group In against a stand-in of SOAR's events API ({@link FakeEvents}, shaped by SOAR's
 * note): order, dedupe, 409 (too old and above current), shutdown, the loop guard, a refused emit,
 * restart, two nodes on one stream and the 16-poll limit, unknown groups, renames, attachments,
 * the start check and the saved place's versions.
 */
class SoarGroupInTest {
  FakeEvents soar;
  final List<Running> running = new ArrayList<>();

  record Running(SoarGroupIn node, TestHost<SoarGroupIn.Config> host) {}

  @BeforeEach
  void up() throws Exception {
    soar = new FakeEvents();
    EventStream.waitSeconds = 1;
    EventStream.testWait = Duration.ofMillis(50);
    EventReader.testWait = Duration.ofMillis(50);
    Integration.Shared.forget();
  }

  @AfterEach
  void down() {
    for (Running r : running) {
      r.node().stop(r.host());
    }
    soar.close();
    EventStream.waitSeconds = 30;
    EventStream.testWait = null;
    EventReader.testWait = null;
    await(() -> EventStream.running() == 0, "every stream ended");
    for (Running r : running) {
      assertThat(String.join("\n", r.host().logLines)).doesNotContain(FakeEvents.KEY);
      assertThat(String.join("\n", r.host().alarms)).doesNotContain(FakeEvents.KEY);
    }
  }

  static SoarGroupIn.Config config(List<String> groups) {
    return new SoarGroupIn.Config("soar", groups, false, false);
  }

  TestHost<SoarGroupIn.Config> host(SoarGroupIn.Config c) {
    TestHost<SoarGroupIn.Config> h = new TestHost<>(c);
    h.services.put("soar", soar.service());
    return h;
  }

  Running start(TestHost<SoarGroupIn.Config> h) {
    SoarGroupIn n = new SoarGroupIn();
    n.start(h);
    Running r = new Running(n, h);
    running.add(r);
    return r;
  }

  /** Started, and its place saved (it has joined the stream from now). */
  Running started(SoarGroupIn.Config c) {
    Running r = start(host(c));
    awaitPlace(r);
    return r;
  }

  void awaitPlace(Running r) {
    await(() -> place(r) != null, "a saved place");
  }

  static JsonNode place(Running r) {
    return r.host().context(Context.Level.NODE).get(SoarGroupIn.PLACE_KEY);
  }

  void stop(Running r) {
    r.node().stop(r.host());
    running.remove(r);
  }

  static List<String> texts(Running r) {
    List<String> out = new ArrayList<>();
    for (Object[] e : r.host().emitted) {
      out.add(((Message) e[1]).payload().path("text").asString());
    }
    return out;
  }

  static JsonNode payload(Running r, int i) {
    return ((Message) r.host().emitted.get(i)[1]).payload();
  }

  static void await(BooleanSupplier ok, String what) {
    long end = System.nanoTime() + Duration.ofSeconds(15).toNanos();
    while (!ok.getAsBoolean()) {
      if (System.nanoTime() > end) {
        throw new AssertionError("Timed out waiting for " + what);
      }
      try {
        Thread.sleep(10);
      } catch (InterruptedException e) {
        throw new AssertionError(e);
      }
    }
  }

  static void quiet() {
    try {
      Thread.sleep(400);
    } catch (InterruptedException e) {
      throw new AssertionError(e);
    }
  }

  /**
   * A service that is not there at start, and then has no integration key: the alarm says so each
   * time, and the node looks again now and then, so it starts once the service is filled in,
   * without a reset or a deploy.
   */
  @Test
  void aNodeWhoseServiceIsMissingOrIncompleteAtStartStartsOnceItIsFilledInWithoutAReset() {
    TestHost<SoarGroupIn.Config> h = new TestHost<>(config(List.of()));
    Running r = start(h);
    assertThat(h.alarm).isEqualTo("There is no service named soar");
    h.services.put("soar", new SoarIntegrationService(soar.base(), " "));
    await(() -> "The service soar has no integration key".equals(h.alarm), "the alarm on the key");
    assertThat(place(r)).isNull();
    h.services.put("soar", soar.service());
    awaitPlace(r);
    await(() -> h.alarm == null, "the alarm cleared");
    soar.post("g-1", "anna", "once it is there");
    await(() -> h.emitted.size() == 1, "the message");
    assertThat(texts(r)).containsExactly("once it is there");
  }

  /**
   * An Error on the node's own reading thread (here a stack overflow while a message is handed
   * over) ends that thread, but the alarm says so, and after the wait a fresh thread reads on from
   * the saved place, so the message comes.
   */
  @Test
  void anErrorOnTheNodesOwnThreadIsToldAndTheReadingGoesOn() {
    Running r = started(config(List.of()));
    r.host().nextEmitError.set(new StackOverflowError());
    soar.post("g-1", "anna", "through the error");
    await(() -> r.host().alarms.contains(EventReader.ENDED), "the alarm");
    await(() -> texts(r).contains("through the error"), "the message after the wait");
    await(() -> r.host().alarm == null, "the alarm cleared");
    assertThat(texts(r)).containsExactly("through the error");
  }

  /** A stop during the wait after such an Error ends it: no fresh thread reads for the node. */
  @Test
  void aStopDuringTheWaitAfterAnErrorStartsNoFreshReading() throws Exception {
    Running r = started(config(List.of()));
    EventReader.testWait = Duration.ofSeconds(1);
    r.host().nextEmitError.set(new StackOverflowError());
    soar.post("g-1", "anna", "into the error");
    await(() -> r.host().alarms.contains(EventReader.ENDED), "the alarm");
    stop(r);
    Thread.sleep(1500); // past the wait the stop ended
    soar.post("g-1", "anna", "after the stop");
    quiet();
    assertThat(texts(r)).isEmpty();
    await(() -> EventStream.running() == 0, "no stream left");
  }

  /** None chosen: only a changed deploy can choose one, so the node says so and waits for it. */
  @Test
  void aNodeWithNoServiceChosenSaysSo() {
    TestHost<SoarGroupIn.Config> h = new TestHost<>(new SoarGroupIn.Config(" ", List.of(), false, false));
    start(h);
    assertThat(h.alarm).isEqualTo("No SOAR integration service is chosen");
  }

  @Test
  void aNewNodeStartsFromNowAndSendsEachMessageInOrderWithTheFixedShape() {
    soar.post("g-1", "anna", "before the node");
    Running r = started(config(List.of()));
    soar.post("g-1", "anna", "one");
    soar.post("g-2", "helper-bot", "two");
    soar.post("g-1", "anna", "three");
    await(() -> r.host().emitted.size() == 3, "three messages");
    assertThat(texts(r)).containsExactly("one", "two", "three");
    JsonNode p = payload(r, 0);
    assertThat(p.properties().stream().map(java.util.Map.Entry::getKey).toList())
        .containsExactly(
            "group", "groupId", "sender", "senderDisplayName", "senderKind", "text", "attachments", "messageId",
            "seq", "replyTo", "sentAt", "eventId", "viaIntegration");
    assertThat(p.path("group").asString()).isEqualTo("client-x");
    assertThat(p.path("groupId").asString()).isEqualTo("g-1");
    assertThat(p.path("eventId").asLong()).isNotEqualTo(p.path("seq").asLong());
    assertThat(((Message) r.host().emitted.getFirst()[1]).tags()).containsExactly("group");
    JsonNode saved = place(r);
    assertThat(saved.path("v").asInt()).isEqualTo(1);
    assertThat(saved.path("soar").asString()).isEqualTo(soar.base() + FakeEvents.API);
    assertThat(saved.path("lastId").asLong()).isEqualTo(payload(r, 2).path("eventId").asLong());
    assertThat(soar.polls.getFirst()).doesNotContainKey("after");
    assertThat(soar.polls.getLast()).containsEntry("types", "group.message");
  }

  @Test
  void aRepeatedEventIsSentOnceByItsId() {
    Running r = started(config(List.of()));
    soar.post("g-1", "anna", "once");
    await(() -> r.host().emitted.size() == 1, "one message");
    soar.repeatLast = true; // SOAR delivers at least once
    soar.post("g-1", "anna", "next");
    await(() -> r.host().emitted.size() == 2, "the next one");
    quiet();
    assertThat(texts(r)).containsExactly("once", "next");
  }

  @Test
  void aPlaceTooOldForSoarRaisesOneAlarmThatStaysAndGoesOnFromNow() {
    Running r = started(config(List.of()));
    stop(r);
    soar.post("g-1", "anna", "missed");
    soar.forgetUpTo(soar.current());
    long missedTo = soar.current();
    Running again = start(r.host());
    await(() -> again.host().alarm != null && again.host().alarm.startsWith("Messages") && again.host().alarm.contains("missed"), "the gap alarm");
    soar.post("g-1", "anna", "after the gap");
    await(() -> again.host().emitted.size() == 1, "the message after the gap");
    quiet();
    assertThat(texts(again)).containsExactly("after the gap");
    assertThat(again.host().alarm).as("shown whole").hasSizeLessThan(200);
    assertThat(again.host().alarm).contains("Reset the node, or change and deploy its flow, to clear this alarm");
    assertThat(place(again).path("lastId").asLong()).isGreaterThan(missedTo);
  }

  @Test
  void aPlaceAboveSoarsCurrentOneAfterARestoreGoesOnFromSoarsPosition() {
    Running r = started(config(List.of()));
    soar.post("g-1", "anna", "lost in the restore");
    await(() -> r.host().emitted.size() == 1, "one message");
    stop(r);
    soar.restoreTo(soar.current() - 20);
    Running again = start(r.host());
    await(() -> again.host().alarm != null && again.host().alarm.contains("went back"), "the restore alarm");
    soar.post("g-1", "anna", "after the restore"); // a lower id than the one taken before
    await(() -> again.host().emitted.size() == 2, "the message after the restore");
    assertThat(texts(again)).containsExactly("lost in the restore", "after the restore");
  }

  @Test
  void soarShuttingDownEndsThePollEmptyAndNothingIsLost() {
    Running r = started(config(List.of()));
    soar.shutDown();
    quiet();
    soar.startAgain();
    soar.post("g-1", "anna", "after the restart");
    await(() -> r.host().emitted.size() == 1, "the message");
    assertThat(r.host().alarm).isNull();
  }

  @Test
  void thisIntegrationsOwnPostsAndSystemNotesAreLeftOutByDefault() {
    Running r = started(config(List.of()));
    soar.post("g-1", "flow", "external", "our own answer", true, null);
    soar.post("g-1", "system", "system", "anna joined", false, null);
    soar.post("g-1", "anna", "human", "a question", false, null);
    await(() -> r.host().emitted.size() == 1, "the human's message");
    quiet();
    assertThat(texts(r)).containsExactly("a question");

    Running all = started(new SoarGroupIn.Config("soar", List.of(), true, true));
    soar.post("g-1", "flow", "external", "our own again", true, null);
    soar.post("g-1", "system", "system", "bob joined", false, null);
    await(() -> all.host().emitted.size() == 2, "both");
    assertThat(texts(all)).containsExactly("our own again", "bob joined");
    assertThat(payload(all, 0).path("viaIntegration").asBoolean()).isTrue();
  }

  @Test
  void aRefusedMessageHoldsOnlyThatNodeAndComesAgainWithoutLossOrDuplicate() {
    Running busy = started(config(List.of("g-1")));
    Running other = started(config(List.of("g-1")));
    busy.host().noRoom = "the inbox of gate is closed for want of memory";
    // The held node's refusal is slow, so the other node finishes first: the busy node's log line
    // comes after (the test once asserted it at once and went red when the held node was late).
    busy.host().beforeRefusal = () -> quiet();
    soar.post("g-1", "anna", "a");
    soar.post("g-1", "anna", "b");
    await(() -> other.host().emitted.size() == 2, "the other node goes on");
    soar.post("g-1", "anna", "c");
    await(() -> other.host().emitted.size() == 3, "the other node goes on");
    await(
        () -> busy.host().logLines.stream().anyMatch(l -> l.contains("the flow has no room")),
        "the held node's refusal in its log");
    assertThat(busy.host().emitted).isEmpty();
    busy.host().beforeRefusal = null;
    busy.host().noRoom = null;
    await(() -> busy.host().emitted.size() == 3, "the held node catches up");
    quiet();
    assertThat(texts(busy)).containsExactly("a", "b", "c");
    assertThat(texts(other)).containsExactly("a", "b", "c");
  }

  @Test
  void aNodeStartedWhileAnotherIsHeldBackGetsNothingFromBeforeItStarted() {
    // The stream polls from the held node's place; the new node must skip it.
    Running busy = started(config(List.of("g-1")));
    busy.host().noRoom = "the inbox of gate is closed for want of memory";
    soar.post("g-1", "anna", "old1");
    soar.post("g-1", "anna", "old2");
    Running late = started(config(List.of("g-1")));
    soar.post("g-1", "anna", "new");
    busy.host().noRoom = null;
    await(() -> busy.host().emitted.size() == 3, "the held node catches up");
    await(() -> late.host().emitted.size() >= 1, "the new node's message");
    quiet();
    assertThat(texts(busy)).containsExactly("old1", "old2", "new");
    assertThat(texts(late)).containsExactly("new");
  }

  @Test
  void aNodeStartedBeforeAnotherRestartsFarBehindGetsNothingFromBeforeItStarted() {
    Running behind = started(config(List.of()));
    stop(behind);
    soar.post("g-1", "anna", "old1");
    soar.post("g-2", "anna", "old2");
    Running fresh = started(config(List.of()));
    Running again = start(behind.host()); // polls from its old place, behind the fresh node's
    await(() -> again.host().emitted.size() == 2, "the restarted node catches up");
    soar.post("g-1", "anna", "new");
    await(() -> again.host().emitted.size() == 3 && fresh.host().emitted.size() >= 1, "new");
    quiet();
    assertThat(texts(again)).containsExactly("old1", "old2", "new");
    assertThat(texts(fresh)).containsExactly("new");
  }

  @Test
  void aPlaceSoarRefusedWhileAMessageWasHandedOverIsNotWrittenBackOver() {
    // A 409 between an emit and the save after it must win.
    Running r = started(config(List.of()));
    long[] gapAt = new long[1];
    r.host().afterEmit =
        () -> {
          r.host().afterEmit = null;
          soar.post("g-1", "anna", "later");
          soar.forgetUpTo(soar.current()); // the stream's next poll is now too old: 409
          gapAt[0] = soar.current();
          await(
              () -> r.host().alarm != null && r.host().alarm.contains("missed"),
              "the 409 handled while this hand-over waits");
        };
    soar.post("g-1", "anna", "first");
    await(() -> r.host().emitted.size() == 1 && r.host().afterEmit == null, "the first");
    quiet();
    assertThat(place(r).path("after").asLong()).isEqualTo(gapAt[0]);
    assertThat(place(r).path("lastId").asLong()).isEqualTo(gapAt[0]);
    long next = soar.post("g-1", "anna", "after the gap");
    await(() -> r.host().emitted.size() == 2, "the one after the gap");
    assertThat(texts(r)).containsExactly("first", "after the gap");
    assertThat(place(r).path("lastId").asLong()).isEqualTo(next);
  }

  /** Stopped with a place, then two or more posts, so the restart reads them in one page. */
  Running behindBy(String... texts) {
    Running r = started(config(List.of()));
    stop(r);
    for (String t : texts) {
      soar.post("g-1", "anna", t);
    }
    return r;
  }

  @Test
  void aStopBetweenTwoMessagesOfOnePageSavesThePlaceAtTheFirst() {
    // Each message's own save, not only the page's, must count.
    Running before = behindBy("one", "two");
    long first = soar.current() - 3; // the counter moves by 3
    var stopped = new java.util.concurrent.CompletableFuture<JsonNode>();
    before.host().afterEmit =
        () -> {
          before.host().afterEmit = null;
          Running r = running.getLast();
          Thread.ofVirtual()
              .start(
                  () -> {
                    r.host().changesOnlyFrom = Thread.currentThread();
                    stop(r);
                    r.host().changesOnlyFrom = null;
                    stopped.complete(place(r));
                  });
          quiet();
        };
    Running r = start(before.host());
    JsonNode saved;
    try {
      saved = stopped.get(15, java.util.concurrent.TimeUnit.SECONDS);
    } catch (Exception e) {
      throw new AssertionError(e);
    }
    assertThat(texts(r)).containsExactly("one");
    assertThat(saved.path("lastId").asLong()).isEqualTo(first);
    Running again = start(r.host());
    await(() -> again.host().emitted.size() == 2, "the second, once");
    quiet();
    assertThat(texts(again)).containsExactly("one", "two");
  }

  @Test
  void aPageUnderWayThatMeetsA409SendsAndSavesNothingMoreOfIt() {
    // The rest of the old page must not go on after SOAR refused the place.
    Running before = behindBy("one", "two", "three");
    long[] gapAt = new long[1];
    var hookDone = new java.util.concurrent.CountDownLatch(1);
    before.host().afterEmit =
        () -> {
          before.host().afterEmit = null;
          // SOAR's window moves past where the stream stands (whether its poll is open or not):
          // the stream's poll is refused with 409. Nothing is posted here, so the stream cannot
          // have moved on past the window first (it once did, under load, and the test failed).
          long at = soar.current();
          soar.forgetUpTo(at + 1);
          gapAt[0] = at;
          Running r = running.getLast();
          await(
              () -> r.host().alarm != null && r.host().alarm.contains("missed"),
              "the 409 handled while the page is under way");
          hookDone.countDown();
        };
    Running r = start(before.host());
    // Until the hook has returned, so the hand-over has gone on after the 409 (the test once
    // checked the place while the 409 was still on its way, under load).
    await(() -> hookDone.getCount() == 0, "the first, and the 409 handled meanwhile");
    quiet();
    assertThat(texts(r)).containsExactly("one");
    assertThat(place(r).path("lastId").asLong()).isEqualTo(gapAt[0]);
    assertThat(place(r).path("after").asLong()).isEqualTo(gapAt[0]);
  }

  @Test
  void aQuietGroupStillMovesTheSavedCursorWithSoarsEmptyAnswers() {
    // Else a node whose groups are quiet would keep an old cursor and meet a false
    // 409 once SOAR no longer keeps events that old.
    Running r = started(config(List.of("g-1")));
    long start = place(r).path("after").asLong();
    soar.post("g-2", "anna", "elsewhere 1");
    soar.post("g-2", "anna", "elsewhere 2");
    long now = soar.current();
    await(() -> place(r).path("after").asLong() == now, "the cursor moved with an empty answer");
    assertThat(now).isGreaterThan(start);
    assertThat(r.host().emitted).isEmpty();
  }

  @Test
  void aPageIsOfferedOnlyToTheNodesWhoseGroupsItAskedFor() {
    var f = Json.MAPPER.getNodeFactory();
    var all = new EventStream.Page(f.numberNode(1), f.numberNode(2), EventStream.Ask.groups(null), List.of());
    var some =
        new EventStream.Page(
            f.numberNode(1), f.numberNode(2), EventStream.Ask.groups(java.util.Set.of("g-1", "g-2")), List.of());
    String g = EventStream.TYPE;
    assertThat(all.covers(g, null)).isTrue();
    assertThat(all.covers(g, java.util.Set.of("g-7"))).isTrue();
    assertThat(some.covers(g, java.util.Set.of("g-1"))).isTrue();
    assertThat(some.covers(g, java.util.Set.of("g-1", "g-2"))).isTrue();
    assertThat(some.covers(g, java.util.Set.of("g-1", "g-3"))).isFalse();
    assertThat(some.covers(g, null)).isFalse(); // a node on every group needs a page for every group
    assertThat(all.covers(EventStream.RECORD, null)).isFalse(); // records were not asked for
  }

  static void keptIds(TestHost<SoarGroupIn.Config> h, String json) {
    h.context(Context.Level.NODE).set(SoarGroupIn.GROUPS_KEY, Json.MAPPER.readTree(json));
  }

  @Test
  void aGroupSoarDoesNotKnowIsAskedForOnceMoreWhenAnotherNodeJoinsWithIt() {
    // A node that joins may be a reset after someone mended the group in SOAR, so SOAR is asked
    // again; still unknown, the group is left out again, and the node gets its other groups.
    TestHost<SoarGroupIn.Config> a = host(config(List.of("g-1", "g-9")));
    keptIds(a, "{\"g-1\":\"g-1\",\"g-9\":\"g-9\"}");
    Running first = start(a);
    await(() -> first.host().alarm != null && first.host().alarm.contains("g-9"), "its alarm");
    TestHost<SoarGroupIn.Config> b = host(config(List.of("g-9", "g-2")));
    keptIds(b, "{\"g-9\":\"g-9\",\"g-2\":\"g-2\"}");
    int joined = soar.polls.size();
    Running second = start(b);
    awaitPlace(second);
    await(() -> second.host().alarm != null, "its alarm");
    int from = soar.polls.size();
    assertThat(List.copyOf(soar.polls).subList(joined, from))
        .anySatisfy(q -> assertThat(q.getOrDefault("groups", "")).contains("g-9"));
    soar.post("g-2", "anna", "for the second");
    soar.post("g-1", "anna", "for the first");
    await(() -> second.host().emitted.size() == 1 && first.host().emitted.size() == 1, "both");
    quiet();
    var polls = List.copyOf(soar.polls); // more may come while they are looked at
    for (var q : polls.subList(from, polls.size())) {
      assertThat(q.getOrDefault("groups", "")).doesNotContain("g-9");
    }
    assertThat(second.host().alarm).startsWith("SOAR has no group").contains("g-9");
  }

  @Test
  void aPlaceSoarRefusesIsTheOnlyOneMovedOnTheOtherNodeKeepsItsPlace() {
    Running old = started(config(List.of()));
    stop(old);
    soar.post("g-1", "anna", "gone");
    soar.forgetUpTo(soar.current());
    soar.post("g-1", "anna", "kept"); // after SOAR's oldest: the young node's place is fine
    Running young = started(config(List.of()));
    long youngAt = place(young).path("after").asLong();
    Running again = start(old.host()); // polls from its old place: 409 for it only
    await(() -> again.host().alarm != null && again.host().alarm.contains("missed"), "its gap");
    soar.post("g-1", "anna", "new");
    await(() -> young.host().emitted.size() == 1 && again.host().emitted.size() == 1, "new");
    quiet();
    assertThat(young.host().alarms).isEmpty();
    assertThat(texts(young)).containsExactly("new");
    assertThat(youngAt).isLessThan(place(young).path("after").asLong());
  }

  @Test
  void aNodeWhoseQueueIsFullStepsOutAndCatchesUpWhileTheOtherGoesOn() throws Exception {
    // A node that cannot take more pages steps out, so the shared poll goes on from
    // the others' place (a long-poll) instead of asking SOAR again and again from the full node's.
    Running slow = started(config(List.of()));
    Running fast = started(config(List.of()));
    var release = new java.util.concurrent.CountDownLatch(1);
    slow.host().afterEmit =
        () -> {
          slow.host().afterEmit = null;
          try {
            release.await(); // its first hand-over hangs: its queue fills
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    List<String> sent = new ArrayList<>();
    for (int i = 0; i < 12; i++) {
      soar.post("g-1", "anna", "m" + i);
      sent.add("m" + i);
      int n = i + 1;
      await(() -> fast.host().emitted.size() == n, "the fast node, page by page");
    }
    int before = soar.polls.size();
    Thread.sleep(1000); // nothing new: the shared poll should wait at SOAR, not ask again and again
    int during = soar.polls.size() - before;
    release.countDown();
    await(() -> slow.host().emitted.size() == 12, "the slow node catches up");
    quiet();
    assertThat(during).isLessThanOrEqualTo(3);
    assertThat(texts(slow)).containsExactlyElementsOf(sent);
    assertThat(texts(fast)).containsExactlyElementsOf(sent);
  }

  @Test
  void aRestartGoesOnFromTheSavedPlace() {
    Running r = started(config(List.of()));
    soar.post("g-1", "anna", "before");
    await(() -> r.host().emitted.size() == 1, "one");
    stop(r);
    soar.post("g-1", "anna", "while stopped");
    soar.post("g-2", "anna", "also while stopped");
    Running again = start(r.host());
    await(() -> again.host().emitted.size() == 3, "the ones posted while stopped");
    quiet();
    assertThat(texts(again)).containsExactly("before", "while stopped", "also while stopped");
  }

  @Test
  void aStopRightAfterAHandOverStillSavesItsPlaceSoARestartDoesNotSendItAgain() throws Exception {
    Running r = started(config(List.of()));
    var stopped = new java.util.concurrent.CompletableFuture<JsonNode>();
    r.host().afterEmit =
        () -> {
          r.host().afterEmit = null;
          Thread.ofVirtual()
              .start(
                  () -> {
                    // From here, as in the engine, only the stop itself may change the context.
                    r.host().changesOnlyFrom = Thread.currentThread();
                    stop(r);
                    r.host().changesOnlyFrom = null;
                    stopped.complete(place(r)); // read the moment stop has returned
                  });
          quiet(); // the hand-over's save comes only after the stop began
        };
    long id = soar.post("g-1", "anna", "handed over");
    JsonNode saved = stopped.get(15, java.util.concurrent.TimeUnit.SECONDS);
    assertThat(saved.path("lastId").asLong()).isEqualTo(id);
    Running again = start(r.host());
    soar.post("g-1", "anna", "next");
    await(() -> again.host().emitted.size() == 2, "the next one");
    assertThat(texts(again)).containsExactly("handed over", "next");
  }

  @Test
  void twoNodesOnOneServiceShareOnePollAndEachGetsItsOwnGroups() {
    Running x = started(config(List.of("g-1")));
    Running ops = started(config(List.of("g-2")));
    assertThat(x.host().logLines).contains("info: Listening to 'client-x' from now");
    soar.post("g-1", "anna", "for x");
    soar.post("g-2", "anna", "for ops");
    await(() -> x.host().emitted.size() == 1 && ops.host().emitted.size() == 1, "one each");
    quiet();
    assertThat(texts(x)).containsExactly("for x");
    assertThat(texts(ops)).containsExactly("for ops");
    // The poll held when the second node joined is ended by it; its end at SOAR lasts until its
    // wait is up, so two are open for a moment, never two for two nodes.
    assertThat(soar.mostOpen.get()).isLessThanOrEqualTo(2);
    assertThat(soar.polls.getLast().get("groups")).isEqualTo("g-1,g-2");
    assertThat(soar.polls.stream().filter(q -> q.containsKey("after")))
        .noneMatch(q -> "g-2".equals(q.get("groups")));
  }

  @Test
  void twentyNodesOnOneKeyStayUnderSoarsSixteenOpenPolls() {
    List<Running> all = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      all.add(start(host(config(List.of()))));
    }
    for (Running r : all) {
      awaitPlace(r);
    }
    soar.post("g-1", "anna", "to all");
    await(() -> all.stream().allMatch(r -> r.host().emitted.size() == 1), "each once");
    assertThat(soar.mostOpen.get()).isEqualTo(1);
    assertThat(EventStream.running()).isEqualTo(1);
  }

  @Test
  void aGroupSoarDoesNotKnowIsLeftOutForItsNodeOnly() {
    soar.group("g-9", "doomed");
    Running doomed = started(config(List.of("g-9", "g-1")));
    Running fine = started(config(List.of("g-2")));
    deleteGroup("g-9");
    soar.post("g-2", "anna", "still here");
    soar.post("g-1", "anna", "for the doomed node's other group");
    await(() -> fine.host().emitted.size() == 1, "the other node goes on");
    await(() -> doomed.host().emitted.size() == 1, "its other group goes on");
    await(() -> doomed.host().alarm != null && doomed.host().alarm.contains("SOAR has no group"), "its alarm");
    assertThat(fine.host().alarm).isNull();
  }

  void deleteGroup(String id) {
    try {
      var f = FakeEvents.class.getDeclaredField("groups");
      f.setAccessible(true);
      ((java.util.Map<?, ?>) f.get(soar)).remove(id);
    } catch (ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }

  @Test
  void aGroupChosenByAFormerNameIsFollowedByItsIdAndARenameKeepsIt() {
    soar.rename("g-1", "client-y"); // client-x is now a former name
    Running r = started(config(List.of("client-x")));
    assertThat(r.host().context(Context.Level.NODE).get(SoarGroupIn.GROUPS_KEY).path("client-x").asString())
        .isEqualTo("g-1");
    soar.rename("g-1", "client-z");
    soar.post("g-1", "anna", "after the rename");
    await(() -> r.host().emitted.size() == 1, "the message");
    assertThat(payload(r, 0).path("group").asString()).isEqualTo("client-z");
    assertThat(r.host().context(Context.Level.NODE).get(SoarGroupIn.NAMES_KEY).path("g-1").asString())
        .isEqualTo("client-z");
    assertThat(soar.polls.getLast().get("groups")).isEqualTo("g-1");
  }

  @Test
  void anAttachmentOnAnotherHostIsListedWithoutItsAddressAndRefusedInWords() {
    Running r = started(config(List.of()));
    String own = soar.base() + FakeEvents.API + "/files/f123";
    soar.post("g-1", "anna", "human", "ours", false, own);
    soar.post("g-1", "anna", "human", "foreign", false, "https://elsewhere.example/api/integrations/v1/files/f9");
    await(() -> r.host().emitted.size() == 2, "both");
    JsonNode ours = payload(r, 0).path("attachments").get(0);
    assertThat(ours.path("fileId").asString()).isEqualTo("f123");
    assertThat(ours.path("url").asString()).isEqualTo(own);
    JsonNode foreign = payload(r, 1).path("attachments").get(0);
    assertThat(foreign.has("url")).isFalse();
    assertThat(foreign.has("fileId")).isFalse();
    assertThat(foreign.path("refused").asString())
        .isEqualTo("Not fetched, as its address is on https://elsewhere.example:443, not on this service's SOAR (" + SoarClient.origin(java.net.URI.create(soar.base())) + "), and fetching it would send the integration key there");
  }

  @Test
  void aSoarWithoutEventsIsToldInWords() {
    soar.version = "1.4.12";
    soar.capabilityOn = false; // not listed: a SOAR from before events
    Running r = start(host(config(List.of())));
    await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm).isEqualTo("This SOAR (1.4.12) has no events: it needs 1.4.13 or later");
    quiet();
    assertThat(soar.polls).isEmpty();
  }

  @Test
  void withSoarsListOfSwitchedOffCapabilitiesOffAndTooOldAreToldApart() {
    soar.saysDisabled = true;
    soar.version = "1.4.12";
    soar.knowsEvents = false; // in neither list
    Running old = start(host(config(List.of())));
    await(() -> old.host().alarm != null, "the alarm");
    assertThat(old.host().alarm).isEqualTo("This SOAR (1.4.12) has no events: it needs 1.4.13 or later");
    stop(old);

    soar.knowsEvents = true;
    soar.capabilityOn = false; // in `disabled`, even on a version that looks old
    soar.version = "1.4.12-SNAPSHOT";
    Integration.Shared.forget();
    Running off = start(host(config(List.of())));
    await(() -> off.host().alarm != null && off.host().alarm.contains("switched off"), "the alarm");
    assertThat(off.host().alarm).contains("Group messages (events)");
  }

  @Test
  void theCapabilitySwitchedOffIsNamed() {
    soar.capabilityOn = false;
    Running r = start(host(config(List.of())));
    await(() -> r.host().alarm != null && r.host().alarm.contains("Group messages (events)"), "the alarm");
  }

  @Test
  void aPlaceWrittenByANewerPluginIsRefusedInWordsAndAnotherSoarStartsFromNow() {
    TestHost<SoarGroupIn.Config> h = host(config(List.of()));
    h.context(Context.Level.NODE)
        .set(SoarGroupIn.PLACE_KEY, Json.MAPPER.readTree("{\"v\":2,\"soar\":\"x\",\"after\":5}"));
    Running newer = start(h);
    await(() -> newer.host().alarm != null, "the alarm");
    assertThat(newer.host().alarm)
        .isEqualTo(
            "This flow was last run by a newer SOAR plugin: update the plugin, or reset the node"
                + " to start from now.");
    stop(newer);

    TestHost<SoarGroupIn.Config> other = host(config(List.of()));
    other
        .context(Context.Level.NODE)
        .set(
            SoarGroupIn.PLACE_KEY,
            Json.MAPPER.readTree("{\"v\":1,\"soar\":\"https://old.example/api/integrations/v1\",\"after\":5,\"lastId\":5}"));
    Running moved = start(other);
    await(() -> place(moved).path("soar").asString().startsWith(soar.base()), "a place on this SOAR");
    assertThat(moved.host().logLines).anyMatch(l -> l.contains("starts from now"));
  }

  @Test
  void aVersionOnePlaceIsReadAsSavedNothingMissedNothingDoubled() {
    long before = soar.post("g-1", "anna", "taken before the upgrade");
    soar.post("g-1", "anna", "after the upgrade");
    TestHost<SoarGroupIn.Config> h = host(config(List.of()));
    h.context(Context.Level.NODE)
        .set(
            SoarGroupIn.PLACE_KEY,
            Json.MAPPER.readTree(
                "{\"v\":1,\"soar\":\"" + soar.base() + FakeEvents.API + "\",\"after\":" + (before - 3) + ",\"lastId\":" + before + "}"));
    Running r = start(h);
    await(() -> r.host().emitted.size() == 1, "the one after");
    quiet();
    assertThat(texts(r)).containsExactly("after the upgrade");
  }

  @Test
  void savedPlaceRulesNeverTakeAnIdTwice() {
    EventStream.Position p = new EventStream.Position(Json.MAPPER.getNodeFactory().numberNode(10), 10L);
    JsonNode e11 = Json.MAPPER.readTree("{\"id\":11}");
    JsonNode e9 = Json.MAPPER.readTree("{\"id\":9}");
    var page =
        new EventStream.Page(
            Json.MAPPER.getNodeFactory().numberNode(4), Json.MAPPER.getNodeFactory().numberNode(20), null, List.of(e9, e11));
    assertThat(p.takes(e9)).isFalse();
    assertThat(p.takes(e11)).isTrue();
    EventStream.Position q = p.after(page);
    assertThat(q.lastId()).isEqualTo(11L);
    assertThat(q.after().asLong()).isEqualTo(20);
    var behind =
        new EventStream.Page(
            Json.MAPPER.getNodeFactory().numberNode(4), Json.MAPPER.getNodeFactory().numberNode(8), null, List.of(e9));
    assertThat(p.after(behind)).isSameAs(p);
  }
}
