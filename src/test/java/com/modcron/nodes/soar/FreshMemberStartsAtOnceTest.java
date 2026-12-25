package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Context;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * A node that starts while the shared poll of its service is held at SOAR (30 s in production,
 * 20 s here) starts listening at once: its place "from now" is saved within a few seconds, and a
 * message posted after that reaches it. The node that was already polling, with a saved place,
 * loses nothing and gets nothing twice. One test per event node, each in a real engine.
 */
class FreshMemberStartsAtOnceTest {
  /** Far more than the time a start may take, far less than the hold. */
  static final Duration AT_ONCE = Duration.ofSeconds(5);

  /**
   * How long a step may take that only waits for a state the test needs before it checks what it is
   * about (a node's start, a poll, an alarm, an ending): far above what a loaded box stretches it
   * to, and below the hold of the shared poll (20 s here) and the 30 s wait of the test that sets
   * one. The claims, that a start takes seconds and not the hold, keep {@link #AT_ONCE}.
   */
  static final Duration SETTLES = Duration.ofSeconds(15);

  /** Two joins nearer to each other than this are in one window ({@code JOIN_WINDOW}). */
  static final long INSIDE_THE_WINDOW_MS = EventStream.JOIN_WINDOW.toMillis() - 50;

  /**
   * A test that puts two joins a moment apart claims something only while the box kept them inside
   * the window: on a loaded box the gap can be longer, and then the window has passed by design.
   * Measured, not hoped for: the test ends as not run, not as red, when the gap was too long.
   */
  static void assumeInsideTheWindow(long firstJoinNanos) {
    long ms = (System.nanoTime() - firstJoinNanos) / 1_000_000;
    Assumptions.assumeTrue(
        ms < INSIDE_THE_WINDOW_MS, "the joins were " + ms + " ms apart, the window is shorter");
  }

  FakeEvents soar;
  NodeHarness h;
  EventStreamUnknownEntriesTest.Fake early;
  EventStream stream;

  @BeforeEach
  void up() throws Exception {
    soar = new FakeEvents();
    soar.datatablesOn = true;
    soar.adminAddress("other-address", true);
    EventStream.waitSeconds = 20;
    EventStream.testWait = Duration.ofMillis(50);
    EventReader.testWait = Duration.ofMillis(50);
    Integration.Shared.forget();
    Addresses.forget();
  }

  @AfterEach
  void down() {
    EventStream.waitSeconds = 30;
    if (h != null) {
      h.close();
    }
    if (early != null && stream != null) {
      stream.leave(early);
    }
    soar.close();
    EventStream.waitSeconds = 30;
    EventStream.testWait = null;
    EventReader.testWait = null;
    SoarGroupInTest.await(() -> EventStream.running() == 0, "the shared poll ended");
  }

  /** A node of another kind that polls from a saved place, and is held at SOAR. */
  void earlyMemberPolling(String type, Set<String> entries) {
    var host =
        new TestHost<SoarIntegrationDatatableIn.Config>(
            new SoarIntegrationDatatableIn.Config("soar", null, null, List.of(), false));
    host.services.put("soar", soar.service());
    early = new EventStreamUnknownEntriesTest.Fake(host, type, entries, true, soar.current());
    stream = EventStream.join(soar.service(), early, true);
    within(
        Duration.ofSeconds(5),
        () -> soar.polls.stream().anyMatch(q -> q.containsKey("after")) && soar.open.get() == 1,
        "the early member's poll held at SOAR");
  }

  static void within(Duration d, BooleanSupplier ok, String what) {
    long end = System.nanoTime() + d.toNanos();
    while (!ok.getAsBoolean()) {
      if (System.nanoTime() > end) {
        throw new AssertionError("Not within " + d.toSeconds() + " s: " + what);
      }
      try {
        Thread.sleep(10);
      } catch (InterruptedException e) {
        throw new AssertionError(e);
      }
    }
  }

  void placeSavedAtOnce() {
    within(
        AT_ONCE,
        () -> h.context(Context.Level.NODE).get(EventReader.PLACE_KEY) != null,
        "the new node's place saved (it waited for the poll that was held)");
  }

  /**
   * True once a poll with a place ({@code after}) was asked for after the call without one (the
   * fresh node's "from now"). Counting the polls with a place from a moment after the ending is not
   * the same: on a loaded box the poll can already be there by then, and no further one comes.
   */
  boolean aPollIsHeldAfterTheFromNowCall() {
    boolean fromNowSeen = false;
    for (var q : soar.polls) {
      if (!q.containsKey("after")) {
        fromNowSeen = true;
      } else if (fromNowSeen) {
        return true;
      }
    }
    return false;
  }

  String next() {
    Message m = h.next("out", AT_ONCE);
    return m.payload().path("text").asString();
  }

  List<Long> ids(EventStreamUnknownEntriesTest.Fake m) {
    List<Long> ids = new ArrayList<>();
    for (EventStream.Page p : m.offered) {
      for (JsonNode e : p.events()) {
        ids.add(EventStream.idOf(e));
      }
    }
    return ids;
  }

  @Test
  void aGroupInStartedDuringAHeldPollGetsAMessagePostedAfterItsPlaceIsSet() {
    earlyMemberPolling(EventStream.RECORD, Set.of("orders"));
    h =
        NodeHarness.of(SoarGroupIn.class)
            .config(Map.of("service", "soar"))
            .service("soar", soar.service())
            .start();
    placeSavedAtOnce();
    soar.post("g-1", "anna", "after");
    assertThat(next()).isEqualTo("after");
    h.expectNothing(Duration.ofMillis(300));
  }

  @Test
  void aDatatableInStartedDuringAHeldPollGetsAChangeMadeAfterItsPlaceIsSet() {
    earlyMemberPolling(EventStream.TYPE, null);
    h =
        NodeHarness.of(SoarIntegrationDatatableIn.class)
            .config(Map.of("service", "soar", "table", "orders"))
            .service("soar", soar.service())
            .start();
    placeSavedAtOnce();
    soar.record("orders", "inserted");
    Message m = h.next("out", AT_ONCE);
    assertThat(m.payload().path("table").asString()).isEqualTo("orders");
    assertThat(m.payload().path("change").asString()).isEqualTo("inserted");
    h.expectNothing(Duration.ofMillis(300));
  }

  @Test
  void aBotInStartedDuringAHeldPollGetsAMessageSentAfterItsPlaceIsSet() {
    earlyMemberPolling(EventStream.TYPE, null);
    h =
        NodeHarness.of(SoarIntegrationBotIn.class)
            .config(Map.of("service", "soar", "address", "ticket-intake"))
            .service("soar", soar.service())
            .start();
    placeSavedAtOnce();
    soar.botSend("ticket-intake", "helper-bot", "after");
    assertThat(next()).isEqualTo("after");
    h.expectNothing(Duration.ofMillis(300));
  }

  @Test
  void theMemberAlreadyPollingFromASavedPlaceKeepsItExactlyWhenAFreshOneJoins() {
    earlyMemberPolling(EventStream.TYPE, null);
    long one = soar.post("g-1", "anna", "one, for the early node");
    within(SETTLES, () -> ids(early).contains(one), "the early node got the first message");
    var placeBefore = early.position;
    assertThat(placeBefore.lastId()).isEqualTo(one);

    h =
        NodeHarness.of(SoarGroupIn.class)
            .config(Map.of("service", "soar"))
            .service("soar", soar.service())
            .start();
    placeSavedAtOnce();
    long two = soar.post("g-1", "anna", "two, for both");
    assertThat(next()).isEqualTo("two, for both");
    within(SETTLES, () -> ids(early).contains(two), "the early node got the second message");
    h.expectNothing(Duration.ofMillis(300));

    assertThat(ids(early)).containsExactly(one, two);
  }

  /** A Group In on a stand-in host, started while the early member's poll is held. */
  TestHost<SoarGroupIn.Config> startGroupIn(boolean withSavedPlace, SoarGroupIn node) {
    var host = new TestHost<>(new SoarGroupIn.Config("soar", List.of(), false, false));
    host.services.put("soar", soar.service());
    if (withSavedPlace) {
      host.context(Context.Level.NODE)
          .set(
              EventReader.PLACE_KEY,
              Json.MAPPER.readTree(
                  "{\"v\":1,\"soar\":\"" + soar.base() + FakeEvents.API + "\",\"after\":"
                      + soar.current() + ",\"lastId\":" + soar.current() + "}"));
    }
    node.start(host);
    return host;
  }

  @Test
  void aNewNodeShowsStartingThenListeningAtOnceAndLogsItsPlace() {
    earlyMemberPolling(EventStream.RECORD, Set.of("orders"));
    var node = new SoarGroupIn();
    var host = startGroupIn(false, node);
    try {
      assertThat(host.statusTexts).startsWith("Starting…");
      within(AT_ONCE, () -> host.statusTexts.contains("Listening"), "the status Listening");
      assertThat(host.statusTexts).containsExactly("Starting…", "Listening");
      assertThat(host.logLines).anyMatch(l -> l.contains("Listening to every group from now"));
    } finally {
      node.stop(host);
    }
  }

  @Test
  void aNodeWithASavedPlaceShowsListeningWithoutWaitingForAPlace() {
    earlyMemberPolling(EventStream.RECORD, Set.of("orders"));
    var node = new SoarGroupIn();
    var host = startGroupIn(true, node);
    try {
      within(AT_ONCE, () -> host.statusTexts.contains("Listening"), "the status Listening");
      assertThat(host.statusTexts).containsExactly("Starting…", "Listening");
      assertThat(host.logLines).noneMatch(l -> l.contains("from now"));
    } finally {
      node.stop(host);
    }
  }

  @Test
  void theHeldPollThatAFreshNodeEndsStillHoldsItsSlotAtSoarSoTwoPollsAreOpen() {
    earlyMemberPolling(EventStream.TYPE, null);
    var node = new SoarGroupIn();
    var host = startGroupIn(false, node);
    try {
      within(SETTLES, () -> host.statusTexts.contains("Listening"), "the status Listening");
      within(
          SETTLES,
          () -> soar.polls.stream().filter(q -> q.containsKey("after")).count() >= 2,
          "the poll after the ending");
      assertThat(soar.mostOpen.get()).isLessThanOrEqualTo(2);
      assertThat(stream.endedPolls()).isEqualTo(1);
    } finally {
      node.stop(host);
    }
  }

  @Test
  void aSecondNodeInTheSameWaitDoesNotEndThePollAndListensWhenItReturns() throws Exception {
    // a hold the test stays far inside, even on a loaded box: the poll that runs out of it is
    // waited for below
    EventStream.waitSeconds = 10;
    earlyMemberPolling(EventStream.TYPE, null);
    var first = new SoarGroupIn();
    var firstHost = startGroupIn(false, first);
    var second = new SoarGroupIn();
    TestHost<SoarGroupIn.Config> secondHost = null;
    try {
      within(SETTLES, () -> firstHost.statusTexts.contains("Listening"), "the first Listening");
      Thread.sleep(500);
      secondHost = startGroupIn(false, second);
      var sh = secondHost;
      Thread.sleep(1000);
      assertThat(sh.statusTexts).containsExactly("Starting…");
      assertThat(stream.endedPolls()).as("the one ending of this wait").isEqualTo(1);
      within(
          SETTLES,
          () -> sh.statusTexts.contains("Listening"),
          "the second node listening when the running poll returns");
      assertThat(stream.endedPolls()).isEqualTo(1);
      assertThat(soar.mostOpen.get()).as("polls open at SOAR").isLessThanOrEqualTo(2);
      assertThat(soar.tooMany.get()).isZero();
    } finally {
      first.stop(firstHost);
      if (secondHost != null) {
        second.stop(secondHost);
      }
    }
  }

  @Test
  void twentyNodesStartedOneAfterAnotherEachListenWithinOneWaitOfItsStartAndNoMoreThanTwoPollsAreOpen()
      throws InterruptedException {
    EventStream.waitSeconds = 3;
    List<SoarGroupIn> nodes = new ArrayList<>();
    List<TestHost<SoarGroupIn.Config>> hosts = new ArrayList<>();
    try {
      for (int i = 0; i < 20; i++) {
        var node = new SoarGroupIn();
        nodes.add(node);
        var host = startGroupIn(false, node);
        hosts.add(host);
        // The first start ends the poll held for the node before it (once in the wait); the
        // others wait for the poll that runs, at most its wait (3 s) and the time a loaded box
        // may add.
        within(
            i < 2 ? SETTLES : Duration.ofSeconds(3).plus(SETTLES),
            () -> host.logLines.stream().anyMatch(l -> l.contains("from now")),
            "node " + hosts.size() + " logs Listening … from now");
        Thread.sleep(300);
      }
      assertThat(soar.mostOpen.get()).as("polls open at SOAR at once").isLessThanOrEqualTo(2);
      assertThat(soar.tooMany.get()).as("polls SOAR refused (429)").isZero();
      assertThat(soar.mostOpen.get()).as("polls open at SOAR at once").isLessThanOrEqualTo(2);
    } finally {
      for (int i = 0; i < nodes.size(); i++) {
        nodes.get(i).stop(hosts.get(i));
      }
    }
  }

  @Test
  void tenNodesStartedAtTheSameTimeEndTheHeldPollOnceNotTenTimes() {
    earlyMemberPolling(EventStream.TYPE, null);
    int heldBefore = (int) soar.polls.stream().filter(q -> q.containsKey("after")).count();
    List<SoarGroupIn> nodes = new ArrayList<>();
    List<TestHost<SoarGroupIn.Config>> hosts = new ArrayList<>();
    try {
      long startedAll = System.nanoTime();
      for (int i = 0; i < 10; i++) {
        var node = new SoarGroupIn();
        nodes.add(node);
        hosts.add(startGroupIn(false, node));
      }
      assumeInsideTheWindow(startedAll);
      within(
          AT_ONCE,
          () -> hosts.stream().allMatch(h -> h.logLines.stream().anyMatch(l -> l.contains("from now"))),
          "all 10 nodes log Listening … from now");
      Thread.sleep(500);
      long held = soar.polls.stream().filter(q -> q.containsKey("after")).count() - heldBefore;
      assertThat(held).as("polls held after the ten started: one new, at most one more").isLessThanOrEqualTo(2);
      assertThat(stream.endedPolls()).as("held polls ended for ten fresh nodes").isEqualTo(1);
      assertThat(soar.mostOpen.get()).isLessThanOrEqualTo(2);
    } catch (InterruptedException e) {
      throw new AssertionError(e);
    } finally {
      for (int i = 0; i < nodes.size(); i++) {
        nodes.get(i).stop(hosts.get(i));
      }
    }
  }

  @Test
  void aNodeThatCannotListenDoesNotShowStartingNextToItsAlarm() {
    soar.version = "1.4.12";
    soar.knowsEvents = false;
    var node = new SoarGroupIn();
    var host = startGroupIn(false, node);
    try {
      within(SETTLES, () -> host.alarm != null, "the alarm");
      within(SETTLES, () -> host.statusTexts.contains("(cleared)"), "Starting… taken away");
      assertThat(host.statusTexts).doesNotContain("Listening");
    } finally {
      node.stop(host);
    }
  }

  @Test
  void aBotInWhoseAddressIsRefusedDoesNotShowStartingNextToItsAlarm() {
    soar.taken.add("ticket-intake");
    var host =
        new TestHost<>(new SoarIntegrationBotIn.Config("soar", "ticket-intake", null));
    host.services.put("soar", soar.service());
    var node = new SoarIntegrationBotIn();
    node.start(host);
    try {
      within(SETTLES, () -> host.alarm != null, "the alarm");
      within(SETTLES, () -> host.statusTexts.contains("(cleared)"), "Starting… taken away");
      assertThat(host.statusTexts).doesNotContain("Listening");
    } finally {
      node.stop(host);
    }
  }

  @Test
  void aNodeWhoseCapabilityIsSwitchedOffInSoarDoesNotShowStartingNextToItsAlarm() {
    soar.saysDisabled = true;
    soar.capabilityOn = false;
    var node = new SoarGroupIn();
    var host = startGroupIn(false, node);
    try {
      within(SETTLES, () -> host.alarm != null, "the alarm");
      within(SETTLES, () -> host.statusTexts.contains("(cleared)"), "Starting… taken away");
      assertThat(host.statusTexts).doesNotContain("Listening");
    } finally {
      node.stop(host);
    }
  }

  @Test
  void aStoppedNodeHasNoStatusLeft() {
    earlyMemberPolling(EventStream.TYPE, null);
    var node = new SoarGroupIn();
    var host = startGroupIn(false, node);
    within(SETTLES, () -> host.statusTexts.contains("Listening"), "the status Listening");
    node.stop(host);
    assertThat(host.statusTexts).containsExactly("Starting…", "Listening", "(cleared)");
  }

  @Test
  void aMemberSteppingBackInBehindThePollAndAFreshNodeInTheSameWaitEndItOnce() throws Exception {
    // a hold the test stays far inside, even on a loaded box: the node starts within it, and
    // the poll that runs out of it is waited for below
    EventStream.waitSeconds = 10;
    earlyMemberPolling(EventStream.TYPE, null);
    var host =
        new TestHost<SoarIntegrationDatatableIn.Config>(
            new SoarIntegrationDatatableIn.Config("soar", null, null, List.of(), false));
    host.services.put("soar", soar.service());
    var behind =
        new EventStreamUnknownEntriesTest.Fake(host, EventStream.TYPE, null, false, soar.current());
    EventStream.join(soar.service(), behind, true);
    var node = new SoarGroupIn();
    TestHost<SoarGroupIn.Config> nodeHost = null;
    try {
      behind.position = new EventStream.Position(Json.MAPPER.getNodeFactory().numberNode(1L), 1L);
      behind.ready = true;
      stream.nudge(behind);
      within(SETTLES, () -> stream.endedPolls() == 1, "the poll ended for the member behind");
      // The node must meet a held poll: until the poll after the ending is at SOAR, a node that
      // joins is given its place at once by a call of its own, and no ending is needed.
      within(
          SETTLES,
          () -> soar.polls.stream().anyMatch(q -> "1".equals(q.get("after"))),
          "the poll after the ending is held at SOAR");
      nodeHost = startGroupIn(false, node);
      var nh = nodeHost;
      Thread.sleep(1000);
      assertThat(stream.endedPolls()).as("one ending in this wait").isEqualTo(1);
      assertThat(nh.statusTexts).containsExactly("Starting…");
      within(SETTLES, () -> nh.statusTexts.contains("Listening"), "Listening");
      assertThat(stream.endedPolls()).isEqualTo(1);
      assertThat(soar.mostOpen.get()).isLessThanOrEqualTo(2);
      assertThat(soar.tooMany.get()).isZero();
    } finally {
      stream.leave(behind);
      if (nodeHost != null) {
        node.stop(nodeHost);
      }
    }
  }

  /** The saved place exactly as 0.8.0 wrote it (shape version 1): read by this version. */
  @Test
  void aFreshNodeThatJoinsWhileNoPollIsHeldIsGivenItsPlaceAtOnceAndSpendsNoEnding()
      throws Exception {
    EventStream.waitSeconds = 30;
    earlyMemberPolling(EventStream.TYPE, null);
    var first = freshMember();
    var second = freshMember();
    try {
      EventStream.join(soar.service(), first, true);
      within(SETTLES, () -> stream.endedPolls() == 1, "the ending for the first fresh node");
      within(SETTLES, () -> !first.position.fresh(), "the first fresh node has its place");
      // No member is ready now, and the poll that was held is answered: nothing is held at SOAR,
      // inside the wait in which the ending was spent.
      early.ready = false;
      first.ready = false;
      soar.post("g-1", "anna", "ends the held poll");
      within(SETTLES, () -> soar.open.get() == 0, "no poll is held at SOAR");
      long fromNow = fromNowCalls();
      EventStream.join(soar.service(), second, true);
      within(AT_ONCE, () -> !second.position.fresh(), "the second node has its place at once");
      assertThat(fromNowCalls()).as("a call of its own").isEqualTo(fromNow + 1);
      assertThat(stream.endedPolls()).as("no ending spent for it").isEqualTo(1);
      assertThat(soar.mostOpen.get()).isLessThanOrEqualTo(2);
      assertThat(soar.tooMany.get()).isZero();
    } finally {
      stream.leave(first);
      stream.leave(second);
    }
  }

  @Test
  void aPlaceSavedByVersion080LosesNoMessageAndRepeatsNone() {
    EventStream.waitSeconds = 3;
    earlyMemberPolling(EventStream.TYPE, null);
    long before = soar.current();
    long one = soar.post("g-1", "anna", "one");
    long two = soar.post("g-1", "anna", "two");
    var host = new TestHost<>(new SoarGroupIn.Config("soar", List.of(), false, false));
    host.services.put("soar", soar.service());
    host.context(Context.Level.NODE)
        .set(
            EventReader.PLACE_KEY,
            Json.MAPPER.readTree(
                "{\"v\":1,\"soar\":\"" + soar.base() + FakeEvents.API + "\",\"after\":"
                    + before + ",\"lastId\":" + before + "}"));
    var node = new SoarGroupIn();
    node.start(host);
    try {
      within(SETTLES, () -> host.emitted.size() == 2, "the two messages posted while it was off");
      long three = soar.post("g-1", "anna", "three");
      within(SETTLES, () -> host.emitted.size() == 3, "the message posted after");
      within(
          SETTLES,
          () -> host.context(Context.Level.NODE).get(EventReader.PLACE_KEY).path("lastId").asLong() == three,
          "the place moved on");
      List<String> texts = new ArrayList<>();
      for (Object[] e : host.emitted) {
        texts.add(((Message) e[1]).payload().path("text").asString());
      }
      assertThat(texts).containsExactly("one", "two", "three");
      assertThat(host.logLines).noneMatch(l -> l.contains("from now"));
      assertThat(one).isLessThan(two);
    } finally {
      node.stop(host);
    }
  }

  /** A member without a place, as a node of a new deploy is. */
  EventStreamUnknownEntriesTest.Fake freshMember() {
    var host =
        new TestHost<SoarIntegrationDatatableIn.Config>(
            new SoarIntegrationDatatableIn.Config("soar", null, null, List.of(), false));
    host.services.put("soar", soar.service());
    var m = new EventStreamUnknownEntriesTest.Fake(host, EventStream.TYPE, null, true, 0);
    m.position = EventStream.Position.FRESH;
    return m;
  }

  @Test
  void twoNodesOfOneDeployStartingAMomentApartAreGivenTheirPlaceTogetherAndSpendNoEnding()
      throws Exception {
    // A first stream, so the classes and the connection to the stand-in are warm: the second
    // node's join then meets the first one's poll, as in a real deploy.
    var warm = freshMember();
    var w = EventStream.join(soar.service(), warm, true);
    within(Duration.ofSeconds(5), () -> !warm.position.fresh(), "the warm-up node has its place");
    w.leave(warm);
    SoarGroupInTest.await(() -> EventStream.running() == 0, "the warm-up stream ended");
    var a = freshMember();
    var b = freshMember();
    var c = freshMember();
    var s = EventStream.join(soar.service(), a, true);
    try {
      long joinedA = System.nanoTime();
      Thread.sleep(100);
      EventStream.join(soar.service(), b, true);
      assumeInsideTheWindow(joinedA);
      within(
          AT_ONCE,
          () -> !a.position.fresh() && !b.position.fresh(),
          "both nodes of the deploy have their place");
      assertThat(s.endedPolls()).as("no ending spent").isZero();
      // A node that comes a few seconds later, in the same wait, still ends the held poll.
      Thread.sleep(2000);
      EventStream.join(soar.service(), c, true);
      within(AT_ONCE, () -> !c.position.fresh(), "the later node has its place");
      assertThat(s.endedPolls()).isEqualTo(1);
    } finally {
      s.leave(a);
      s.leave(b);
      s.leave(c);
    }
  }

  @Test
  void twoFreshNodesAMomentApartWhilePollIsHeldAreGivenTheirPlaceByOneEnding() throws Exception {
    earlyMemberPolling(EventStream.TYPE, null);
    var a = freshMember();
    var b = freshMember();
    try {
      long t0 = System.nanoTime();
      EventStream.join(soar.service(), a, true);
      Thread.sleep(100);
      EventStream.join(soar.service(), b, true);
      assumeInsideTheWindow(t0);
      within(AT_ONCE, () -> stream.endedPolls() == 1, "the one ending");
      assertThat(Duration.ofNanos(System.nanoTime() - t0))
          .as("the poll is ended when the window is over, not at the first join")
          .isGreaterThanOrEqualTo(Duration.ofMillis(240));
      within(
          AT_ONCE,
          () -> !a.position.fresh() && !b.position.fresh(),
          "both nodes have their place");
      assertThat(stream.endedPolls()).isEqualTo(1);
    } finally {
      stream.leave(a);
      stream.leave(b);
    }
  }

  @Test
  void aMemberWithASavedPlaceThatTheHeldPollServesEndsNothing() throws Exception {
    earlyMemberPolling(EventStream.TYPE, null);
    var host =
        new TestHost<SoarIntegrationDatatableIn.Config>(
            new SoarIntegrationDatatableIn.Config("soar", null, null, List.of(), false));
    host.services.put("soar", soar.service());
    var saved =
        new EventStreamUnknownEntriesTest.Fake(host, EventStream.TYPE, null, true, soar.current());
    EventStream.join(soar.service(), saved, true);
    try {
      Thread.sleep(600);
      assertThat(stream.endedPolls()).isZero();
      assertThat(soar.mostOpen.get()).isEqualTo(1);
    } finally {
      stream.leave(saved);
    }
  }

  @Test
  void aFreshNodeThatLeavesWithinTheWindowEndsNothing() throws Exception {
    earlyMemberPolling(EventStream.TYPE, null);
    var a = freshMember();
    long joined = System.nanoTime();
    EventStream.join(soar.service(), a, true);
    Thread.sleep(50);
    stream.leave(a);
    assumeInsideTheWindow(joined);
    Thread.sleep(700);
    assertThat(stream.endedPolls()).isZero();
    assertThat(soar.mostOpen.get()).isEqualTo(1);
  }

  @Test
  void aMemberSteppingBackInAfterAFreshNodesEndingInTheSameWaitEndsNothing() throws Exception {
    // a wait far longer than the test takes, even on a loaded box: a second ending after
    // the wait has passed is right (by design), so the test must stay inside one wait
    EventStream.waitSeconds = 30;
    earlyMemberPolling(EventStream.TYPE, null);
    var fresh = freshMember();
    var host =
        new TestHost<SoarIntegrationDatatableIn.Config>(
            new SoarIntegrationDatatableIn.Config("soar", null, null, List.of(), false));
    host.services.put("soar", soar.service());
    var behind =
        new EventStreamUnknownEntriesTest.Fake(host, EventStream.TYPE, null, false, soar.current());
    EventStream.join(soar.service(), behind, true);
    EventStream.join(soar.service(), fresh, true);
    try {
      within(SETTLES, () -> stream.endedPolls() == 1, "the ending for the fresh node");
      within(
          SETTLES,
          this::aPollIsHeldAfterTheFromNowCall,
          "the poll after the ending is held at SOAR");
      Thread.sleep(100);
      behind.position = new EventStream.Position(Json.MAPPER.getNodeFactory().numberNode(1L), 1L);
      behind.ready = true;
      stream.nudge(behind);
      Thread.sleep(700);
      assertThat(stream.endedPolls()).as("the one ending of this wait was spent").isEqualTo(1);
      assertThat(soar.mostOpen.get()).as("polls held at SOAR").isLessThanOrEqualTo(2);
    } finally {
      stream.leave(behind);
      stream.leave(fresh);
    }
  }

  @Test
  void anEndingIsSpentForTheWholeWaitAndAvailableAgainAfterIt() throws Exception {
    // the test sleeps up to half the wait after the ending, then more than the wait: a box
    // that adds a few seconds to a step does not move it across the wait
    EventStream.waitSeconds = 8;
    earlyMemberPolling(EventStream.TYPE, null);
    var host =
        new TestHost<SoarIntegrationDatatableIn.Config>(
            new SoarIntegrationDatatableIn.Config("soar", null, null, List.of(), false));
    host.services.put("soar", soar.service());
    var behind =
        new EventStreamUnknownEntriesTest.Fake(host, EventStream.TYPE, null, true, soar.current());
    EventStream.join(soar.service(), behind, true);
    var fresh = freshMember();
    var later = freshMember();
    try {
      EventStream.join(soar.service(), fresh, true);
      within(SETTLES, () -> stream.endedPolls() == 1, "the ending for the fresh node");
      long ended = System.nanoTime();
      Thread.sleep(4000 - Duration.ofNanos(System.nanoTime() - ended).toMillis());
      behind.position = new EventStream.Position(Json.MAPPER.getNodeFactory().numberNode(1L), 1L);
      stream.nudge(behind);
      Thread.sleep(300);
      assertThat(stream.endedPolls()).as("4 s after the ending, inside the wait").isEqualTo(1);
      assertThat(soar.mostOpen.get()).isLessThanOrEqualTo(2);
      Thread.sleep(8800 - Duration.ofNanos(System.nanoTime() - ended).toMillis());
      EventStream.join(soar.service(), later, true);
      within(SETTLES, () -> stream.endedPolls() == 2, "an ending again once the wait is over");
    } finally {
      stream.leave(behind);
      stream.leave(fresh);
      stream.leave(later);
    }
  }

  @Test
  void aNodeWhoseCapabilitiesCannotBeReadDoesNotStandAtStartingNextToItsAlarm() {
    soar.capabilitiesFail = true;
    var node = new SoarGroupIn();
    var host = startGroupIn(false, node);
    try {
      within(SETTLES, () -> host.alarm != null, "the alarm");
      within(SETTLES, () -> host.statusTexts.contains("(cleared)"), "Starting… taken away");
      assertThat(host.statusTexts.subList(0, 2)).containsExactly("Starting…", "(cleared)");
    } finally {
      node.stop(host);
    }
  }

  long fromNowCalls() {
    return soar.polls.stream().filter(q -> !q.containsKey("after")).count();
  }

  @Test
  void nodesStartingEvery150MillisecondsDoNotKeepTheFirstOneWaiting() throws Exception {
    EventStream.waitSeconds = 3;
    List<EventStreamUnknownEntriesTest.Fake> all = new ArrayList<>();
    try {
      long first = System.nanoTime();
      long placedAfterMs = -1;
      long lastJoinedAfterMs = 0;
      for (int i = 0; i < 14; i++) {
        var m = freshMember();
        all.add(m);
        stream = EventStream.join(soar.service(), m, true);
        lastJoinedAfterMs = (System.nanoTime() - first) / 1_000_000;
        Thread.sleep(150);
        if (placedAfterMs < 0 && !all.getFirst().position.fresh()) {
          placedAfterMs = (System.nanoTime() - first) / 1_000_000;
        }
      }
      // The window runs from the first join (250 ms), not from the last: the first node has its
      // place long before the nodes have all started (2 s). Measured against the time the last
      // one joined, so a box that slows the joins slows both.
      assertThat(placedAfterMs)
          .as("ms until the first node had its place, the last node joined at " + lastJoinedAfterMs)
          .isBetween(1L, lastJoinedAfterMs - 500);
    } finally {
      for (var m : all) {
        stream.leave(m);
      }
    }
  }

  @Test
  void aSecondWaveOfNodesOnAnIdleStreamGetsItsWindowAgain() throws Exception {
    EventStream.waitSeconds = 1;
    var host =
        new TestHost<SoarIntegrationDatatableIn.Config>(
            new SoarIntegrationDatatableIn.Config("soar", null, null, List.of(), false));
    host.services.put("soar", soar.service());
    // A member that is not ready keeps the stream alive and idle (nothing to poll for).
    var keeper =
        new EventStreamUnknownEntriesTest.Fake(host, EventStream.TYPE, null, false, soar.current());
    stream = EventStream.join(soar.service(), keeper, true);
    var a = freshMember();
    var b = freshMember();
    var c = freshMember();
    var d = freshMember();
    try {
      long joinedA = System.nanoTime();
      EventStream.join(soar.service(), a, true);
      Thread.sleep(100);
      EventStream.join(soar.service(), b, true);
      assumeInsideTheWindow(joinedA);
      within(AT_ONCE, () -> !a.position.fresh() && !b.position.fresh(), "wave 1");
      stream.leave(a);
      stream.leave(b);
      Thread.sleep(4000); // the poll the two held ends (1 s), and the stream is idle again
      assertThat(fromNowCalls()).as("one call for the first wave").isEqualTo(1);
      long t0 = System.nanoTime();
      EventStream.join(soar.service(), c, true);
      Thread.sleep(100);
      EventStream.join(soar.service(), d, true);
      assumeInsideTheWindow(t0);
      within(AT_ONCE, () -> !c.position.fresh() && !d.position.fresh(), "wave 2");
      assertThat(Duration.ofNanos(System.nanoTime() - t0))
          .as("the second wave waited for its own window")
          .isGreaterThanOrEqualTo(Duration.ofMillis(240));
      Thread.sleep(300);
      assertThat(fromNowCalls()).as("one call for each wave").isEqualTo(2);
    } finally {
      stream.leave(a);
      stream.leave(b);
      stream.leave(keeper);
      stream.leave(c);
      stream.leave(d);
    }
  }

  @Test
  void twoNodesAMomentApartAreGivenTheirPlaceByOneFromNowCall() throws Exception {
    var a = freshMember();
    var b = freshMember();
    long joinedA = System.nanoTime();
    stream = EventStream.join(soar.service(), a, true);
    try {
      Thread.sleep(100);
      EventStream.join(soar.service(), b, true);
      assumeInsideTheWindow(joinedA);
      within(AT_ONCE, () -> !a.position.fresh() && !b.position.fresh(), "both");
      Thread.sleep(300);
      assertThat(fromNowCalls()).as("calls without a place to poll from").isEqualTo(1);
    } finally {
      stream.leave(a);
      stream.leave(b);
    }
  }
}
