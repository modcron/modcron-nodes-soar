package com.modcron.nodes.soar;

import static com.modcron.nodes.soar.SoarGroupInTest.await;
import static com.modcron.nodes.soar.SoarGroupInTest.quiet;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Context;
import com.modcron.node.Message;
import com.modcron.node.TriggerNode;
import com.modcron.nodes.soar.FakeEvents.Instead;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * The event nodes while something is wrong with SOAR or in front of it: they keep their place and
 * their alarm, and come back by themselves with nothing lost, whatever the cause. Only a refused
 * key ends the trying.
 */
class KeepsTryingTest {
  FakeEvents soar;
  final List<Runnable> stops = new ArrayList<>();

  @BeforeEach
  void up() throws Exception {
    soar = new FakeEvents();
    EventStream.waitSeconds = 1;
    EventStream.testWait = Duration.ofMillis(50);
    EventReader.testWait = Duration.ofMillis(50);
    Integration.Shared.forget();
    Addresses.forget();
  }

  @AfterEach
  void down() {
    stops.forEach(Runnable::run);
    soar.close();
    EventStream.waitSeconds = 30;
    EventStream.testWait = null;
    EventStream.floor = Duration.ofSeconds(1);
    EventStream.unknownWaitFirst = Duration.ofSeconds(55);
    EventReader.testWait = null;
    EventReader.missedShown = Duration.ofMinutes(1);
    TestHost.refuseReservationsOver = Long.MAX_VALUE;
    await(() -> EventStream.running() == 0, "every stream ended");
  }

  <C extends Record> TestHost<C> start(TriggerNode<C> node, C config, Map<String, tools.jackson.databind.JsonNode> kept) {
    TestHost<C> h = new TestHost<>(config);
    h.services.put("soar", soar.service());
    kept.forEach((k, v) -> h.context(Context.Level.NODE).set(k, v));
    try {
      node.start(h);
    } catch (Exception e) {
      throw new AssertionError(e);
    }
    stops.add(() -> node.stop(h));
    return h;
  }

  TestHost<SoarGroupIn.Config> group(String... groups) {
    return start(
        new SoarGroupIn(),
        new SoarGroupIn.Config("soar", List.of(groups), false, false),
        Map.of());
  }

  TestHost<SoarGroupIn.Config> listening(String... groups) {
    var h = group(groups);
    awaitListening(h);
    return h;
  }

  static void awaitListening(TestHost<?> h) {
    await(() -> h.logLines.stream().anyMatch(l -> l.contains("from now")), "a place");
  }

  static List<String> texts(TestHost<?> h) {
    return h.emitted.stream()
        .map(e -> ((Message) e[1]).payload().path("text").asString())
        .toList();
  }

  /** The polls asked after this many, as they are now: more may come while they are looked at. */
  List<Map<String, String>> pollsFrom(int from) {
    List<Map<String, String>> all = List.copyOf(soar.polls);
    return all.subList(from, all.size());
  }

  // ---- an answer that is not SOAR's ----

  /**
   * Taken for a page, such an answer once lost the node its place and cleared its alarm: it went on
   * "from now", and what was posted in between never came.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      value = {
        "empty 200|200|''",
        "204|204|''",
        "302 with no body|302|''",
        "302 with what looks like a page|302|{\"ok\":true,\"cursor\":5,\"events\":[]}",
        "JSON without a cursor|200|{\"ok\":true,\"events\":[]}",
        "JSON without events|200|{\"ok\":true,\"cursor\":5}",
        "a null cursor|200|{\"ok\":true,\"cursor\":null,\"events\":[]}",
        "ok false|200|{\"ok\":false,\"cursor\":5,\"events\":[]}",
        "a list|200|[]",
        "cut JSON|200|{\"ok\":tr",
        "a web page|200|<html>sign in</html>"
      })
  void anAnswerThatIsNoPageOfEventsKeepsThePlaceAndTheAlarm(String shape, int status, String body) {
    var h = listening("g-1");
    soar.post("g-1", "anna", "before");
    await(() -> texts(h).size() == 1, "the message before");
    soar.instead.put("/events", new Instead(503, ""));
    await(() -> h.alarm != null, "the outage's alarm");
    int cleared = h.alarmsCleared.get();
    int from = soar.polls.size();
    soar.instead.put("/events", new Instead(status, body));
    await(() -> h.alarm.contains("answered without its events"), "the alarm in these words");
    soar.post("g-1", "anna", "during 1");
    soar.post("g-1", "anna", "during 2");
    await(() -> soar.polls.size() >= from + 5, "more tries");
    assertThat(h.alarmsCleared.get()).as("the alarm stood throughout").isEqualTo(cleared);
    assertThat(pollsFrom(from))
        .as("asked from its place")
        .allSatisfy(q -> assertThat(q).containsKeys("after", "wait"));
    soar.instead.clear();
    await(() -> texts(h).size() == 3, "what was posted meanwhile");
    await(() -> h.alarm == null, "the alarm's end");
    assertThat(texts(h)).containsExactly("before", "during 1", "during 2");
    assertThat(h.failures).isEmpty();
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      value = {
        "204|''|HTTP 204, empty",
        "200|<html>sign in</html>|a web page, HTTP 200",
        "200|{\"ok\":tr|not JSON, HTTP 200",
        "200|{\"ok\":true}|JSON without a cursor, HTTP 200"
      })
  void theAlarmNamesWhatCameInsteadOfTheEvents(int status, String body, String shape) {
    var h = listening("g-1");
    soar.instead.put("/events", new Instead(status, body));
    await(() -> h.alarm != null, "the alarm");
    assertThat(h.alarm)
        .isEqualTo(
            "SOAR, or something in front of it, answered without its events ("
                + shape
                + "); still trying");
  }

  @Test
  void aNewNodeWhoseFirstAnswerIsNoPageWaitsWithItsAlarmAndThenStartsFromNow() {
    soar.instead.put("/events", new Instead(204, ""));
    var h = group("g-1");
    await(() -> h.alarm != null && h.alarm.contains("answered without its events"), "the alarm");
    soar.post("g-1", "anna", "before it could start");
    assertThat(h.logLines).noneMatch(l -> l.contains("from now"));
    soar.instead.clear();
    awaitListening(h);
    soar.post("g-1", "anna", "after");
    await(() -> !h.emitted.isEmpty(), "the message");
    assertThat(texts(h)).containsExactly("after");
  }

  // ---- how often it asks ----

  /** Empty answers that come at once were once asked for again thousands of times a second. */
  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      value = {
        "SOAR's own, sooner than asked|{\"ok\":true,\"cursor\":1000,\"events\":[]}",
        "without a cursor|{\"ok\":true}"
      })
  void afterAnAnswerWithoutEventsTheNextPollWaits(String shape, String body) {
    EventStream.floor = Duration.ofMillis(500);
    EventStream.testWait = Duration.ofMillis(500);
    listening("g-1");
    soar.instead.put("/events", new Instead(200, body));
    int from = soar.pollTimes.size() + 1; // the poll under way was asked before
    await(() -> soar.pollTimes.size() >= from + 5, "five polls");
    // From the first to the fifth: four waits. Taken together, as a poll can reach the server late.
    assertThat(soar.pollTimes.get(from + 4) - soar.pollTimes.get(from))
        .isGreaterThan(Duration.ofMillis(1500).toNanos());
  }

  @Test
  void afterAPageWithEventsTheNextPollGoesAtOnce() {
    EventStream.waitSeconds = 30;
    EventStream.floor = Duration.ofSeconds(20);
    var h = listening("g-1");
    for (int i = 1; i <= 5; i++) {
      int n = i;
      soar.post("g-1", "anna", "m" + i);
      await(() -> h.emitted.size() == n, "message " + n);
    }
  }

  // ---- a refused key ----

  /** The releases before the stop never gave up on a refused key; an update must not. */
  @Test
  void aRefusedKeyIsTriedForEverAndSaidOnce() {
    var h = listening("g-1");
    int from = soar.polls.size();
    soar.instead.put("/events", new Instead(401, "{\"ok\":false,\"error\":\"invalid integration key\"}"));
    await(() -> soar.polls.size() >= from + 9, "more than five refusals");
    assertThat(h.alarm)
        .startsWith(
            "The sign-in at soar is still being refused; the trigger tries again every minute."
                + " Correct the integration key in Settings \u203a Services.");
    soar.instead.clear();
    soar.post("g-1", "anna", "meanwhile");
    await(() -> h.emitted.size() == 1 && h.alarm == null, "it goes on by itself");
    assertThat(texts(h)).containsExactly("meanwhile");
    assertThat(h.logLines).filteredOn(l -> l.startsWith("warn: The sign-in at soar")).hasSize(1);
    assertThat(h.logLines).filteredOn(l -> l.contains("is no longer refused")).hasSize(1);
    assertThat(h.failures).isEmpty();
  }

  /** A key corrected in the service once needed a reset: the poll kept the one it started with. */
  @Test
  void aKeyCorrectedInTheServiceIsTakenWithoutAResetAndNothingIsLostOrSentTwice() {
    var one = listening("g-1");
    var two = listening("g-2");
    soar.post("g-1", "anna", "before");
    await(() -> one.emitted.size() == 1, "the message before");
    soar.key = "mck_second-key";
    await(() -> one.alarm != null && two.alarm != null, "both say it");
    soar.post("g-1", "anna", "for one");
    soar.post("g-2", "anna", "for two");
    one.services.put("soar", soar.service("mck_still-wrong"));
    two.services.put("soar", soar.service("mck_still-wrong"));
    // Refused at the start check, which all nodes of one key share for a moment.
    await(() -> soar.keysSent.contains("mck_still-wrong"), "the new key is tried");
    int tried = java.util.Collections.frequency(soar.keysSent, "mck_still-wrong");
    Integration.Shared.forget();
    await(() -> java.util.Collections.frequency(soar.keysSent, "mck_still-wrong") > tried, "again");
    one.services.put("soar", soar.service("mck_second-key"));
    two.services.put("soar", soar.service("mck_second-key"));
    await(() -> one.emitted.size() == 2 && two.emitted.size() == 1, "what came meanwhile");
    await(() -> one.alarm == null && two.alarm == null, "the alarms end");
    quiet();
    assertThat(texts(one)).containsExactly("before", "for one");
    assertThat(texts(two)).containsExactly("for two");
    assertThat(one.statusTexts).last().isEqualTo("Listening");
  }

  /** The same while the node is still starting, where SOAR Bot In also holds its address. */
  @ParameterizedTest(name = "{0}")
  @CsvSource({"group, false", "address, false", "group, true", "address, true"})
  void aNodeThatStartsWithARefusedKeyStartsOnceTheKeyIsCorrected(String node, boolean listeningFirst) {
    soar.adminAddress("ticket-intake", true);
    if (!listeningFirst) {
      soar.key = "mck_second-key";
    }
    TestHost<?> h =
        node.equals("group")
            ? group("g-1")
            : start(
                new SoarIntegrationBotIn(),
                new SoarIntegrationBotIn.Config("soar", "ticket-intake", null),
                Map.of());
    if (listeningFirst) {
      awaitListening(h);
      soar.key = "mck_second-key";
    }
    await(() -> h.alarm != null && h.alarm.contains("is still being refused"), "the alarm");
    Integration.Shared.forget();
    h.services.put("soar", soar.service("mck_second-key"));
    await(() -> soar.keysSent.contains("mck_second-key") && h.alarm == null, "it goes on");
    // does it really listen again, with its address?
    awaitListening(h);
    if (node.equals("group")) {
      soar.post("g-1", "anna", "after the key");
    } else {
      soar.botSend("ticket-intake", "demo-bot", "after the key");
    }
    await(() -> h.emitted.size() == 1, "what comes after the correction reaches the flow");
    assertThat(h.failures).isEmpty();
  }

  /** A place read on one SOAR means nothing on another: what that one holds is not new. */
  @Test
  void aServicePointedAtAnotherSoarStartsFromNowThere() throws Exception {
    var h = listening("g-1");
    soar.post("g-1", "anna", "on the first");
    await(() -> h.emitted.size() == 1, "the message");
    var other = new FakeEvents();
    other.post("g-1", "anna", "old one");
    other.post("g-1", "anna", "old two");
    other.post("g-1", "anna", "old three");
    soar.key = "mck_second-key";
    await(() -> h.alarm != null, "the alarm");
    h.services.put("soar", other.service());
    await(() -> h.alarm == null && !other.pollTimes.isEmpty(), "on the other SOAR");
    quiet();
    other.post("g-1", "anna", "new on the other");
    await(() -> texts(h).contains("new on the other"), "what comes now");
    assertThat(texts(h)).containsExactly("on the first", "new on the other");
    stops.forEach(Runnable::run);
    stops.clear();
    other.close();
  }

  @Test
  void anAddressHeldUnderTheOldKeyIsLetGoWhenTheKeyChanges() {
    soar.adminAddress("ticket-intake", true);
    var h =
        start(
            new SoarIntegrationBotIn(),
            new SoarIntegrationBotIn.Config("soar", "ticket-intake", null),
            Map.of());
    awaitListening(h);
    var old = soar.service();
    soar.key = "mck_second-key";
    await(() -> h.alarm != null, "the alarm");
    Integration.Shared.forget();
    h.services.put("soar", soar.service("mck_second-key"));
    await(() -> soar.keysSent.contains("mck_second-key") && h.alarm == null, "it goes on");
    assertThat(Addresses.used(old)).isEmpty();
  }

  // ---- the service's one poll ----

  /**
   * The poll uses the host of one of its nodes. That one being reset, or anything else going wrong
   * there, once ended the poll of every node of the service: they said Listening and got nothing.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource({"the node is being stopped, true", "anything else, false"})
  void whateverOneNodesHostRefusesTheOtherNodesOfTheServiceGoOn(String what, boolean stopping) {
    var refuses = new java.util.concurrent.atomic.AtomicBoolean();
    var calls = new java.util.concurrent.atomic.AtomicInteger();
    var h1 =
        new TestHost<>(new SoarGroupIn.Config("soar", List.of("g-1"), false, false)) {
          @Override
          public java.net.http.HttpClient.Builder httpClient() {
            if (refuses.get()) {
              calls.incrementAndGet();
              throw stopping
                  ? new com.modcron.node.TriggerDisabled("this listener was stopped")
                  : new UnsupportedOperationException("not foreseen");
            }
            return super.httpClient();
          }
        };
    h1.services.put("soar", soar.service());
    var first = new SoarGroupIn();
    first.start(h1);
    stops.add(() -> first.stop(h1));
    awaitListening(h1);
    var other = listening("g-2");
    refuses.set(true);
    soar.post("g-2", "anna", "ends the held poll");
    await(() -> calls.get() > 0, "a poll with the refusing host");
    if (!stopping) {
      await(() -> other.alarm != null && other.alarm.contains("not foreseen"), "the alarm says so");
      refuses.set(false);
    } else {
      first.stop(h1);
    }
    soar.post("g-2", "anna", "after");
    await(() -> texts(other).contains("after"), "the other node goes on");
    await(() -> other.alarm == null, "no alarm is left");
  }

  // ---- what SOAR does not know ----

  @Test
  void aGroupThatIsBackIsFollowedAgainByItselfFromWhereItStopped() {
    soar.group("g-9", "away");
    var h = listening("g-9");
    var other = listening("g-1");
    EventStream.unknownWaitFirst = Duration.ofMillis(700);
    soar.withoutGroup("g-9");
    await(() -> h.alarm != null && h.alarm.startsWith("SOAR has no group"), "its alarm");
    assertThat(h.statusTexts).as("it listens to nothing now").last().isEqualTo("(cleared)");
    assertThat(h.alarm).as("shown whole").hasSizeLessThan(200).endsWith("deploy the flow.");
    long moved = soar.post("g-1", "anna", "the other node goes on");
    await(() -> other.emitted.size() == 1, "the other node's message");
    soar.group("g-9", "away");
    soar.post("g-9", "anna", "since it is back");
    await(() -> h.emitted.size() == 1, "its message");
    await(() -> h.alarm == null, "the alarm's end");
    assertThat(h.statusTexts).last().isEqualTo("Listening");
    assertThat(other.emitted).as("nothing twice").hasSize(1);
    assertThat(other.alarm).isNull();
    assertThat(moved).isPositive();
  }

  /** A node with nothing to ask for: its place must neither hold the others back nor move on. */
  @Test
  void whileAGroupIsUnknownItsNodesPlaceStaysAndDoesNotPullTheSharedPollBack() {
    soar.group("g-9", "away");
    var h = listening("g-9");
    var other = listening("g-1");
    soar.withoutGroup("g-9");
    await(() -> h.alarm != null, "its alarm");
    var place = h.context(Context.Level.NODE).get(SoarGroupIn.PLACE_KEY);
    long id = soar.post("g-1", "anna", "one");
    await(() -> other.emitted.size() == 1, "the message");
    int from = soar.polls.size() + 1;
    await(() -> soar.polls.size() >= from + 2, "two polls more");
    assertThat(pollsFrom(from))
        .allSatisfy(q -> assertThat(Long.parseLong(q.get("after"))).isGreaterThanOrEqualTo(id));
    assertThat(h.context(Context.Level.NODE).get(SoarGroupIn.PLACE_KEY)).isEqualTo(place);
    assertThat(h.logLines.stream().filter(l -> l.startsWith("warn: SOAR has no group")))
        .as("said once, not at every poll")
        .hasSize(1);
  }

  /**
   * A node has one place for all its groups, and it moves on with the others while SOAR does not
   * know one of them: what was posted in that one until the node asked for it again never came.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource({"left alone", "reset", "stopped before SOAR has it again"})
  void whatWasPostedInAGroupThatIsBackBeforeItIsAskedForAgainComesOnceAndInOrder(String how) {
    soar.group("g-9", "away");
    EventStream.unknownWaitFirst = how.equals("left alone") ? Duration.ofMillis(1500) : Duration.ofHours(1);
    var c = new SoarGroupIn.Config("soar", List.of("g-9", "g-1"), false, false);
    var node = new SoarGroupIn();
    var h = start(node, c, Map.of());
    awaitListening(h);
    soar.post("g-9", "anna", "a1");
    await(() -> h.emitted.size() == 1, "the message before");
    soar.withoutGroup("g-9");
    await(() -> h.alarm != null, "its alarm");
    soar.post("g-1", "anna", "b1");
    await(() -> h.emitted.size() == 2, "the other group goes on");
    var last = h;
    if (how.startsWith("stopped")) {
      node.stop(h);
    }
    soar.group("g-9", "away");
    soar.post("g-9", "anna", "a2");
    soar.post("g-1", "anna", "b2");
    if (!how.startsWith("stopped")) {
      await(() -> h.emitted.size() == 3, "the other group's next");
    }
    soar.post("g-9", "anna", "a3");
    if (!how.equals("left alone")) {
      node.stop(h);
      last = start(new SoarGroupIn(), c, kept(h));
    }
    var now = last;
    soar.post("g-9", "anna", "a4");
    List<String> all = new ArrayList<>();
    await(
        () -> {
          all.clear();
          all.addAll(texts(h));
          if (now != h) {
            all.addAll(texts(now));
          }
          return all.size() >= 6 && now.alarm == null;
        },
        "all of them, and the alarm's end");
    quiet();
    assertThat(all.stream().filter(t -> t.startsWith("a"))).containsSubsequence("a1", "a2", "a3", "a4");
    assertThat(texts(now).size() + (now == h ? 0 : texts(h).size())).as("nothing twice").isEqualTo(6);
    assertThat(now.logLines).noneMatch(l -> l.contains("may have been missed"));
    await(() -> now.context(Context.Level.NODE).get(EventReader.BEHIND_KEY) == null, "nothing left to read");
  }

  /**
   * A node whose settings change from chosen groups to every group while one of them is left out
   * (SOAR did not know it): what was posted in that one before the change is still read, once.
   */
  @Test
  void whatWasPostedInALeftOutGroupComesOnceAfterTheSettingsChangeToEveryGroup() {
    soar.group("g-9", "away");
    EventStream.unknownWaitFirst = Duration.ofHours(1);
    var node = new SoarGroupIn();
    var h = start(node, new SoarGroupIn.Config("soar", List.of("g-9", "g-1"), false, false), Map.of());
    awaitListening(h);
    soar.post("g-9", "anna", "a1");
    await(() -> h.emitted.size() == 1, "the message before");
    soar.withoutGroup("g-9");
    await(() -> h.alarm != null, "its alarm");
    soar.post("g-1", "anna", "b1");
    await(() -> h.emitted.size() == 2, "the other group goes on");
    soar.group("g-9", "away");
    soar.post("g-9", "anna", "a2");
    soar.post("g-1", "anna", "b2");
    await(() -> h.emitted.size() == 3, "the other group's next");
    node.stop(h);
    assertThat(h.context(Context.Level.NODE).get(EventReader.BEHIND_KEY)).as("g-9 to read").isNotNull();
    var every = start(new SoarGroupIn(), new SoarGroupIn.Config("soar", List.of(), false, false), kept(h));
    soar.post("g-9", "anna", "a3");
    await(() -> texts(every).containsAll(List.of("a2", "a3")), "what was posted in g-9");
    quiet();
    assertThat(texts(every)).filteredOn(t -> t.startsWith("a")).containsExactly("a2", "a3");
    assertThat(texts(h)).containsExactly("a1", "b1", "b2");
    assertThat(every.logLines).noneMatch(l -> l.contains("may have been missed"));
    await(() -> every.context(Context.Level.NODE).get(EventReader.BEHIND_KEY) == null, "nothing left to read");
  }

  /** The shared poll goes back for a node that is further behind: what was read alone is skipped. */
  @Test
  void whatWasReadAfterwardsDoesNotComeAgainWithAPollFromFurtherBack() {
    soar.group("g-9", "away");
    long old = soar.current();
    EventStream.unknownWaitFirst = Duration.ofMillis(1500);
    var h = listening("g-9", "g-1");
    soar.withoutGroup("g-9");
    await(() -> h.alarm != null, "its alarm");
    soar.group("g-9", "away");
    soar.post("g-1", "anna", "b1");
    await(() -> h.emitted.size() == 1, "the other group's");
    soar.post("g-9", "anna", "a1");
    await(() -> h.emitted.size() == 2, "read afterwards");
    var behind =
        start(
            new SoarGroupIn(),
            new SoarGroupIn.Config("soar", List.of("g-9"), false, false),
            savedBy08(old));
    await(() -> behind.emitted.size() == 1, "the other node's");
    quiet();
    assertThat(texts(h)).containsExactly("b1", "a1");
  }

  /** What SOAR no longer keeps cannot be read: the alarm says from when, and the rest comes. */
  @Test
  void whatSoarNoLongerKeepsIsToldAndTheRestIsRead() {
    soar.group("g-9", "away");
    EventStream.unknownWaitFirst = Duration.ofMillis(1500);
    EventReader.missedShown = Duration.ofMillis(1500);
    var h = listening("g-9", "g-1");
    soar.withoutGroup("g-9");
    await(() -> h.alarm != null, "its alarm");
    soar.group("g-9", "away");
    long gone = soar.post("g-9", "anna", "no longer kept");
    soar.post("g-9", "anna", "kept");
    soar.post("g-1", "anna", "b1");
    await(() -> h.emitted.size() == 1, "the other group's");
    soar.forgetUpTo(gone);
    await(() -> h.alarm != null && h.alarm.startsWith("Messages between"), "the alarm in these words");
    assertThat(h.alarm).hasSizeLessThan(200).contains("may have been missed in away (g-9)");
    await(() -> h.emitted.size() == 2, "the rest");
    assertThat(texts(h)).containsExactly("b1", "kept");
    long shown = System.nanoTime();
    soar.post("g-1", "anna", "a good poll at once");
    await(() -> h.alarm == null, "the alarm's end");
    assertThat(System.nanoTime() - shown).as("it can be read").isGreaterThan(Duration.ofMillis(700).toNanos());
  }

  /** Left out a second time, the first gap can no longer be read up to its end: it is told. */
  @Test
  void aGroupLeftOutAgainBeforeItWasReadIsToldAndTheSecondTimeIsRead() {
    soar.group("g-9", "away");
    EventStream.unknownWaitFirst = Duration.ofMillis(300);
    var h = listening("g-9", "g-1");
    soar.withoutGroup("g-9");
    await(() -> h.alarm != null, "its alarm");
    soar.post("g-1", "anna", "b1");
    await(() -> h.emitted.size() == 1, "the other group's");
    soar.atOnceStatus = 503; // it cannot be read alone, and the next try is far off
    EventReader.testWait = Duration.ofHours(1);
    soar.group("g-9", "away");
    await(
        () -> {
          var b = h.context(Context.Level.NODE).get(EventReader.BEHIND_KEY);
          return b != null && b.path("g-9").has("until");
        },
        "SOAR has it again, and it is still to be read");
    assertThat(h.logLines).noneMatch(l -> l.contains("may have been missed"));
    soar.withoutGroup("g-9");
    await(
        () -> h.logLines.stream().anyMatch(l -> l.contains("may have been missed in away (g-9)")),
        "the first gap is told");
    assertThat(h.alarm).startsWith("Messages between");
    soar.atOnceStatus = 0;
    EventReader.testWait = Duration.ofMillis(50);
    soar.group("g-9", "away");
    soar.post("g-9", "anna", "a1");
    await(() -> h.emitted.size() == 2, "what was posted since");
    quiet();
    assertThat(texts(h)).containsExactly("b1", "a1");
  }

  /** The settings changed while the group was left out: SOAR is not asked for it any more. */
  @ParameterizedTest(name = "until known: {0}")
  @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
  void whatWasLeftToReadOfAGroupTheNodeNoLongerFollowsIsNotAskedFor(boolean until) {
    soar.group("g-9", "away");
    long from = soar.current();
    soar.post("g-9", "anna", "a1");
    long place = soar.post("g-1", "anna", "taken before");
    var kept = savedBy08(place);
    kept.put(
        "behind",
        Json.MAPPER.readTree(
            "{\"g-9\":{\"since\":\"2026-12-01T10:00:00Z\",\"place\":"
                + savedBy08(from).get("streamPosition")
                + (until ? ",\"until\":" + place : "")
                + "}}"));
    var h =
        start(
            new SoarGroupIn(), new SoarGroupIn.Config("soar", List.of("g-1"), false, false), kept);
    soar.post("g-1", "anna", "b1");
    await(() -> h.emitted.size() == 1, "it runs");
    await(
        () -> h.context(Context.Level.NODE).get(EventReader.BEHIND_KEY) == null, "it is forgotten");
    quiet();
    assertThat(texts(h)).containsExactly("b1");
    assertThat(pollsFrom(0)).allSatisfy(q -> assertThat(q.get("groups")).isEqualTo("g-1"));
    assertThat(h.alarms).isEmpty();
  }

  @Test
  void whatCannotBeReadAfterwardsInFiveTriesIsTold() {
    soar.group("g-9", "away");
    EventStream.unknownWaitFirst = Duration.ofMillis(300);
    var h = listening("g-9", "g-1");
    soar.withoutGroup("g-9");
    await(() -> h.alarm != null, "its alarm");
    soar.post("g-1", "anna", "b1");
    await(() -> h.emitted.size() == 1, "the other group's");
    soar.atOnceStatus = 503;
    soar.group("g-9", "away");
    await(() -> h.alarm != null && h.alarm.startsWith("Messages between"), "the alarm in these words");
    assertThat(List.copyOf(soar.polls).stream().filter(q -> "0".equals(q.get("wait")))).hasSize(5);
    soar.post("g-9", "anna", "new");
    await(() -> h.emitted.size() == 2, "it is followed again");
    assertThat(h.context(Context.Level.NODE).get(EventReader.BEHIND_KEY)).isNull();
  }

  @Test
  void anEntryIsAskedForEveryMinuteAtFirstAndLaterEveryFiveMinutes() {
    long now = System.nanoTime();
    assertThat(Duration.ofNanos(EventStream.unknownWaitNanos(now))).isLessThan(Duration.ofMinutes(1));
    assertThat(Duration.ofNanos(EventStream.unknownWaitNanos(now - Duration.ofMinutes(9).toNanos())))
        .isLessThan(Duration.ofMinutes(1));
    assertThat(Duration.ofNanos(EventStream.unknownWaitNanos(now - Duration.ofMinutes(11).toNanos())))
        .isBetween(Duration.ofMinutes(4), Duration.ofMinutes(5));
  }

  /** The place SOAR plugin 0.8 saved, in its own words, with nothing about unknown groups. */
  private Map<String, tools.jackson.databind.JsonNode> savedBy08(long after) {
    var m = new java.util.HashMap<String, tools.jackson.databind.JsonNode>();
    m.put(
        "streamPosition",
        Json.MAPPER.readTree(
            "{\"v\":1,\"soar\":\"%s\",\"after\":%d,\"lastId\":%d}"
                .formatted(soar.base() + FakeEvents.API, after, after)));
    m.put("groupIds", Json.MAPPER.readTree("{\"g-1\":\"g-1\",\"g-9\":\"g-9\"}"));
    m.put("groupNames", Json.MAPPER.readTree("{\"g-1\":\"client-x\",\"g-9\":\"away\"}"));
    return m;
  }

  @Test
  void aContextSavedByVersion08GoesOnWhereItStoppedWithoutAWordAboutAGap() {
    soar.group("g-9", "away");
    long place = soar.post("g-1", "anna", "taken before the update");
    soar.post("g-9", "anna", "during the update");
    var h =
        start(
            new SoarGroupIn(),
            new SoarGroupIn.Config("soar", List.of("g-1", "g-9"), false, false),
            savedBy08(place));
    await(() -> !h.emitted.isEmpty(), "the message");
    quiet();
    assertThat(texts(h)).containsExactly("during the update");
    assertThat(h.alarms).isEmpty();
    assertThat(h.logLines).noneMatch(l -> l.contains("may have been missed"));
  }

  /** The key and its shape are saved state: a later version must read what this one wrote. */
  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      value = {
        "left out when it stopped|{'since':'2026-12-01T10:00:00.123Z','place':PLACE}|3",
        "part-way through reading it|{'since':'2026-12-01T10:00:00Z','place':PLACE,'until':UNTIL}|3",
        "of another SOAR|{'since':'2026-12-01T10:00:00Z','place':{'v':1,'soar':'http://x','after':1,'lastId':1}}|1",
        "a time that is none|{'since':'soon','place':PLACE}|1",
        "no object|7|1"
      })
  void whatWasLeftToReadIsReadAfterAStartAndWhatIsNotThisPluginsIsLeftOut(
      String shape, String behind, int come) {
    soar.group("g-9", "away");
    long from = soar.current();
    soar.post("g-9", "anna", "a1");
    soar.post("g-9", "anna", "a2");
    long until = soar.post("g-1", "anna", "taken before the stop");
    var kept = savedBy08(until);
    String place = savedBy08(from).get("streamPosition").toString();
    kept.put(
        "behind",
        Json.MAPPER.readTree(
            "{\"g-9\":"
                + behind.replace('\'', '"').replace("PLACE", place).replace("UNTIL", "" + until)
                + "}"));
    soar.post("g-9", "anna", "a3");
    var h =
        start(
            new SoarGroupIn(),
            new SoarGroupIn.Config("soar", List.of("g-1", "g-9"), false, false),
            kept);
    await(() -> h.emitted.size() >= come, "them");
    quiet();
    assertThat(texts(h)).isEqualTo(come == 3 ? List.of("a1", "a2", "a3") : List.of("a3"));
    assertThat(h.alarms).isEmpty();
  }

  /** A saved context in which g-9 was left out from {@code from} on and is to be read to {@code until}. */
  private Map<String, tools.jackson.databind.JsonNode> behindOnG9(
      long place, long from, long last, long until) {
    var kept = savedBy08(place);
    var o = (tools.jackson.databind.node.ObjectNode) savedBy08(from).get("streamPosition");
    o.put("lastId", last);
    kept.put(
        "behind",
        Json.MAPPER.readTree(
            "{\"g-9\":{\"since\":\"2026-12-01T10:00:00Z\",\"place\":" + o + ",\"until\":" + until + "}}"));
    return kept;
  }

  private TestHost<SoarGroupIn.Config> following(
      Map<String, tools.jackson.databind.JsonNode> kept, String... groups) {
    return start(
        new SoarGroupIn(), new SoarGroupIn.Config("soar", List.of(groups), false, false), kept);
  }

  /** SOAR gives a page from the cursor again; what was taken of it before a stop is not sent twice. */
  @Test
  void whatWasTakenPartWayThroughAPageBeforeAStopDoesNotComeAgain() {
    soar.group("g-9", "away");
    long from = soar.current();
    long taken = soar.post("g-9", "anna", "taken before the stop");
    soar.post("g-9", "anna", "a2");
    long until = soar.post("g-1", "anna", "the other group's");
    var h = following(behindOnG9(until, from, taken, until), "g-1", "g-9");
    await(() -> !h.emitted.isEmpty(), "the rest");
    quiet();
    assertThat(texts(h)).containsExactly("a2");
  }

  /** More than one answer may hold is read in smaller pages, not given up as missed. */
  @Test
  void whatIsTooLargeForOneAnswerIsReadInSmallerPages() {
    // No room for an answer of more than 1 MB: 30 messages of 100 KB come in shorter pages.
    TestHost.refuseReservationsOver = 1 << 20;
    soar.group("g-9", "away");
    long from = soar.current();
    String large = "x".repeat(100_000);
    List<String> all = new ArrayList<>();
    for (int i = 0; i < 30; i++) {
      all.add(i + large);
      soar.post("g-9", "anna", i + large);
    }
    long until = soar.current();
    var h = following(behindOnG9(until, from, from, until), "g-1", "g-9");
    await(() -> h.emitted.size() == 30, "all of them");
    quiet();
    assertThat(texts(h)).isEqualTo(all);
    assertThat(h.alarms).isEmpty();
  }

  /** The same for the shared poll: a page there is no room for is asked for again, shorter. */
  @Test
  void whatIsTooLargeForOneSharedPollIsReadInShorterPages() {
    TestHost.refuseReservationsOver = 1 << 20;
    soar.group("g-9", "away");
    long from = soar.current();
    String large = "x".repeat(100_000);
    List<String> all = new ArrayList<>();
    for (int i = 0; i < 30; i++) {
      all.add(i + large);
      soar.post("g-1", "anna", i + large);
    }
    var h = following(savedBy08(from), "g-1", "g-9");
    await(() -> h.emitted.size() == 30, "all of them");
    quiet();
    assertThat(texts(h)).isEqualTo(all);
    assertThat(h.alarms).isEmpty();
  }

  /** Tries made while SOAR is away would soon be used up, and the messages told as missed. */
  @Test
  void whileSoarIsInTroubleNoTryToReadWhatIsLeftIsMade() throws Exception {
    soar.group("g-9", "away");
    long from = soar.current();
    soar.post("g-9", "anna", "a1");
    long until = soar.current();
    soar.instead.put("/events", new Instead(503, ""));
    var h = following(behindOnG9(until, from, from, until), "g-1", "g-9");
    await(() -> h.alarm != null, "the outage's alarm");
    Thread.sleep(2300); // the node looks for something to read once a second
    assertThat(pollsFrom(0)).noneMatch(q -> "0".equals(q.get("wait")));
    soar.instead.clear();
    await(() -> h.emitted.size() == 1, "it is read then");
    assertThat(h.logLines).noneMatch(l -> l.contains("may have been missed"));
  }

  /** Each such try would start the group's wait anew, so that it was never asked for again. */
  @Test
  void whileSoarDoesNotKnowAGroupItIsNotAskedForWhatIsLeftThere() throws Exception {
    soar.group("g-9", "away");
    long from = soar.current();
    soar.post("g-9", "anna", "a1");
    long until = soar.current();
    soar.withoutGroup("g-9");
    EventStream.unknownWaitFirst = Duration.ofMillis(3000);
    var h = following(behindOnG9(until, from, from, until), "g-9");
    await(() -> h.alarm != null, "its alarm");
    Thread.sleep(2300); // the node looks for something to read once a second
    assertThat(pollsFrom(0)).noneMatch(q -> "0".equals(q.get("wait")));
    soar.group("g-9", "away");
    await(() -> h.emitted.size() == 1, "it is read then");
    await(() -> h.alarm == null, "the alarm's end");
  }

  /** What the engine refuses the node's own thread while it is being replaced, its stop saves. */
  @Test
  void howFarTheReadingIsWhenANodeIsReplacedIsSavedByItsStop() throws Exception {
    soar.group("g-9", "away");
    long from = soar.current();
    long a1 = soar.post("g-9", "anna", "a1");
    soar.post("g-9", "anna", "a2");
    long until = soar.current();
    var c = new SoarGroupIn.Config("soar", List.of("g-1", "g-9"), false, false);
    var node = new SoarGroupIn();
    var h = new TestHost<>(c);
    h.services.put("soar", soar.service());
    behindOnG9(until, from, from, until)
        .forEach((k, v) -> h.context(Context.Level.NODE).set(k, v));
    Thread stop = new Thread(() -> node.stop(h));
    h.afterEmit =
        () -> {
          h.changesOnlyFrom = stop;
          stop.start();
          quiet(); // until the stop is under way
        };
    node.start(h);
    await(() -> stop.getState() == Thread.State.TERMINATED, "the first, and the stop");
    assertThat(texts(h)).containsExactly("a1");
    assertThat(
            h.context(Context.Level.NODE)
                .get(EventReader.BEHIND_KEY)
                .path("g-9")
                .path("place")
                .path("lastId")
                .asLong())
        .isEqualTo(a1);
    var again = following(kept(h), "g-1", "g-9");
    await(() -> !again.emitted.isEmpty(), "the rest");
    quiet();
    assertThat(texts(again)).containsExactly("a2");
  }

  /** The alarm for the node's own place covers it: the group's gap is not told beside it. */
  @Test
  void whatWasLeftToReadFromBeforeSoarsOldestPlaceIsNotToldTwice() {
    soar.group("g-9", "away");
    var h = listening("g-9", "g-1");
    soar.withoutGroup("g-9");
    await(() -> h.alarm != null, "its alarm");
    soar.post("g-1", "anna", "b1");
    await(() -> h.emitted.size() == 1, "the other group's");
    await(() -> h.context(Context.Level.NODE).get(EventReader.BEHIND_KEY) != null, "left out");
    soar.nextConflict = true;
    soar.post("g-1", "anna", "b2");
    await(() -> h.alarm != null && h.alarm.startsWith("Messages were missed"), "the place's alarm");
    EventStream.unknownWaitFirst = Duration.ofMillis(300);
    soar.group("g-9", "away");
    soar.post("g-9", "anna", "a1");
    await(() -> texts(h).contains("a1"), "the group is followed again");
    quiet();
    assertThat(h.logLines).noneMatch(l -> l.contains("may have been missed in"));
  }

  /** A held poll that does not name the group is ended for it, not waited out. */
  @Test
  void aNameThatIsFoundIsAskedForAtOnce() {
    EventStream.unknownWaitFirst = Duration.ofMillis(1500);
    var h = listening("later", "g-1");
    await(() -> h.alarm != null, "its alarm");
    EventStream.waitSeconds = 60;
    int from = soar.polls.size();
    await(() -> soar.polls.size() > from, "a poll that is held for a minute");
    soar.group("g-9", "later");
    await(
        () -> pollsFrom(from).stream().anyMatch(q -> q.getOrDefault("groups", "").contains("g-9")),
        "a poll for it, long before that one ends");
  }

  /** The stream once remembered what SOAR did not know as long as any node of the service ran. */
  @Test
  void aResetAsksAgainAtOnceWhileAnotherNodeOfTheServiceRuns() {
    soar.group("g-9", "away");
    var node = new SoarGroupIn();
    var c = new SoarGroupIn.Config("soar", List.of("g-9"), false, false);
    var h = start(node, c, Map.of());
    awaitListening(h);
    listening("g-1");
    soar.withoutGroup("g-9");
    await(() -> h.alarm != null, "its alarm");
    soar.group("g-9", "away");
    node.stop(h);
    var again = start(new SoarGroupIn(), c, kept(h));
    soar.post("g-9", "anna", "after the reset");
    await(() -> again.emitted.size() == 1, "its message");
    assertThat(again.alarm).isNull();
  }

  private static Map<String, tools.jackson.databind.JsonNode> kept(TestHost<?> h) {
    var m = new java.util.HashMap<String, tools.jackson.databind.JsonNode>();
    for (String k : List.of(
            SoarGroupIn.PLACE_KEY,
            SoarGroupIn.GROUPS_KEY,
            SoarGroupIn.NAMES_KEY,
            EventReader.BEHIND_KEY)) {
      var v = h.context(Context.Level.NODE).get(k);
      if (v != null) {
        m.put(k, v);
      }
    }
    return m;
  }

  // ---- while a node starts ----

  @Test
  void aGroupNameSoarDoesNotHaveYetIsLookedUpAgainAndReadFromItsFirstMessage() {
    EventStream.unknownWaitFirst = Duration.ofMillis(1500);
    var h = listening("later", "g-1");
    await(() -> h.alarm != null && h.alarm.startsWith("SOAR has no group later"), "its alarm");
    soar.group("g-9", "later");
    soar.post("g-9", "anna", "first");
    soar.post("g-1", "anna", "the other group's");
    await(() -> h.emitted.size() == 1, "the other group's");
    soar.post("g-9", "anna", "second");
    await(() -> h.emitted.size() == 3, "both");
    assertThat(texts(h)).containsExactly("the other group's", "first", "second");
    await(() -> h.alarm == null, "the alarm's end");
  }

  /** An empty list of groups once read as "SOAR has no such group", and the node stopped. */
  @Test
  void anAnswerWithoutTheGroupsIsNotTakenForAnUnknownGroup() {
    soar.instead.put("/groups", new Instead(204, ""));
    var h = group("client-x");
    await(() -> h.alarm != null && h.alarm.contains("answered without its groups"), "the alarm");
    assertThat(h.alarms).noneMatch(a -> a.contains("has no group"));
    soar.instead.clear();
    awaitListening(h);
    await(() -> h.alarm == null, "the alarm's end");
  }

  @Test
  void aSoarTooOldForEventsIsAskedAgainSoAnUpdateOfSoarIsEnough() {
    soar.version = "1.4.12";
    soar.capabilityOn = false;
    var h = group();
    await(() -> h.alarm != null && h.alarm.contains("has no events"), "the alarm");
    soar.version = "1.4.13";
    soar.capabilityOn = true;
    Integration.Shared.forget(); // SOAR's answer is kept a minute
    awaitListening(h);
    await(() -> h.alarm == null, "the alarm's end");
  }

  /** Registering the address was once tried only at the start: SOAR away then ended the node. */
  @ParameterizedTest(name = "{0}, start check answered: {3}")
  @CsvSource(
      delimiter = '|',
      value = {
        "500|500|''|false",
        "503|503|''|true",
        "204|204|''|true",
        "empty 200|200|''|false",
        "a web page|200|<html>starting</html>|true"
      })
  void anAddressIsRegisteredOnceSoarIsBack(String shape, int status, String body, boolean checked) {
    soar.instead.put(checked ? "/addresses" : "/", new Instead(status, body));
    var h =
        start(
            new SoarIntegrationBotIn(),
            new SoarIntegrationBotIn.Config("soar", "ticket-intake", null),
            Map.of());
    await(() -> h.alarm != null && h.alarm.contains("Registering the address"), "the alarm");
    quiet();
    assertThat(h.alarm).as("it stands").isNotNull();
    soar.instead.clear();
    Integration.Shared.forget();
    awaitListening(h);
    await(() -> h.alarm == null, "the alarm's end");
    soar.botSend("ticket-intake", "scout", "hello");
    await(() -> h.emitted.size() == 1, "the message");
    assertThat(h.failures).isEmpty();
    // The engine refuses a trigger's wait between the tries of one call, and its thread then ended.
    assertThat(h.sleeps).isEmpty();
  }

  /** Taken for SOAR's list, an answer without one read as "SOAR has no such address": ask an admin. */
  @Test
  void anAnswerWithoutTheAddressesIsNotTakenForAnAddressSoarDoesNotHave() {
    soar.adminAddress("ticket-intake", true);
    soar.manageOn = false;
    soar.readUnderEvents = true;
    soar.instead.put("/addresses", new Instead(200, "{\"ok\":true}"));
    var h =
        start(
            new SoarIntegrationBotIn(),
            new SoarIntegrationBotIn.Config("soar", "ticket-intake", null),
            Map.of());
    await(() -> h.alarm != null && h.alarm.contains("answered without its addresses"), "the alarm");
    assertThat(h.alarms).noneMatch(l -> l.contains("has no address"));
    soar.instead.clear();
    awaitListening(h);
    await(() -> h.alarm == null, "the alarm's end");
  }

  /** The address works without it: its description is no reason to wait, which a trigger cannot. */
  @Test
  void aDescriptionSoarDoesNotTakeNowDoesNotKeepTheNodeFromStarting() {
    soar.adminAddress("ticket-intake", true);
    soar.instead.put("/addresses/", new Instead(503, ""));
    var h =
        start(
            new SoarIntegrationBotIn(),
            new SoarIntegrationBotIn.Config("soar", "ticket-intake", "tickets"),
            Map.of());
    awaitListening(h);
    assertThat(h.logLines).anyMatch(l -> l.contains("its description could not be updated"));
    assertThat(h.sleeps).isEmpty();
  }

  /** Each call with a refused key is a sign-in, and the releases before the stop made them too. */
  @ParameterizedTest(name = "refused: {0}")
  @CsvSource({"/", "/addresses"})
  void aKeyRefusedAsANodeStartsIsTriedOnAndSaid(String calls) {
    soar.instead.put(calls, new Instead(401, "{\"ok\":false}"));
    long kept = Addresses.FAILED_FOR;
    Addresses.FAILED_FOR = 0;
    stops.add(() -> Addresses.FAILED_FOR = kept);
    var h =
        start(
            new SoarIntegrationBotIn(),
            new SoarIntegrationBotIn.Config("soar", "ticket-intake", null),
            Map.of());
    await(() -> h.alarm != null && h.alarm.contains("is still being refused"), "the alarm");
    if (calls.equals("/addresses")) {
      await(() -> soar.insteadGiven.get() >= 8, "more than five tries");
    }
    soar.instead.clear();
    Integration.Shared.forget();
    awaitListening(h);
    await(() -> h.alarm == null, "the alarm's end");
  }

  @Test
  void anAddressAnotherNodeUsesIsTakenOnceThatNodeIsGone() {
    var c = new SoarIntegrationBotIn.Config("soar", "ticket-intake", null);
    var first = new SoarIntegrationBotIn();
    var h1 = start(first, c, Map.of());
    awaitListening(h1);
    var second = new SoarIntegrationBotIn();
    var h2 = new TestHost<>(c);
    h2.services.put("soar", soar.service());
    h2.info = new com.modcron.node.NodeInfo("n2", "Second", "soar-integration-bot-in", "f2", "Flow 2", "ns1", "Namespace");
    second.start(h2);
    stops.add(() -> second.stop(h2));
    await(() -> h2.alarm != null && h2.alarm.contains("already used by"), "its alarm");
    first.stop(h1);
    awaitListening(h2);
    await(() -> h2.alarm == null, "the alarm's end");
  }
}
