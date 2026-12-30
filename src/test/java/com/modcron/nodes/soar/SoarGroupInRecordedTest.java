package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Context;
import com.modcron.node.Message;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.JsonNode;

/**
 * SOAR Group In against SOAR's recorded answers ({@link RecordedEvents}): each test seeds the
 * node's saved place where the recording's request starts, so the node asks what SOAR was asked,
 * and checks what the node does with SOAR's real answer.
 */
class SoarGroupInRecordedTest {
  RecordedEvents soar;
  final List<SoarGroupInTest.Running> running = new ArrayList<>();

  @BeforeEach
  void up() throws Exception {
    soar = new RecordedEvents();
    EventStream.waitSeconds = 1;
    EventStream.testWait = Duration.ofMillis(50);
    EventReader.testWait = Duration.ofMillis(50);
    Integration.Shared.forget();
  }

  @AfterEach
  void down() {
    for (SoarGroupInTest.Running r : running) {
      r.node().stop(r.host());
    }
    soar.close();
    EventStream.waitSeconds = 30;
    EventStream.testWait = null;
    EventStream.startLimit = EventStream.MAX_LIMIT;
    EventStream.quiet429 = Duration.ofSeconds(60).plus(EventStream.ANSWER_GRACE);
    EventReader.testWait = null;
    SoarGroupInTest.await(() -> EventStream.running() == 0, "every stream ended");
    for (SoarGroupInTest.Running r : running) {
      assertThat(String.join("\n", r.host().logLines)).doesNotContain(FakeEvents.KEY);
    }
  }

  TestHost<SoarGroupIn.Config> host(List<String> groups, boolean systemNotes, boolean ownPosts) {
    TestHost<SoarGroupIn.Config> h =
        new TestHost<>(new SoarGroupIn.Config("soar", groups, ownPosts, systemNotes));
    h.services.put("soar", soar.service());
    return h;
  }

  /** The saved place a recording's request starts from: its {@code after}, as the last id. */
  void placeAt(TestHost<SoarGroupIn.Config> h, long after) {
    h.context(Context.Level.NODE)
        .set(
            SoarGroupIn.PLACE_KEY,
            Json.MAPPER.readTree(
                "{\"v\":1,\"soar\":\""
                    + soar.base()
                    + FakeEvents.API
                    + "\",\"after\":"
                    + after
                    + ",\"lastId\":"
                    + after
                    + "}"));
  }

  SoarGroupInTest.Running start(TestHost<SoarGroupIn.Config> h) {
    SoarGroupIn n = new SoarGroupIn();
    n.start(h);
    SoarGroupInTest.Running r = new SoarGroupInTest.Running(n, h);
    running.add(r);
    return r;
  }

  void awaitScript() {
    SoarGroupInTest.await(soar::scriptUsedUp, "every recorded answer asked for");
    SoarGroupInTest.quiet();
  }

  /** The node asked from where the recording's request did. */
  void askedAsRecorded(int poll, String recording) {
    assertThat(soar.polls.get(poll).get("after"))
        .isEqualTo(RecordedEvents.recordedQuery(recording).get("after"));
    assertThat(soar.polls.get(poll)).containsEntry("types", "group.message");
  }

  static JsonNode place(SoarGroupInTest.Running r) {
    return SoarGroupInTest.place(r);
  }

  @Test
  void aNewNodeStartsAtSoarsCursorAndSendsTheRecordedMessage() {
    soar.then("events-after-omitted", "events-one-group-message");
    var r = start(host(List.of(), false, false));
    awaitScript();
    assertThat(soar.polls.getFirst()).doesNotContainKey("after");
    askedAsRecorded(1, "events-one-group-message");
    assertThat(r.host().emitted).hasSize(1);
    JsonNode p = SoarGroupInTest.payload(r, 0);
    assertThat(p.path("text").asString()).isEqualTo("Hi team, the client-x invoice is out 📨");
    assertThat(p.path("group").asString()).isEqualTo("client-x");
    assertThat(p.path("groupId").asString()).isEqualTo("g-1");
    assertThat(p.path("sender").asString()).isEqualTo("anna");
    assertThat(p.path("senderKind").asString()).isEqualTo("human");
    assertThat(p.path("eventId").asLong()).isEqualTo(1);
    assertThat(p.path("seq").asLong()).isEqualTo(4);
    assertThat(p.path("messageId").asString()).isEqualTo("m4");
    assertThat(p.path("viaIntegration").asBoolean()).isFalse();
    assertThat(place(r).path("after").asLong()).isEqualTo(1);
    assertThat(place(r).path("lastId").asLong()).isEqualTo(1);
    assertThat(r.host().alarm).isNull(); // SOAR's build gives 1.4.12-SNAPSHOT but lists the capability
    assertThat(r.host().logLines).contains("info: Listening to every group from now");
  }

  /**
   * Guards an upgrade on a SOAR whose events carry no display name: the field is null and no other
   * field of the payload holds anything else than it did.
   */
  @Test
  void anEventWithoutADisplayNameGivesNullAndLeavesEveryOtherFieldAsItWas() {
    soar.then("events-after-omitted", "events-one-group-message");
    var r = start(host(List.of(), false, false));
    awaitScript();
    // compared as JSON text: the values and their order, not the number classes that hold them
    assertThat(Json.MAPPER.writeValueAsString(SoarGroupInTest.payload(r, 0)))
        .isEqualTo(
            Json.MAPPER.writeValueAsString(Json.MAPPER.readTree(
                """
                {"group": "client-x", "groupId": "g-1", "sender": "anna",
                 "senderDisplayName": null, "senderKind": "human",
                 "text": "Hi team, the client-x invoice is out 📨", "attachments": [],
                 "messageId": "m4", "seq": 4, "replyTo": null,
                 "sentAt": "2026-12-20T22:19:56.442Z", "eventId": 1, "viaIntegration": false}
                """)));
  }

  static final String NAMED = "display-names/events-group-message-human-sender";

  /** The node on the SOAR that lists {@code display-names}, at the place the recording starts. */
  private SoarGroupInTest.Running startNamed(String answer) {
    soar.capabilities = "display-names/capabilities";
    soar.then(answer);
    var h = host(List.of(), false, false);
    placeAt(h, 0);
    var r = start(h);
    awaitScript();
    return r;
  }

  @Test
  void aPersonsDisplayNameIsPassedOnBesideTheSender() {
    var r = startNamed(NAMED);
    askedAsRecorded(0, NAMED);
    JsonNode p = SoarGroupInTest.payload(r, 0);
    assertThat(p.path("senderDisplayName").asString()).isEqualTo("Anna Berg");
    assertThat(p.path("sender").asString()).isEqualTo("anna");
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          a bot's name is passed on            | bot      | "helper-bot" | "helper-bot"
          null for a sender from outside SOAR  | external | null         | null
          null for SOAR's own message          | system   | null         | null
          an empty string gives null           | human    | ""           | null
          something that is not a text does    | human    | 7            | null
          """)
  void theDisplayNameOfOtherEvents(String row, String kind, String inEvent, String inPayload) {
    String answer =
        RecordedEvents.changed(
            NAMED,
            e -> {
              e.put("senderKind", kind);
              e.set("senderDisplayName", Json.MAPPER.readTree(inEvent));
            });
    soar.capabilities = "display-names/capabilities";
    soar.then(answer);
    var h = host(List.of(), true, false); // SOAR's own messages too
    placeAt(h, 0);
    var r = start(h);
    awaitScript();
    JsonNode p = SoarGroupInTest.payload(r, 0);
    assertThat(p.get("senderDisplayName")).isEqualTo(Json.MAPPER.readTree(inPayload));
    assertThat(p.path("sender").asString()).isEqualTo("anna");
    assertThat(p.path("senderKind").asString()).isEqualTo(kind);
  }

  @Test
  void postsThroughTheIntegrationAreLeftOutByDefault() {
    soar.then("events-several");
    var h = host(List.of(), false, false);
    placeAt(h, 1);
    var r = start(h);
    awaitScript();
    askedAsRecorded(0, "events-several");
    assertThat(SoarGroupInTest.texts(r)).containsExactly("First: please check the totals");
    assertThat(place(r).path("lastId").asLong()).isEqualTo(4); // the skipped ones move it too
    assertThat(place(r).path("after").asLong()).isEqualTo(4);
  }

  @Test
  void withTheIntegrationsPostsAllThreeComeInOrder() {
    soar.then("events-several");
    var h = host(List.of(), false, true);
    placeAt(h, 1);
    var r = start(h);
    awaitScript();
    assertThat(SoarGroupInTest.texts(r))
        .containsExactly(
            "First: please check the totals",
            "On it, checking the totals now.",
            "Customer here: thanks!");
    assertThat(SoarGroupInTest.payload(r, 1).path("senderKind").asString()).isEqualTo("bot");
    assertThat(SoarGroupInTest.payload(r, 2).path("senderKind").asString()).isEqualTo("external");
  }

  @Test
  void aFullPageIsFollowedByTheNextFromItsCursor() {
    EventStream.startLimit = 2;
    soar.then("events-several-limit-2", "events-several-limit-2-next-page");
    var h = host(List.of(), false, true);
    placeAt(h, 1);
    var r = start(h);
    awaitScript();
    askedAsRecorded(0, "events-several-limit-2");
    askedAsRecorded(1, "events-several-limit-2-next-page");
    assertThat(soar.polls.get(0)).containsEntry("limit", "2");
    assertThat(SoarGroupInTest.texts(r))
        .containsExactly(
            "First: please check the totals",
            "On it, checking the totals now.",
            "Customer here: thanks!");
    assertThat(place(r).path("lastId").asLong()).isEqualTo(4);
  }

  @Test
  void anAttachmentComesByReferenceWithItsFileId() {
    soar.ownAddress = true; // the recording's address, made this stand-in's
    soar.then("events-attachment");
    var h = host(List.of(), false, true);
    placeAt(h, 4);
    var r = start(h);
    awaitScript();
    JsonNode a = SoarGroupInTest.payload(r, 0).path("attachments").get(0);
    assertThat(a.path("name").asString()).isEqualTo("invoice.txt");
    assertThat(a.path("mimeType").asString()).isEqualTo("text/plain");
    assertThat(a.path("size").asLong()).isEqualTo(31);
    assertThat(a.path("fileId").asString()).isEqualTo("f1");
    assertThat(a.path("url").asString()).isEqualTo(soar.base() + FakeEvents.API + "/files/f1");
  }

  @Test
  void theRecordedAttachmentOnAnotherAddressIsRefusedInWords() {
    soar.then("events-attachment"); // https://soar.example is not the service's address
    var h = host(List.of(), false, true);
    placeAt(h, 4);
    var r = start(h);
    awaitScript();
    JsonNode a = SoarGroupInTest.payload(r, 0).path("attachments").get(0);
    assertThat(a.has("url")).isFalse();
    assertThat(a.has("fileId")).isFalse();
    assertThat(a.path("refused").asString())
        .isEqualTo("Not fetched, as its address is on https://soar.example:443, not on this service's SOAR (" + SoarClient.origin(java.net.URI.create(soar.base())) + "), and fetching it would send the integration key there");
  }

  @Test
  void aLogGroupChosenByNameIsAskedForByItsId() {
    soar.then("events-log-group");
    var h = host(List.of("log-ops"), false, true);
    placeAt(h, 5);
    var r = start(h);
    awaitScript();
    askedAsRecorded(0, "events-log-group");
    assertThat(soar.polls.get(0)).containsEntry("groups", "g-2");
    assertThat(SoarGroupInTest.texts(r)).containsExactly("build 42 deployed to staging");
    assertThat(SoarGroupInTest.payload(r, 0).path("group").asString()).isEqualTo("log-ops");
  }

  @Test
  void aGroupChosenByItsFormerNameIsFollowedAndSoarsNoteLeftOut() {
    soar.then("events-renamed-group");
    var h = host(List.of("support-desk"), false, false);
    placeAt(h, 6);
    var r = start(h);
    awaitScript();
    assertThat(soar.polls.get(0)).containsEntry("groups", "g-3");
    assertThat(SoarGroupInTest.texts(r)).containsExactly("Same group, new name");
    assertThat(SoarGroupInTest.payload(r, 0).path("group").asString()).isEqualTo("help-desk");
    Map<String, JsonNode> ctx = r.host().contexts.get(Context.Level.NODE);
    assertThat(ctx.get(SoarGroupIn.GROUPS_KEY).path("support-desk").asString()).isEqualTo("g-3");
    assertThat(ctx.get(SoarGroupIn.NAMES_KEY).path("g-3").asString()).isEqualTo("help-desk");
  }

  @Test
  void withSystemNotesSoarsNoteAboutTheRenameComesToo() {
    soar.then("events-renamed-group");
    var h = host(List.of("g-3"), true, false);
    placeAt(h, 6);
    var r = start(h);
    awaitScript();
    assertThat(SoarGroupInTest.texts(r))
        .containsExactly("renamed from #support-desk to #help-desk by anna", "Same group, new name");
    assertThat(SoarGroupInTest.payload(r, 0).path("senderKind").asString()).isEqualTo("system");
  }

  /** The ids kept from an earlier start, so the node asks SOAR for them without looking up. */
  static void keptIds(TestHost<SoarGroupIn.Config> h, String json) {
    h.context(Context.Level.NODE).set(SoarGroupIn.GROUPS_KEY, Json.MAPPER.readTree(json));
  }

  @Test
  void aGroupSoarNoLongerKnowsIsLeftOutAndTheOthersGoOn() {
    soar.then("events-404-unknown-group");
    var h = host(List.of("client-x", "no-such-group"), false, false);
    keptIds(h, "{\"client-x\":\"g-1\",\"no-such-group\":\"no-such-group\"}");
    placeAt(h, 6);
    var r = start(h);
    awaitScript();
    SoarGroupInTest.await(() -> soar.polls.size() >= 2, "the next poll");
    assertThat(soar.polls.get(0).get("groups")).isEqualTo("g-1,no-such-group");
    assertThat(soar.polls.get(1).get("groups")).isEqualTo("g-1");
    assertThat(r.host().alarm).startsWith("SOAR has no group no-such-group");
  }

  @Test
  void whenSoarKnowsNoneOfTheGroupsTheNodeWaitsWithItsAlarm() {
    soar.then("events-404-unknown-groups");
    var h = host(List.of("no-such-group", "gone-too"), false, false);
    keptIds(h, "{\"no-such-group\":\"no-such-group\",\"gone-too\":\"gone-too\"}");
    placeAt(h, 6);
    var r = start(h);
    awaitScript();
    assertThat(r.host().alarm).contains("no-such-group").contains("gone-too");
    assertThat(soar.polls).hasSize(1);
  }

  @Test
  void aPlaceTooOldGoesOnFromSoarsCurrentCursorWithAnAlarmThatStays() {
    soar.then("events-409-cursor-too-old");
    var h = host(List.of(), false, false);
    placeAt(h, 9);
    var r = start(h);
    awaitScript();
    SoarGroupInTest.await(() -> soar.polls.size() >= 2, "the next poll");
    assertThat(soar.polls.get(1).get("after")).isEqualTo("11");
    assertThat(place(r).path("after").asLong()).isEqualTo(11);
    assertThat(place(r).path("lastId").asLong()).isEqualTo(11); // SOAR's current position
    assertThat(r.host().alarm)
        .startsWith("Messages were missed")
        .endsWith("Reset the node, or change and deploy its flow, to clear this alarm.");
  }

  /**
   * SOAR's cursors are its own: with ones that are text the node cannot tell where it is behind, so
   * it does not guess and says that messages may be missing.
   */
  @Test
  void withCursorsThatHaveNoOrderAGroupThatWasLeftOutIsToldAsPossiblyMissed() {
    EventStream.unknownWaitFirst = Duration.ofMillis(600);
    try {
      soar.when = q -> "g-1,g-9".equals(q.get("groups"));
      soar.then("raw:404:{\"ok\":false,\"error\":\"no group 'g-9'\",\"unknown\":[\"g-9\"]}");
      var h = host(List.of("g-1", "g-9"), false, false);
      SoarGroupInTest.keptIds(h, "{\"g-1\":\"g-1\",\"g-9\":\"g-9\"}");
      h.context(Context.Level.NODE)
          .set(
              SoarGroupIn.PLACE_KEY,
              EventReader.place(
                  Integration.base(soar.base()),
                  new EventStream.Position(Json.MAPPER.valueToTree("text-a"), null)));
      var r = start(h);
      awaitScript();
      SoarGroupInTest.await(
          () ->
              r.host().logLines.stream().anyMatch(l -> l.contains("may have been missed in")),
          "it is told");
      assertThat(r.host().alarms).anyMatch(a -> a.startsWith("Messages between"));
      assertThat(r.host().emitted).isEmpty();
      assertThat(r.host().context(Context.Level.NODE).get(EventReader.BEHIND_KEY)).isNull();
    } finally {
      EventStream.unknownWaitFirst = Duration.ofSeconds(55);
    }
  }

  @Test
  void aPlaceAboveSoarsCurrentOneGoesOnFromThereAndSaysSoarWentBack() {
    soar.then("events-409-cursor-above-current");
    var h = host(List.of(), false, false);
    placeAt(h, 1006);
    var r = start(h);
    awaitScript();
    SoarGroupInTest.await(() -> soar.polls.size() >= 2, "the next poll");
    assertThat(soar.polls.get(1).get("after")).isEqualTo("8");
    assertThat(place(r).path("lastId").asLong()).isEqualTo(8); // not 1006: cleared
    assertThat(r.host().alarm).startsWith("SOAR's events went back").hasSizeLessThan(200);
  }

  @Test
  void aSeventeenthPollRightAfterARestartIsTriedAgainQuietly() {
    soar.then("events-429-17th-poll", "events-429-17th-poll");
    var h = host(List.of(), false, false);
    placeAt(h, 8);
    var r = start(h);
    awaitScript();
    SoarGroupInTest.await(() -> soar.polls.size() >= 3, "a poll after the 429s");
    assertThat(r.host().alarms).isEmpty();
  }

  @Test
  void aSeventeenthPollIsTriedAgainAfterItsRetryAfterQuietly() {
    EventStream.testWait = null; // the real wait: what the answer says, not five seconds
    soar.then("events-429-17th-poll");
    var h = host(List.of(), false, false);
    placeAt(h, 8);
    long t0 = System.nanoTime();
    var r = start(h);
    SoarGroupInTest.await(() -> soar.polls.size() >= 2, "a poll after the 429");
    assertThat(Duration.ofNanos(System.nanoTime() - t0)).isLessThan(Duration.ofMillis(2500));
    assertThat(r.host().alarms).isEmpty();
  }

  /** The time from the start to the poll after a 429 that came with this recording. */
  long msToTheNextPollAfter(String recording) {
    EventStream.testWait = null;
    soar.then(recording);
    var h = host(List.of(), false, false);
    placeAt(h, 8);
    long t0 = System.nanoTime();
    var r = start(h);
    SoarGroupInTest.await(() -> soar.polls.size() >= 2, "a poll after the 429");
    long ms = (System.nanoTime() - t0) / 1_000_000;
    assertThat(r.host().alarms).isEmpty();
    return ms;
  }

  @Test
  void aSeventeenthPollWithoutRetryAfterIsTriedAgainAfterOneSecond() {
    assertThat(msToTheNextPollAfter("events-429-no-retry-after")).isBetween(800L, 2500L);
  }

  @Test
  void aSeventeenthPollIsTriedAgainAfterTheRetryAfterSoarNamed() {
    assertThat(msToTheNextPollAfter("events-429-retry-after-3")).isBetween(2800L, 5000L);
  }

  @Test
  void seventeenthPollsThatLastRaiseTheAlarmNamingTheLimit() {
    EventStream.quiet429 = Duration.ofMillis(300);
    for (int i = 0; i < 12; i++) {
      soar.then("events-429-17th-poll");
    }
    var h = host(List.of(), false, false);
    placeAt(h, 8);
    var r = start(h);
    SoarGroupInTest.await(
        () -> r.host().alarms.stream().anyMatch(a -> a.contains("16 event polls at once")),
        "the alarm");
    awaitScript();
    SoarGroupInTest.await(() -> r.host().alarm == null, "the alarm cleared by a poll that worked");
  }

  @Test
  void theCapabilitySwitchedOffAfterTheStartIsNamed() {
    soar.then("events-403-capability-off");
    var h = host(List.of(), false, false);
    placeAt(h, 0);
    var r = start(h);
    awaitScript();
    assertThat(r.host().alarms)
        .contains(
            "SOAR has switched off 'Group messages (events)' for this integration: turn it on in"
                + " Settings › Modcron in SOAR");
  }

  @Test
  void aBuildBeforeTheReleaseWithoutTheCapabilityIsToldItHasNoEvents() {
    // The recording's SOAR gives 1.4.12-SNAPSHOT: without the capability listed, it is taken as
    // a SOAR from before events, and nothing is polled.
    soar.capabilities = "capabilities-group-messages-off";
    var r = start(host(List.of(), false, false));
    SoarGroupInTest.await(() -> r.host().alarm != null && r.host().alarm.startsWith("This SOAR"), "the alarm");
    assertThat(r.host().alarm)
        .isEqualTo("This SOAR (1.4.12-SNAPSHOT) has no events: it needs 1.4.13 or later");
    SoarGroupInTest.quiet();
    assertThat(soar.polls).isEmpty();
  }

  @Test
  void withSoarsListOfSwitchedOffCapabilitiesTheNodeRuns() {
    soar.capabilities = "capabilities-with-disabled"; // events.group-messages on, three others off
    soar.then("events-one-group-message");
    var h = host(List.of(), false, false);
    placeAt(h, 0);
    var r = start(h);
    awaitScript();
    assertThat(SoarGroupInTest.texts(r)).hasSize(1);
    assertThat(r.host().alarm).isNull();
  }

  @Test
  void theCapabilityInSoarsListOfSwitchedOffOnesIsSaidSwitchedOff() {
    // Made up from the recording: events.group-messages moved to `disabled`.
    soar.capabilities = "capabilities-with-disabled";
    soar.changeCapabilities = b -> moveEvents(b, true);
    var r = start(host(List.of(), false, false));
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm)
        .isEqualTo(
            "SOAR has switched off 'Group messages (events)' for this integration: turn it on in"
                + " Settings › Modcron in SOAR");
  }

  @Test
  void aCapabilityInNeitherListIsASoarTooOldWhateverItsVersion() {
    // Made up from the recording: events.group-messages in neither list (version 1.4.13-SNAPSHOT).
    soar.capabilities = "capabilities-with-disabled";
    soar.changeCapabilities = b -> moveEvents(b, false);
    var r = start(host(List.of(), false, false));
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm)
        .isEqualTo("This SOAR (1.4.13-SNAPSHOT) has no events: it needs 1.4.13 or later");
    SoarGroupInTest.quiet();
    assertThat(soar.polls).isEmpty();
  }

  static tools.jackson.databind.node.ObjectNode moveEvents(
      tools.jackson.databind.node.ObjectNode b, boolean toDisabled) {
    var caps = (tools.jackson.databind.node.ArrayNode) b.path("capabilities");
    for (int i = caps.size() - 1; i >= 0; i--) {
      if (caps.get(i).path("id").asString().equals(EventStream.CAPABILITY)) {
        caps.remove(i);
      }
    }
    if (toDisabled) {
      ((tools.jackson.databind.node.ArrayNode) b.path("disabled")).add(EventStream.CAPABILITY);
    }
    return b;
  }

  @Test
  void aDatatableRecordInTheStreamIsSkippedAndMovesThePlace() {
    soar.then("events-mixed-messages-and-records");
    var h = host(List.of(), false, true);
    placeAt(h, 8);
    var r = start(h);
    awaitScript();
    askedAsRecorded(0, "events-mixed-messages-and-records");
    assertThat(SoarGroupInTest.payload(r, 0).path("eventId").asLong()).isEqualTo(9);
    assertThat(SoarGroupInTest.payload(r, 1).path("eventId").asLong()).isEqualTo(11);
    assertThat(r.host().emitted).hasSize(2);
    assertThat(place(r).path("lastId").asLong()).isEqualTo(11);
  }

  @Test
  void soarStoppingEndsThePollEmptyAndTheNodeGoesOnFromTheSamePlace() {
    soar.then("events-shutdown");
    var h = host(List.of(), false, false);
    placeAt(h, 11);
    var r = start(h);
    awaitScript();
    SoarGroupInTest.await(() -> soar.polls.size() >= 2, "the next poll");
    assertThat(soar.polls.get(1).get("after")).isEqualTo("11");
    assertThat(place(r).path("after").asLong()).isEqualTo(11);
    assertThat(r.host().alarm).isNull();
    assertThat(r.host().emitted).isEmpty();
  }

  @Test
  void anEmptyAnswerAfterTheWaitKeepsThePlace() {
    soar.then("events-empty-after-wait");
    var h = host(List.of(), false, false);
    placeAt(h, 0);
    var r = start(h);
    awaitScript();
    assertThat(place(r).path("after").asLong()).isEqualTo(0);
    assertThat(r.host().emitted).isEmpty();
    assertThat(r.host().alarm).isNull();
  }

  static List<String> texts(SoarGroupInTest.Running r) {
    List<String> out = new ArrayList<>();
    for (Object[] e : r.host().emitted) {
      out.add(((Message) e[1]).payload().path("text").asString());
    }
    return out;
  }
}
