package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Context;
import com.modcron.node.Message;
import com.modcron.node.NodeInfo;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * SOAR Bot In (integration) against SOAR's recorded answers ({@code addresses/}): registering the
 * address at start, SOAR's refusals, the events of messages bots send to it, and what the node
 * does with each. Each test seeds the node's place where the recording's request starts.
 */
class SoarIntegrationBotInRecordedTest {
  static final String A = "addresses/";
  static final String LIST_EMPTY = A + "addresses-list-empty";
  RecordedEvents soar;
  final List<Running> running = new ArrayList<>();

  record Running(Object node, TestHost<?> host, Runnable stop) {}

  @BeforeEach
  void up() throws Exception {
    soar = new RecordedEvents();
    soar.capabilities = A + "capabilities";
    EventStream.waitSeconds = 1;
    EventStream.testWait = Duration.ofMillis(50);
    EventReader.testWait = Duration.ofMillis(50);
    Addresses.settle = Duration.ofMillis(100);
    Integration.Shared.forget();
    Addresses.forget();
  }

  @AfterEach
  void down() {
    for (Running r : running) {
      r.stop().run();
    }
    soar.close();
    EventStream.waitSeconds = 30;
    EventStream.testWait = null;
    EventReader.testWait = null;
    Addresses.settle = Duration.ofSeconds(10);
    Addresses.FOR = Duration.ofSeconds(60).toNanos();
    Addresses.FAILED_FOR = Duration.ofSeconds(5).toNanos();
    SoarGroupInTest.await(() -> EventStream.running() == 0, "every stream ended");
    for (Running r : running) {
      assertThat(String.join("\n", r.host().logLines)).doesNotContain(FakeEvents.KEY);
    }
    // Never deactivates: no DELETE, and no PATCH that touches `active`.
    assertThat(soar.addressCalls).noneMatch(c -> c.startsWith("DELETE") || c.contains("\"active\""));
  }

  static SoarIntegrationBotIn.Config config(String address) {
    return new SoarIntegrationBotIn.Config("soar", address, null);
  }

  <C extends Record> TestHost<C> host(C c, long after) {
    TestHost<C> h = new TestHost<>(c);
    h.services.put("soar", soar.service());
    if (after >= 0) {
      h.context(Context.Level.NODE)
          .set(
              EventReader.PLACE_KEY,
              Json.MAPPER.readTree(
                  "{\"v\":1,\"soar\":\"" + soar.base() + FakeEvents.API + "\",\"after\":" + after
                      + ",\"lastId\":" + after + "}"));
    }
    return h;
  }

  Running start(TestHost<SoarIntegrationBotIn.Config> h) {
    var n = new SoarIntegrationBotIn();
    n.start(h);
    Running r = new Running(n, h, () -> n.stop(h));
    running.add(r);
    return r;
  }

  Running startGroupIn(TestHost<SoarGroupIn.Config> h) {
    var n = new SoarGroupIn();
    n.start(h);
    Running r = new Running(n, h, () -> n.stop(h));
    running.add(r);
    return r;
  }

  void awaitScript() {
    SoarGroupInTest.await(soar::scriptUsedUp, "every recorded answer asked for");
    SoarGroupInTest.quiet();
  }

  static JsonNode payload(Running r, int i) {
    return ((Message) r.host().emitted.get(i)[1]).payload();
  }

  static JsonNode place(Running r) {
    return r.host().context(Context.Level.NODE).get(EventReader.PLACE_KEY);
  }

  static void awaitLog(Running r, String text) {
    SoarGroupInTest.await(
        () -> r.host().logLines.stream().anyMatch(l -> l.contains(text)), "a log line with " + text);
  }

  // ---- registering ----

  @Test
  void aNewAddressIsRegisteredAtStartAndEachMessageToItIsOneMessageWithTheFixedShape() {
    soar.onAddresses("GET /addresses", LIST_EMPTY);
    soar.onAddresses("POST /addresses", A + "addresses-register");
    soar.then(A + "events-bot-outbound");
    var r =
        start(
            host(
                new SoarIntegrationBotIn.Config(
                    "soar", "ticket-intake", "Opens a ticket in the helpdesk for each message"),
                0));
    awaitScript();
    assertThat(soar.addressCalls)
        .contains(
            "POST /addresses {\"name\":\"ticket-intake\",\"description\":\"Opens a ticket in the"
                + " helpdesk for each message\"}");
    assertThat(r.host().logLines)
        .contains("info: Registered the address 'ticket-intake' in SOAR for this integration");
    assertThat(soar.polls.getFirst())
        .containsEntry("types", "bot.outbound")
        .containsEntry("names", "ticket-intake");
    assertThat(r.host().emitted).hasSize(1);
    JsonNode p = payload(r, 0);
    assertThat(p.properties().stream().map(Map.Entry::getKey).toList())
        .containsExactly("address", "bot", "text", "attachments", "messageId", "seq", "at");
    assertThat(p.path("address").asString()).isEqualTo("ticket-intake");
    assertThat(p.path("bot").asString()).isEqualTo("helper-bot");
    assertThat(p.path("text").asString()).startsWith("Please open a ticket");
    assertThat(p.path("messageId").asString()).isEqualTo("m1");
    assertThat(p.path("seq").asLong()).isEqualTo(1);
    assertThat(p.path("attachments").isArray()).isTrue();
    assertThat(((Message) r.host().emitted.getFirst()[1]).tags()).containsExactly("soar-bot");
    assertThat(place(r).path("lastId").asLong()).isEqualTo(1);
    assertThat(r.host().alarm).isNull();
  }

  @Test
  void anAddressAlreadyOursAndActiveIsNotRegisteredAgain() {
    soar.onAddresses("GET /addresses", A + "addresses-list");
    soar.then(A + "events-bot-outbound");
    var r = start(host(config("ticket-intake"), 0));
    awaitScript();
    assertThat(soar.addressCalls).containsExactly("GET /addresses");
    assertThat(r.host().emitted).hasSize(1);
  }

  @Test
  void aChangedDescriptionIsSetAndNothingElse() {
    soar.onAddresses("GET /addresses", A + "addresses-list");
    soar.onAddresses("PATCH /addresses/ticket-intake", A + "addresses-patch-reactivate");
    soar.then(A + "events-bot-outbound");
    start(host(new SoarIntegrationBotIn.Config("soar", "ticket-intake", "New words"), 0));
    awaitScript();
    assertThat(soar.addressCalls)
        .contains("PATCH /addresses/ticket-intake {\"description\":\"New words\"}");
  }

  @Test
  void anOwnDeactivatedAddressIsSwitchedOnAgainByRegisteringItAndTheLogSaysSo() {
    soar.onAddresses(
        "GET /addresses",
        "raw:200:{\"ok\":true,\"addresses\":[{\"name\":\"ticket-intake\",\"description\":null,"
            + "\"active\":false,\"createdBy\":\"integration:modcron\"}]}");
    soar.onAddresses("POST /addresses", A + "addresses-register-again");
    soar.then(A + "events-bot-outbound");
    var r = start(host(config("ticket-intake"), 0));
    awaitScript();
    assertThat(soar.addressCalls).contains("POST /addresses {\"name\":\"ticket-intake\"}");
    assertThat(r.host().logLines)
        .contains(
            "info: Switched the address 'ticket-intake' on again in SOAR (it had been deactivated"
                + " there)");
  }

  @Test
  void afterRegisteringTheNextReadOfTheListAsksSoarAgain() throws Exception {
    soar.onAddresses("GET /addresses", LIST_EMPTY, A + "addresses-list");
    soar.onAddresses("POST /addresses", A + "addresses-register");
    var r = start(host(config("ticket-intake"), 0));
    awaitLog(r, "Registered the address");
    assertThat(soar.addressCalls.stream().filter(c -> c.startsWith("GET")).count()).isEqualTo(1);
    JsonNode list = Addresses.list(r.host(), soar.service());
    assertThat(Addresses.find(list, "ticket-intake")).isNotNull();
    assertThat(soar.addressCalls.stream().filter(c -> c.startsWith("GET")).count()).isEqualTo(2);
  }

  @Test
  void aBadNameSoarRefusesWith400IsSaidAsARefusal() {
    soar.onAddresses("GET /addresses", LIST_EMPTY);
    soar.onAddresses("POST /addresses", A + "addresses-400-bad-name");
    var r = start(host(config("ticket-intake"), 0));
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm)
        .startsWith("SOAR will not give this integration the address 'ticket-intake' (")
        .endsWith("): choose another address. Names in SOAR are never reused.");
    SoarGroupInTest.quiet();
    assertThat(soar.polls).isEmpty();
  }

  @Test
  void aDescriptionSoarWillNotSetLeavesTheNodeRunningAndTheLogSaysSo() {
    soar.onAddresses("GET /addresses", A + "addresses-list");
    soar.onAddresses(
        "PATCH /addresses/ticket-intake", "raw:500:{\"ok\":false,\"error\":\"disk full\"}");
    soar.then(A + "events-bot-outbound");
    var r = start(host(new SoarIntegrationBotIn.Config("soar", "ticket-intake", "New words"), 0));
    awaitScript();
    assertThat(r.host().emitted).hasSize(1);
    assertThat(r.host().alarm).isNull();
    assertThat(r.host().logLines)
        .anyMatch(
            l -> l.startsWith(
                "info: The address 'ticket-intake' is this integration's in SOAR; its description"
                    + " could not be updated: ")
                && l.contains("disk full"));
  }

  @Test
  void manageListedButRefusedOnRegisteringGoesTheWayWithoutManage() {
    soar.onAddresses("GET /addresses", LIST_EMPTY);
    soar.onAddresses("POST /addresses", A + "addresses-403-manage-off");
    soar.then(A + "events-names-deactivated-still-own", A + "events-bot-outbound");
    var r = start(host(config("ops-pager-test"), 0));
    awaitScript();
    assertThat(r.host().alarm).isNull();
    assertThat(r.host().logLines).contains("info: " + Addresses.cannotSeeWords("ops-pager-test"));
    assertThat(r.host().logLines).noneMatch(l -> l.contains("Registering the address"));
    assertThat(soar.polls.getFirst()).containsEntry("names", "ops-pager-test").containsEntry("wait", "0");
  }

  @Test
  void manageListedButRefusedOnRegisteringUsesAnAdminsAddressFromTheListWhereItCanBeRead() {
    // Made up from the recording: Manage its addresses listed too.
    soar.capabilities = A + "capabilities-addresses-read-under-events";
    soar.changeCapabilities =
        b -> {
          ((tools.jackson.databind.node.ArrayNode) b.path("capabilities"))
              .addObject()
              .put("id", "addresses.manage");
          b.putArray("disabled");
          return b;
        };
    soar.onAddresses(
        "GET /addresses",
        LIST_EMPTY,
        "raw:200:{\"ok\":true,\"addresses\":[{\"name\":\"ticket-intake\",\"description\":null,"
            + "\"active\":true,\"createdBy\":\"anna\"}]}");
    soar.onAddresses("POST /addresses", A + "addresses-403-manage-off");
    soar.then(A + "events-bot-outbound");
    var r = start(host(config("ticket-intake"), 0));
    awaitScript();
    assertThat(r.host().alarm).isNull();
    assertThat(r.host().logLines)
        .contains("info: The address 'ticket-intake' is this integration's in SOAR (added by anna)");
    assertThat(soar.addressCalls.stream().filter(c -> c.startsWith("GET")).count()).isEqualTo(2);
  }

  @Test
  void manageListedButRefusedOnRegisteringAsksTheAdminWhenTheAddressIsNotOurs() {
    soar.onAddresses("GET /addresses", LIST_EMPTY);
    soar.onAddresses("POST /addresses", A + "addresses-403-manage-off");
    soar.then(A + "events-404-unknown-name");
    var r = start(host(config("nobody-here"), 0));
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm).isEqualTo(Addresses.askAdminWords("nobody-here"));
    assertThat(r.host().alarm).contains("'Manage its addresses' is switched off");
    assertThat(soar.addressCalls.stream().filter(c -> c.startsWith("POST")).count()).isEqualTo(1);
  }

  @Test
  void theListSayingManageIsOffTriesNoRegistering() {
    soar.onAddresses("GET /addresses", A + "addresses-403-manage-off");
    soar.then(A + "events-names-deactivated-still-own");
    var r = start(host(config("ops-pager-test"), 0));
    awaitLog(r, "cannot be seen from here");
    assertThat(soar.addressCalls).noneMatch(c -> c.startsWith("POST"));
  }

  @Test
  void aNameAnotherIntegrationHasIsRefusedInWordsAndTheNodeDoesNotStart() {
    soar.onAddresses("GET /addresses", LIST_EMPTY);
    soar.onAddresses("POST /addresses", A + "addresses-409-other-integrations");
    var r = start(host(config("ticket-intake"), 0));
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm)
        .isEqualTo(
            "SOAR will not give this integration the address 'ticket-intake' (the name"
                + " 'ticket-intake' is already taken (names are never reused)): choose another"
                + " address. Names in SOAR are never reused.");
    SoarGroupInTest.quiet();
    assertThat(soar.polls).isEmpty();
  }

  @Test
  void aGroupsNameIsRefusedInSoarsWords() {
    soar.onAddresses("GET /addresses", LIST_EMPTY);
    soar.onAddresses("POST /addresses", A + "addresses-409-group");
    var r = start(host(config("client-x"), 0));
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm).contains("'client-x' is a group name: choose another address");
    SoarGroupInTest.quiet();
    assertThat(soar.polls).isEmpty();
  }

  @Test
  void aHumansNameIsRefusedToo() {
    soar.onAddresses("GET /addresses", LIST_EMPTY);
    soar.onAddresses("POST /addresses", A + "addresses-409-human");
    var r = start(host(config("anna"), 0));
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm).contains("the name 'anna' is already taken");
  }

  @Test
  void notANameIsRefusedBeforeSoarIsAsked() {
    var r = start(host(config("Ticket Intake"), 0));
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm).startsWith("'Ticket Intake' is not an address");
    assertThat(soar.addressCalls).isEmpty();
  }

  // ---- Manage its addresses switched off ----

  @Test
  void manageOffWithoutTheListTheStreamTellsTheAddressIsOursAndTheLogSaysActiveCannotBeSeen() {
    soar.capabilities = A + "capabilities-addresses-manage-off";
    soar.onAddresses("GET /addresses", A + "addresses-403-manage-off");
    soar.then(A + "events-names-deactivated-still-own", A + "events-bot-outbound");
    var r = start(host(config("ops-pager-test"), 0));
    awaitScript();
    assertThat(soar.addressCalls).isEmpty();
    assertThat(soar.polls.getFirst())
        .containsEntry("types", "bot.outbound")
        .containsEntry("names", "ops-pager-test")
        .containsEntry("wait", "0")
        .doesNotContainKey("after");
    assertThat(r.host().logLines)
        .contains("info: " + Addresses.cannotSeeWords("ops-pager-test"));
    awaitLog(r, "cannot be listed");
  }

  @Test
  void manageOffAndNotOursTheAlarmSaysWhatToAskTheAdminAndTheNodeDoesNotStart() {
    soar.capabilities = A + "capabilities-addresses-manage-off";
    soar.then(A + "events-404-unknown-name");
    var r = start(host(config("nobody-here"), 0));
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm).isEqualTo(Addresses.askAdminWords("nobody-here"));
    SoarGroupInTest.quiet();
    assertThat(soar.polls).hasSize(1);
  }

  @Test
  void manageOffWithTheListReadableUnderEventsAnAdminsAddressIsUsed() {
    soar.capabilities = A + "capabilities-addresses-read-under-events";
    soar.onAddresses(
        "GET /addresses",
        "raw:200:{\"ok\":true,\"addresses\":[{\"name\":\"on-call\",\"description\":null,"
            + "\"active\":true,\"createdBy\":\"anna\"}]}");
    soar.then(A + "events-bot-outbound");
    var r = start(host(config("on-call"), 0));
    awaitScript();
    assertThat(soar.addressCalls).containsExactly("GET /addresses");
    assertThat(r.host().logLines)
        .contains("info: The address 'on-call' is this integration's in SOAR (added by anna)");
    assertThat(r.host().alarm).isNull();
  }

  @Test
  void theListIsReadUnderEventsOnlyWhenSoarListsTheFeatureNotForItsEndpointsAlone() {
    JsonNode caps =
        RecordedEvents.recording(A + "capabilities-addresses-read-under-events")
            .path("response")
            .path("body");
    assertThat(Addresses.listReadable(caps)).isTrue();
    for (JsonNode c : caps.path("capabilities")) {
      if ("events.bot-outbound".equals(c.path("id").asString(""))) {
        assertThat(c.path("endpoints").toString()).contains("/addresses");
        ((tools.jackson.databind.node.ObjectNode) c).remove("features");
      }
    }
    assertThat(Addresses.listReadable(caps)).isFalse();
    assertThat(
            Addresses.listReadable(
                RecordedEvents.recording(A + "capabilities-addresses-manage-off")
                    .path("response")
                    .path("body")))
        .isFalse();
  }

  static JsonNode readUnderEvents() {
    return RecordedEvents.recording(A + "capabilities-addresses-read-under-events")
        .path("response")
        .path("body");
  }

  static tools.jackson.databind.node.ObjectNode outbound(JsonNode caps) {
    for (JsonNode c : caps.path("capabilities")) {
      if ("events.bot-outbound".equals(c.path("id").asString(""))) {
        return (tools.jackson.databind.node.ObjectNode) c;
      }
    }
    throw new AssertionError("no events.bot-outbound");
  }

  @Test
  void anotherFeatureOfMessagesToItsAddressesDoesNotLetTheListBeRead() {
    JsonNode caps = readUnderEvents();
    outbound(caps).putArray("features").add("list-names").add("list-addresses-v2");
    assertThat(Addresses.listReadable(caps)).isFalse();
  }

  @Test
  void theFeatureOnAnotherCapabilityDoesNotCount() {
    JsonNode caps = readUnderEvents();
    outbound(caps).remove("features");
    for (JsonNode c : caps.path("capabilities")) {
      if ("events.group-messages".equals(c.path("id").asString(""))) {
        ((tools.jackson.databind.node.ObjectNode) c).putArray("features").add("list-addresses");
      }
    }
    assertThat(Addresses.listReadable(caps)).isFalse();
  }

  @Test
  void theListReadableButFailingIsSaidAndTheNodeDoesNotStart() {
    soar.capabilities = A + "capabilities-addresses-read-under-events";
    soar.onAddresses("GET /addresses", A + "addresses-403-manage-off");
    var r = start(host(config("on-call"), 0));
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm)
        .startsWith("Reading SOAR's list of addresses failed: ")
        .contains("'Manage its addresses'")
        .doesNotContain(FakeEvents.KEY);
    SoarGroupInTest.quiet();
    assertThat(soar.polls).isEmpty();
  }

  @Test
  void aProbesAnswerIsKeptAMinute() throws Exception {
    soar.capabilities = A + "capabilities-addresses-manage-off";
    soar.then(A + "events-names-deactivated-still-own");
    var h = host(config("ops-pager-test"), -1);
    assertThat(Addresses.probe(h, soar.service(), "ops-pager-test")).isTrue();
    assertThat(Addresses.probe(h, soar.service(), "ops-pager-test")).isTrue();
    assertThat(soar.polls).hasSize(1);
  }

  @Test
  void aProbeSoarFailsIsNotTakenForAnAddressThatIsNotOurs() {
    soar.capabilities = A + "capabilities-addresses-manage-off";
    soar.then("raw:500:{\"ok\":false,\"error\":\"database locked\"}");
    var r = start(host(config("ops-pager-test"), 0));
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm)
        .startsWith("Asking SOAR about the address 'ops-pager-test' failed: ")
        .isNotEqualTo(Addresses.askAdminWords("ops-pager-test"));
  }

  @Test
  void aProbeWithAKeySoarRefusesIsNotTakenForAnAddressThatIsNotOurs() {
    soar.capabilities = A + "capabilities-addresses-manage-off";
    soar.then("raw:401:{\"ok\":false,\"error\":\"invalid integration key\"}");
    var r = start(host(config("ops-pager-test"), 0));
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm).doesNotContain("ask a SOAR admin to add the address");
  }

  @Test
  void aReadListIsKeptForItsTimeAndAFailedReadOnlyForTheShorterOne() throws Exception {
    Addresses.FOR = Duration.ofMillis(600).toNanos();
    Addresses.FAILED_FOR = Duration.ofMillis(200).toNanos();
    var h = host(config("ticket-intake"), -1);
    var s = soar.service();
    soar.onAddresses("GET /addresses", "raw:500:{\"ok\":false,\"error\":\"busy\"}", LIST_EMPTY);
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> Addresses.list(h, s));
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> Addresses.list(h, s));
    assertThat(soar.addressCalls).hasSize(1); // the failure kept
    Thread.sleep(300);
    Addresses.list(h, s); // past the failure's time: read again
    assertThat(soar.addressCalls).hasSize(2);
    Thread.sleep(300);
    Addresses.list(h, s); // past the failure's time, inside the list's: kept
    assertThat(soar.addressCalls).hasSize(2);
    Thread.sleep(400);
    Addresses.list(h, s); // past the list's time: read again
    assertThat(soar.addressCalls).hasSize(3);
  }

  @Test
  void theSameUnusedAddressesAreSaidOnce() {
    soar.onAddresses("GET /addresses", A + "addresses-list");
    var r = start(host(config("ticket-intake"), 2));
    awaitLog(r, "used by no running node");
    Addresses.look(soar.service());
    Addresses.look(soar.service());
    assertThat(r.host().logLines.stream().filter(l -> l.contains("used by no running node")).count())
        .isEqualTo(1);
    assertThat(r.host().statusTexts)
        .containsExactly(
            "Starting…", "Listening", "Registered by Modcron, used by no running node: ops-pager-test");
  }

  @Test
  void anEngineWhoseStatusLineFailsLeavesTheNodeRunningWithTheWordsInItsLog() {
    var h =
        new TestHost<SoarIntegrationBotIn.Config>(config("ticket-intake")) {
          @Override
          public void statusText(String words) {
            throw new IllegalStateException("status line gone");
          }
        };
    h.services.put("soar", soar.service());
    h.context(Context.Level.NODE)
        .set(
            EventReader.PLACE_KEY,
            Json.MAPPER.readTree(
                "{\"v\":1,\"soar\":\"" + soar.base() + FakeEvents.API + "\",\"after\":2,\"lastId\":2}"));
    org.assertj.core.api.Assertions.assertThatNoException()
        .isThrownBy(() -> StatusLine.show(h, "words"));
    soar.onAddresses("GET /addresses", A + "addresses-list");
    soar.then(A + "events-bot-outbound-names-filter");
    var r = start(h);
    awaitLog(r, "used by no running node");
    awaitScript();
    assertThat(r.host().emitted).hasSize(1);
    assertThat(r.host().alarm).isNull();
    assertThat(r.host().logLines)
        .contains("info: " + Addresses.unusedWords(List.of("ops-pager-test")));
  }

  @Test
  void whenNoAddressIsUnusedAnyMoreNothingIsLoggedAndTheStatusLineIsCleared() {
    soar.onAddresses("GET /addresses", A + "addresses-list");
    var a = start(host(config("ticket-intake"), 2));
    awaitLog(a, "used by no running node");
    TestHost<SoarIntegrationBotIn.Config> hb = host(config("ops-pager-test"), 2);
    hb.info = new NodeInfo("n2", "Pager", "soar-integration-bot-in", "f2", "Pager flow", "ns1", "Namespace");
    start(hb);
    SoarGroupInTest.await(() -> a.host().statusTexts.size() == 4, "the status line cleared");
    assertThat(a.host().statusTexts)
        .containsExactly(
            "Starting…", "Listening",
            "Registered by Modcron, used by no running node: ops-pager-test", "Listening");
    assertThat(hb.statusTexts).contains("Listening").doesNotContain("(cleared)");
    assertThat(a.host().logLines).noneMatch(l -> l.strip().equals("info:"));
    assertThat(hb.logLines).noneMatch(l -> l.contains("used by no running node") || l.strip().equals("info:"));
  }

  @Test
  void withTheListUnreadableTheStatusLineSaysTheUnusedAddressesCannotBeListed() {
    soar.capabilities = A + "capabilities-addresses-manage-off";
    soar.then(A + "events-names-deactivated-still-own");
    var r = start(host(config("ops-pager-test"), 0));
    awaitLog(r, "cannot be listed");
    assertThat(r.host().logLines).contains("info: " + Addresses.CANNOT_LIST);
    SoarGroupInTest.await(() -> r.host().statusTexts.size() >= 3, "the status line");
    assertThat(r.host().statusTexts)
        .containsExactly(
            "Starting…", "Listening", "Unused addresses cannot be listed (Manage its addresses is off)");
  }

  @Test
  void anotherStartWithinTheSettleTimeStartsTheWaitAgain() throws Exception {
    Addresses.settle = Duration.ofMillis(1000);
    soar.onAddresses("GET /addresses", A + "addresses-list");
    var s = soar.service();
    var h1 = host(config("ticket-intake"), -1);
    var h2 = host(config("ops-pager-test"), -1);
    long t0 = System.nanoTime();
    assertThat(Addresses.take(s, "ticket-intake", AddressesTest.user("f1", "n1", h1), h1)).isNull();
    Thread.sleep(600);
    assertThat(Addresses.take(s, "ops-pager-test", AddressesTest.user("f2", "n2", h2), h2)).isNull();
    Thread.sleep(Math.max(0, 1250 - (System.nanoTime() - t0) / 1_000_000));
    assertThat(soar.addressCalls).as("no look 1.25 s after the first start").isEmpty();
    SoarGroupInTest.await(() -> !soar.addressCalls.isEmpty(), "the look");
    assertThat(Duration.ofNanos(System.nanoTime() - t0)).isGreaterThan(Duration.ofMillis(1500));
    SoarGroupInTest.quiet();
    assertThat(soar.addressCalls).containsExactly("GET /addresses");
    Addresses.release(s, "ticket-intake", h1);
    Addresses.release(s, "ops-pager-test", h2);
  }

  /**
   * Made up from the recording: the older shape without SOAR's list of switched-off capabilities,
   * Messages to its addresses (events) not listed, and the given version.
   */
  static tools.jackson.databind.node.ObjectNode olderShape(
      tools.jackson.databind.node.ObjectNode b, String version) {
    b.remove("disabled");
    b.put("serverVersion", version);
    var caps = (tools.jackson.databind.node.ArrayNode) b.path("capabilities");
    for (int i = caps.size() - 1; i >= 0; i--) {
      if ("events.bot-outbound".equals(caps.get(i).path("id").asString(""))) {
        caps.remove(i);
      }
    }
    return b;
  }

  @Test
  void withoutSoarsListOfSwitchedOffCapabilitiesTheVersionTellsWhetherTheNodeCanRun() {
    for (String v : List.of("1.4.13", "1.4.13-SNAPSHOT", "1.4.14", "1.4.14-SNAPSHOT", "1.5.0")) {
      Integration.Shared.forget();
      Addresses.forget();
      soar.changeCapabilities = b -> olderShape(b, v);
      soar.onAddresses("GET /addresses", A + "addresses-list");
      var r = start(host(config("ticket-intake"), 0));
      SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm on " + v);
      if (v.startsWith("1.4.13")) {
        assertThat(r.host().alarm)
            .as(v)
            .isEqualTo(
                "This SOAR (" + v + ") has no 'Messages to its addresses (events)': it needs"
                    + " 1.4.14 or later");
      } else {
        // New enough: the capability is taken as switched off, not as missing.
        assertThat(r.host().alarm).as(v).doesNotContain("it needs").contains("switched off");
      }
      r.stop().run();
      running.remove(r);
    }
  }

  @Test
  void withoutSoarsListOfSwitchedOffCapabilitiesGroupInRunsOn1413() {
    soar.capabilities = A + "capabilities";
    soar.changeCapabilities = b -> olderShape(b, "1.4.13");
    soar.then("events-one-group-message");
    var g = startGroupIn(host(new SoarGroupIn.Config("soar", List.of(), false, false), 0));
    awaitScript();
    assertThat(g.host().emitted).hasSize(1);
    assertThat(g.host().alarm).isNull();
  }

  @Test
  void aSoarBeforeMessagesToAddressesRefusesTheNodeAndGroupInBesideStillRuns() {
    soar.capabilities = "capabilities-with-disabled"; // 1.4.13-SNAPSHOT: events, no addresses
    soar.then("events-one-group-message");
    var g = startGroupIn(host(new SoarGroupIn.Config("soar", List.of(), false, false), 0));
    var r = start(host(config("ticket-intake"), 0));
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm)
        .isEqualTo(
            "This SOAR (1.4.13-SNAPSHOT) has no 'Messages to its addresses (events)': it needs"
                + " 1.4.14 or later");
    awaitScript();
    assertThat(g.host().emitted).hasSize(1);
    assertThat(g.host().alarm).isNull();
    assertThat(soar.polls).noneMatch(q -> q.getOrDefault("types", "").contains("bot.outbound"));
  }

  @Test
  void manageOffWithTheListReadableADeactivatedAddressIsRefusedInWords() {
    soar.capabilities = A + "capabilities-addresses-read-under-events";
    soar.onAddresses(
        "GET /addresses",
        "raw:200:{\"ok\":true,\"addresses\":[{\"name\":\"on-call\",\"description\":null,"
            + "\"active\":false,\"createdBy\":\"anna\"}]}");
    var r = start(host(config("on-call"), 0));
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm).startsWith("The address 'on-call' is deactivated in SOAR");
    assertThat(soar.addressCalls).containsExactly("GET /addresses");
  }

  @Test
  void manageOffWithTheListReadableAnUnknownAddressIsRefused() {
    soar.capabilities = A + "capabilities-addresses-read-under-events";
    soar.onAddresses("GET /addresses", LIST_EMPTY);
    var r = start(host(config("on-call"), 0));
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm).isEqualTo(Addresses.askAdminWords("on-call"));
  }

  // ---- events ----

  @Test
  void anAttachmentComesWithItsAbsoluteUrl() {
    soar.onAddresses("GET /addresses", A + "addresses-list");
    soar.then(A + "events-bot-outbound-attachment");
    var r = start(host(config("ticket-intake"), 1));
    awaitScript();
    JsonNode f = payload(r, 0).path("attachments").get(0);
    assertThat(f.path("name").asString()).isEqualTo("printer-log.txt");
    assertThat(f.path("mimeType").asString()).isEqualTo("text/plain");
    assertThat(f.path("size").asLong()).isEqualTo(34);
    assertThat(f.path("url").asString())
        .isEqualTo("https://soar.example/api/integrations/v1/files/f1");
  }

  @Test
  void anotherAddressInThePageIsLeftOutAndThePlaceMovesPastIt() {
    soar.onAddresses("GET /addresses", A + "addresses-list");
    soar.then(A + "events-bot-outbound-all-names");
    var r = start(host(config("ticket-intake"), 2));
    awaitScript();
    assertThat(r.host().emitted).hasSize(1);
    assertThat(payload(r, 0).path("text").asString()).isEqualTo("One more: the scanner jams.");
    assertThat(place(r).path("lastId").asLong()).isEqualTo(4);
  }

  @Test
  void groupMessagesAndMessagesToTheAddressComeInOneOrderToTheirOwnNodes() {
    soar.capabilities = A + "capabilities";
    soar.onAddresses("GET /addresses", A + "addresses-list");
    soar.then(A + "events-mixed-group-and-bot-outbound");
    soar.when = q -> "bot.outbound,group.message".equals(q.get("types"));
    var bot = start(host(config("ticket-intake"), 4));
    var group = startGroupIn(host(new SoarGroupIn.Config("soar", List.of(), false, false), 4));
    awaitScript();
    assertThat(soar.polls)
        .anyMatch(
            q -> "bot.outbound,group.message".equals(q.get("types"))
                && "ticket-intake".equals(q.get("names"))
                && !q.containsKey("groups"));
    assertThat(bot.host().emitted).hasSize(1);
    assertThat(payload(bot, 0).path("seq").asLong()).isEqualTo(6);
    assertThat(group.host().emitted).hasSize(2);
    assertThat(place(bot).path("lastId").asLong()).isEqualTo(7);
    assertThat(place(group).path("lastId").asLong()).isEqualTo(7);
  }

  @Test
  void thePollNamesExactlyTheAddressesOfTheRunningNodes() {
    soar.onAddresses("GET /addresses", A + "addresses-list");
    var one = start(host(config("ticket-intake"), 2));
    TestHost<SoarIntegrationBotIn.Config> h2 = host(config("ops-pager-test"), 2);
    h2.info = new NodeInfo("n2", "Pager", "soar-integration-bot-in", "f2", "Pages", "ns1", "Namespace");
    var two = start(h2);
    SoarGroupInTest.await(
        () -> soar.polls.stream().anyMatch(q -> "ops-pager-test,ticket-intake".equals(q.get("names"))),
        "a poll naming both");
    assertThat(soar.polls).allMatch(q -> q.containsKey("names"));
    two.stop().run();
    running.remove(two);
    int seen = soar.polls.size();
    SoarGroupInTest.await(
        () -> soar.polls.stream().skip(seen).anyMatch(q -> "ticket-intake".equals(q.get("names"))),
        "a poll naming only the running node's address");
    SoarGroupInTest.quiet();
    var last = soar.polls.getLast();
    assertThat(last).containsEntry("names", "ticket-intake");
    assertThat(soar.polls).allMatch(q -> q.containsKey("names"));
    assertThat(one.host().alarm).isNull();
  }

  @Test
  void anAddressSoarDoesNotKnowAnyMoreRaisesTheAlarm() {
    // Made up: SOAR's list still shows it (kept a minute), the stream no longer knows it.
    soar.onAddresses(
        "GET /addresses",
        "raw:200:{\"ok\":true,\"addresses\":[{\"name\":\"nobody-here\",\"active\":true,"
            + "\"createdBy\":\"integration:modcron\"}]}");
    soar.then(A + "events-404-unknown-name");
    var r = start(host(config("nobody-here"), 2));
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm)
        .isEqualTo(
            "SOAR has no address 'nobody-here' for this integration: this node asks for it again"
                + " by itself. Reset the node to register it again.");
  }

  @Test
  void theCapabilitySwitchedOffIsNamedAndAGroupInBesideGoesOn() {
    soar.onAddresses("GET /addresses", A + "addresses-list");
    soar.then(A + "events-403-bot-outbound-off", A + "events-mixed-group-and-bot-outbound");
    // The 403 answers the first poll of both nodes; the next, for the group alone, the mixed page.
    soar.when =
        q -> "bot.outbound,group.message".equals(q.get("types"))
            ? soar.answered.isEmpty()
            : !soar.answered.isEmpty() && "group.message".equals(q.get("types"));
    var group = startGroupIn(host(new SoarGroupIn.Config("soar", List.of(), false, false), 4));
    var bot = start(host(config("ticket-intake"), 4));
    SoarGroupInTest.await(() -> !bot.host().alarms.isEmpty(), "the alarm");
    assertThat(bot.host().alarms)
        .contains(
            "SOAR has switched off 'Messages to its addresses (events)' for this integration:"
                + " turn it on in Settings › Modcron in SOAR");
    SoarGroupInTest.await(() -> group.host().emitted.size() == 2, "the group's messages");
    assertThat(group.host().alarm).isNull();
    assertThat(bot.host().emitted).isEmpty();
  }

  @Test
  void aPlaceTooOldGoesOnFromNowWithAnAlarmThatSaysMessagesWereMissed() {
    soar.onAddresses("GET /addresses", A + "addresses-list");
    soar.then("events-409-cursor-too-old");
    var r = start(host(config("ticket-intake"), 11));
    awaitScript();
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm).startsWith("Messages were missed");
  }

  // ---- two nodes, one address ----

  @Test
  void aSecondNodeWithTheSameAddressIsNotStartedAndItsAlarmNamesTheFirst() {
    soar.onAddresses("GET /addresses", A + "addresses-list");
    var first = start(host(config("ticket-intake"), 2));
    SoarGroupInTest.await(() -> !soar.polls.isEmpty(), "the first node polling");
    TestHost<SoarIntegrationBotIn.Config> h2 = host(config("ticket-intake"), 2);
    h2.info = new NodeInfo("n7", "Tickets again", "soar-integration-bot-in", "f9", "Helpdesk", "ns1", "Namespace");
    var second = start(h2);
    SoarGroupInTest.await(() -> second.host().alarm != null, "the alarm");
    assertThat(second.host().alarm)
        .isEqualTo(
            "The address 'ticket-intake' is already used by node 'Test node' in flow 'Flow' on"
                + " this server: one address, one node. Choose another address, or remove one of"
                + " the nodes");
    assertThat(first.host().alarm).isNull();
  }

  @Test
  void aNewInstanceOfTheSameNodeTakesTheAddressOverAndTheOldStopLeavesItToIt() {
    soar.onAddresses("GET /addresses", A + "addresses-list");
    var old = start(host(config("ticket-intake"), 2));
    SoarGroupInTest.await(() -> !soar.polls.isEmpty(), "the old instance polling");
    var fresh = start(host(config("ticket-intake"), 2));
    SoarGroupInTest.await(() -> Addresses.used(soar.service()).contains("ticket-intake"), "used");
    old.stop().run();
    running.remove(old);
    assertThat(Addresses.used(soar.service())).containsExactly("ticket-intake");
    TestHost<SoarIntegrationBotIn.Config> h3 = host(config("ticket-intake"), 2);
    h3.info = new NodeInfo("n7", "Other", "soar-integration-bot-in", "f9", "Other flow", "ns1", "Namespace");
    var third = start(h3);
    SoarGroupInTest.await(() -> third.host().alarm != null, "the alarm");
    assertThat(fresh.host().alarm).isNull();
    assertThat(third.host().alarm).contains("is already used by node 'Test node'");
  }

  @Test
  void everyNameAgainstSoarsRuleIsRefusedAtStartWithoutAskingSoar() {
    for (String a : AddressesTest.BAD) {
      var r = start(host(config(a), 0));
      SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm for " + a);
      assertThat(r.host().alarm).as(a).isEqualTo(
          "'" + a + "' is not an address: lowercase words separated by hyphens, at most 40"
              + " characters");
    }
    assertThat(soar.addressCalls).isEmpty();
    assertThat(soar.polls).isEmpty();
  }

  @Test
  void onlyMessagesToTheAddressComeEvenWhenAnotherEventCarriesItsName() {
    // Made up: a page holding an event of another type whose name is the address.
    soar.onAddresses("GET /addresses", A + "addresses-list");
    soar.then(
        "raw:200:{\"ok\":true,\"cursor\":4,\"events\":["
            + "{\"id\":3,\"type\":\"group.message\",\"name\":\"ticket-intake\","
            + "\"group\":\"g-1\",\"text\":\"not for the node\",\"attachments\":[]},"
            + "{\"id\":4,\"type\":\"bot.outbound\",\"name\":\"ticket-intake\","
            + "\"bot\":\"helper-bot\",\"text\":\"for the node\",\"attachments\":[],"
            + "\"messageId\":\"m4\",\"seq\":4,\"at\":\"2026-12-21T10:00:00Z\"}]}");
    var r = start(host(config("ticket-intake"), 2));
    awaitScript();
    assertThat(r.host().emitted).hasSize(1);
    assertThat(payload(r, 0).path("text").asString()).isEqualTo("for the node");
    assertThat(place(r).path("lastId").asLong()).isEqualTo(4);
  }

  @Test
  void aNodeStoppedBeforeItsStartCheckRanDoesNotTakeTheAddress() {
    soar.onAddresses("GET /addresses", A + "addresses-list");
    var h = host(config("ticket-intake"), 0);
    var reader = new SoarIntegrationBotIn().new Reader(h);
    reader.service = soar.service();
    reader.stop();
    assertThat(reader.admit()).isFalse();
    assertThat(Addresses.used(soar.service())).isEmpty();
    assertThat(soar.addressCalls).isEmpty();
  }

  // ---- addresses no running node uses ----

  @Test
  void whenANodeLeavesItsAddressIsNamedAsUnusedAndTheOthersAreNot() {
    soar.onAddresses("GET /addresses", A + "addresses-list");
    var a = start(host(config("ticket-intake"), 2));
    TestHost<SoarIntegrationBotIn.Config> hb = host(config("ops-pager-test"), 2);
    hb.info = new NodeInfo("n2", "Pager", "soar-integration-bot-in", "f2", "Pager flow", "ns1", "Namespace");
    var b = start(hb);
    SoarGroupInTest.await(() -> Addresses.used(soar.service()).size() == 2, "both addresses used");
    SoarGroupInTest.quiet();
    assertThat(a.host().logLines).noneMatch(l -> l.contains("used by no running node"));
    b.stop().run();
    running.remove(b);
    awaitLog(a, "used by no running node");
    assertThat(a.host().logLines)
        .contains("info: " + Addresses.unusedWords(List.of("ops-pager-test")));
  }

  @Test
  void theLogNamesTheAddressesModcronRegisteredThatNoRunningNodeUsesButNotAnAdminsOne() {
    soar.onAddresses(
        "GET /addresses",
        "raw:200:{\"ok\":true,\"addresses\":["
            + "{\"name\":\"ticket-intake\",\"active\":true,\"createdBy\":\"integration:modcron\"},"
            + "{\"name\":\"ops-pager-test\",\"active\":true,\"createdBy\":\"integration:modcron\"},"
            + "{\"name\":\"old-one\",\"active\":false,\"createdBy\":\"integration:modcron\"},"
            + "{\"name\":\"on-call\",\"active\":true,\"createdBy\":\"anna\"}]}");
    var r = start(host(config("ticket-intake"), 2));
    awaitLog(r, "used by no running node");
    assertThat(r.host().logLines)
        .contains(
            "info: Registered by Modcron, used by no running node on this server: ops-pager-test."
                + " Modcron never deactivates an address; a SOAR admin can deactivate one in Settings"
                + " › Modcron in SOAR (bots then get an error when they send to it).");
    assertThat(Addresses.statusWords(Addresses.unusedWords(List.of("ops-pager-test"))))
        .isEqualTo("Registered by Modcron, used by no running node: ops-pager-test");
  }

  // ---- the saved place ----

  @Test
  void aPlaceSavedByTheEarlierPluginIsReadAsItWas() {
    // The shape SOAR plugin 0.7 saves (version 1): read and kept, nothing lost, nothing twice.
    soar.onAddresses("GET /addresses", A + "addresses-list");
    soar.then(A + "events-bot-outbound-names-filter");
    var h = host(config("ticket-intake"), -1);
    h.context(Context.Level.NODE)
        .set(
            EventReader.PLACE_KEY,
            Json.MAPPER.readTree(
                "{\"v\":1,\"soar\":\"" + soar.base() + FakeEvents.API
                    + "\",\"after\":2,\"lastId\":2}"));
    var r = start(h);
    awaitScript();
    assertThat(soar.polls.getFirst()).containsEntry("after", "2");
    assertThat(r.host().emitted).hasSize(1);
    assertThat(place(r).path("v").asInt()).isEqualTo(1);
    assertThat(place(r).path("lastId").asLong()).isEqualTo(4);
  }

  // ---- the draft check ----

  @Test
  void theDraftCheckSaysWhatIsWrong() {
    var n = new SoarIntegrationBotIn();
    var draft = new TestDraft(List.of(Json.MAPPER.readTree("{\"service\":\"soar\",\"address\":\"ticket-intake\"}")));
    assertThat(n.validate(new SoarIntegrationBotIn.Config("soar", "Ticket Intake", null), draft))
        .extracting(com.modcron.node.Problem::field)
        .containsExactly("address");
    assertThat(n.validate(new SoarIntegrationBotIn.Config("soar", "ticket-intake", "x".repeat(301)), draft))
        .extracting(com.modcron.node.Problem::message)
        .containsExactly(
            "Another SOAR Bot In (integration) node with this service uses the address"
                + " 'ticket-intake': only the first to start runs.",
            "The description is at most 300 characters.");
    assertThat(n.validate(new SoarIntegrationBotIn.Config("soar", "pager", null), draft)).isEmpty();
    // The same address with another service is no duplicate; with this one it is a warning.
    assertThat(n.validate(new SoarIntegrationBotIn.Config("soar-test", "ticket-intake", null), draft))
        .isEmpty();
    assertThat(n.validate(new SoarIntegrationBotIn.Config(" soar ", "ticket-intake", null), draft))
        .extracting(com.modcron.node.Problem::severity)
        .containsExactly(com.modcron.node.Severity.WARNING);
    var alone = new TestDraft(List.of());
    for (String a : AddressesTest.GOOD) {
      assertThat(n.validate(new SoarIntegrationBotIn.Config("soar", a, null), alone)).as(a).isEmpty();
    }
    for (String a : AddressesTest.BAD) {
      assertThat(n.validate(new SoarIntegrationBotIn.Config("soar", a, null), draft))
          .as(a)
          .extracting(com.modcron.node.Problem::message)
          .containsExactly(
              "An address is lowercase words separated by hyphens, at most 40 characters,"
                  + " such as ticket-intake.");
    }
    for (String a : java.util.Arrays.asList("", "  ", null)) {
      assertThat(n.validate(new SoarIntegrationBotIn.Config("soar", a, null), draft))
          .extracting(com.modcron.node.Problem::message)
          .containsExactly("Name the address.");
    }
  }

  /** A draft with other nodes of the type and every service known. */
  record TestDraft(List<JsonNode> others) implements com.modcron.node.DraftView {
    public boolean reachableDownstream(String nodeId) {
      return false;
    }

    public boolean reachableUpstream(String nodeId) {
      return false;
    }

    public boolean secretExists(String name) {
      return true;
    }

    public boolean variableExists(String name) {
      return true;
    }

    public boolean outputWired(String output) {
      return true;
    }

    public List<JsonNode> otherConfigs(String type) {
      return others;
    }
  }
}
