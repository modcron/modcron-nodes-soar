package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.nodes.soar.FakeSoar.Reply;
import com.modcron.testing.NodeHarness;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * SOAR Bot (integration)'s Answer as, in a real engine against a stand-in SOAR answering the
 * recorded files of {@code addresses/}: the answer goes under the address when SOAR lists it as
 * this integration's and active; else nothing is sent and the error says why.
 */
class SoarIntegrationBotAnswerAsTest {
  static final String API = Recorded.API;
  static final String MESSAGES = API + "/bots/helper-bot/messages";

  FakeSoar soar;
  NodeHarness h;

  /** SOAR's answer in a recording of {@code addresses/}: its status and body. */
  static Reply recorded(String name) {
    JsonNode r = Recorded.json("addresses/" + name + ".json").path("response");
    return new Reply(
        r.path("status").asInt(),
        FakeSoar.J.writeValueAsBytes(r.path("body")),
        Map.of("Content-Type", "application/json"));
  }

  static Reply raw(int status, String json) {
    return Reply.json(status, json);
  }

  @BeforeEach
  void up() throws Exception {
    Integration.Shared.forget();
    Addresses.forget();
    soar = new FakeSoar();
    soar.on("GET", API + "/capabilities", recorded("capabilities"));
  }

  @AfterEach
  void down() {
    if (h != null) {
      h.close();
    }
    soar.close();
    assertThat(soar.requests("DELETE|PATCH", API + "/addresses.*")).isEmpty();
  }

  NodeHarness start(Map<String, Object> extra) {
    Map<String, Object> config = new HashMap<>();
    config.put("service", "soar");
    config.put("bot", "{{payload.bot}}");
    config.put("answerAs", "{{payload.address}}");
    config.put("text", "Ticket T-1042 opened: printer floor 2, toner.");
    config.putAll(extra);
    h =
        NodeHarness.of(SoarIntegrationBot.class)
            .config(config)
            .service("soar", new SoarIntegrationService(soar.base(), Recorded.KEY))
            .start();
    return h;
  }

  static final String IN = "{\"address\": \"ticket-intake\", \"bot\": \"helper-bot\"}";

  @Test
  void theAnswerGoesUnderTheAddressWhenSoarListsItAsOursAndActive() {
    soar.on("GET", API + "/addresses", recorded("addresses-list"));
    soar.on("POST", MESSAGES, recorded("answer-bot-message-sender-address"));
    start(Map.of());
    h.send(IN);
    JsonNode out = h.next("out").payload();
    var posts = soar.requests("POST", MESSAGES);
    assertThat(posts).hasSize(1);
    assertThat(posts.getFirst().body().path("sender").asString()).isEqualTo("ticket-intake");
    assertThat(out.path("messageId").asString()).isEqualTo("m8");
  }

  @Test
  void anAddressThatIsNotOursSendsNothingAndSaysWhy() {
    soar.on("GET", API + "/addresses", recorded("addresses-list-empty"));
    soar.on("POST", MESSAGES, recorded("answer-bot-message-sender-address"));
    start(Map.of());
    h.send(IN);
    var err = h.nextError();
    assertThat(err.error().what())
        .startsWith("Not sent: 'ticket-intake' (Answer as) is not one of this integration's"
            + " addresses in SOAR");
    assertThat(soar.requests("POST", MESSAGES)).isEmpty();
    // Asked again once before the refusal, as the kept list may be from before a node registered it.
    assertThat(soar.requests("GET", API + "/addresses")).hasSize(2);
  }

  @Test
  void aDeactivatedAddressSendsNothingAndSaysWhoCanSwitchItOn() {
    soar.on(
        "GET",
        API + "/addresses",
        raw(200, "{\"ok\":true,\"addresses\":[{\"name\":\"ticket-intake\",\"active\":false,"
            + "\"createdBy\":\"integration:modcron\"}]}"));
    soar.on("POST", MESSAGES, recorded("answer-bot-message-sender-address"));
    start(Map.of());
    h.send(IN);
    var err = h.nextError();
    assertThat(err.error().what())
        .startsWith("Not sent: the address 'ticket-intake' (Answer as) is deactivated in SOAR");
    assertThat(soar.requests("POST", MESSAGES)).isEmpty();
  }

  @Test
  void withManageOffTheStreamTellsAndSoarsRefusalOfADeactivatedOneIsSaidOnce() {
    soar = restart("capabilities-addresses-manage-off");
    soar.on("GET", API + "/addresses", recorded("addresses-403-manage-off"));
    soar.on("GET", API + "/events", recorded("events-names-deactivated-still-own"));
    soar.on("POST", API + "/bots/triage-bot/messages", recorded("answer-409-deactivated"));
    start(Map.of());
    h.send("{\"address\": \"ops-pager-test\", \"bot\": \"triage-bot\"}");
    var err = h.nextError();
    assertThat(err.error().what()).contains("address 'ops-pager-test' is deactivated");
    assertThat(soar.requests("GET", API + "/addresses")).isEmpty();
    assertThat(soar.requests("GET", API + "/events").getFirst().query())
        .isEqualTo("types=bot.outbound&names=ops-pager-test&wait=0");
    assertThat(soar.requests("POST", API + "/bots/triage-bot/messages")).hasSize(1);
  }

  @Test
  void withManageOffAnAddressTheStreamDoesNotKnowSendsNothing() {
    soar = restart("capabilities-addresses-manage-off");
    soar.on("GET", API + "/events", recorded("events-404-other-integrations-name"));
    soar.on("POST", MESSAGES, recorded("answer-409-other-integrations-address"));
    start(Map.of());
    h.send(IN);
    var err = h.nextError();
    assertThat(err.error().what()).startsWith("Not sent: 'ticket-intake' (Answer as) is not one of");
    assertThat(soar.requests("POST", MESSAGES)).isEmpty();
  }

  @Test
  void aNameAgainstSoarsRuleSendsNothingAndAsksSoarNothing() {
    soar.on("GET", API + "/addresses", recorded("addresses-list"));
    soar.on("POST", MESSAGES, recorded("answer-bot-message-sender-address"));
    start(Map.of());
    for (String a : AddressesTest.BAD) {
      h.send("{\"address\": \"" + a + "\", \"bot\": \"helper-bot\"}");
      assertThat(h.nextError().error().what())
          .as(a)
          .isEqualTo(
              "Not sent: '" + a + "' (Answer as) is not an address: lowercase words separated by"
                  + " hyphens, at most 40 characters");
    }
    assertThat(soar.requests("GET", API + "/addresses")).isEmpty();
    assertThat(soar.requests("POST", MESSAGES)).isEmpty();
  }

  @Test
  void aNameWithinSoarsRuleIsCheckedInSoarsList() {
    soar.on("GET", API + "/addresses", recorded("addresses-list-empty"));
    soar.on("POST", MESSAGES, recorded("answer-bot-message-sender-address"));
    start(Map.of());
    for (String a : AddressesTest.GOOD) {
      h.send("{\"address\": \"" + a + "\", \"bot\": \"helper-bot\"}");
      assertThat(h.nextError().error().what())
          .as(a)
          .startsWith("Not sent: '" + a + "' (Answer as) is not one of this integration's");
    }
    assertThat(soar.requests("POST", MESSAGES)).isEmpty();
  }

  @Test
  void withSoarsListOutOfReachTheMessageIsStillSentAndSoarsAnswerCounts() {
    soar.on("GET", API + "/addresses", raw(500, "{\"ok\":false,\"error\":\"database locked\"}"));
    soar.on("POST", MESSAGES, recorded("answer-bot-message-sender-address"));
    start(Map.of());
    h.send(IN);
    h.next("out");
    assertThat(soar.requests("GET", API + "/addresses")).hasSize(1);
    assertThat(soar.requests("POST", MESSAGES)).hasSize(1);
    assertThat(soar.requests("POST", MESSAGES).getFirst().body().path("sender").asString())
        .isEqualTo("ticket-intake");
  }

  @Test
  void withTheStreamOutOfReachForTheProbeTheMessageIsStillSent() {
    soar = restart("capabilities-addresses-manage-off");
    soar.on("GET", API + "/events", raw(500, "{\"ok\":false,\"error\":\"database locked\"}"));
    soar.on("POST", MESSAGES, recorded("answer-bot-message-sender-address"));
    start(Map.of());
    h.send(IN);
    h.next("out");
    assertThat(soar.requests("GET", API + "/events")).hasSize(1);
    assertThat(soar.requests("POST", MESSAGES)).hasSize(1);
  }

  @Test
  void aBrokenTemplateInAnswerAsIsSaidInTheDraftCheck() {
    var n = new SoarIntegrationBot();
    var draft = new SoarIntegrationBotInRecordedTest.TestDraft(java.util.List.of());
    for (String a : java.util.List.of("{{", "{{}}")) {
      var c =
          new SoarIntegrationBot.Config(
              "soar", "b", null, a, "hi", null, 0, null, false, false, null, "payload");
      assertThat(n.validate(c, draft))
          .as(a)
          .extracting(com.modcron.node.Problem::field)
          .containsExactly("answerAs");
    }
  }

  @Test
  void withTheListReadableUnderEventsItIsReadWithoutManage() {
    soar = restart("capabilities-addresses-read-under-events");
    soar.on("GET", API + "/addresses", recorded("addresses-list"));
    soar.on("POST", MESSAGES, recorded("answer-bot-message-sender-address"));
    start(Map.of());
    h.send(IN);
    h.next("out");
    assertThat(soar.requests("GET", API + "/events")).isEmpty();
    assertThat(soar.requests("GET", API + "/addresses")).hasSize(1);
  }

  @Test
  void anotherIntegrationsAddressRefusedBySoarIsSentOnceAndSaidInSoarsWords() {
    // SOAR's list (kept a minute) still showed it: SOAR's own 409 is the refusal.
    soar.on("GET", API + "/addresses", recorded("addresses-list"));
    soar.on("POST", MESSAGES, recorded("answer-409-other-integrations-address"));
    start(Map.of());
    h.send(IN);
    var err = h.nextError();
    assertThat(err.error().what()).contains("another integration's address");
    assertThat(soar.requests("POST", MESSAGES)).hasSize(1);
  }

  @Test
  void emptyAnswerAsSendsAsTheSenderAsBefore() {
    soar.on("POST", MESSAGES, recorded("answer-bot-message-sender-address"));
    start(Map.of("answerAs", "", "sender", "demo-user"));
    h.send(IN);
    h.next("out");
    assertThat(soar.requests("GET", API + "/addresses")).isEmpty();
    assertThat(soar.requests("POST", MESSAGES).getFirst().body().path("sender").asString())
        .isEqualTo("demo-user");
  }

  @Test
  void theDraftCheckWantsASenderOrAnAddress() {
    var n = new SoarIntegrationBot();
    var draft = new SoarIntegrationBotInRecordedTest.TestDraft(java.util.List.of());
    var none =
        new SoarIntegrationBot.Config(
            "soar", "b", null, null, "hi", null, 0, null, false, false, null, "payload");
    assertThat(n.validate(none, draft))
        .extracting(com.modcron.node.Problem::message)
        .contains("Name the sender, or set Answer as.");
    var bad =
        new SoarIntegrationBot.Config(
            "soar", "b", null, "Ticket Intake", "hi", null, 0, null, false, false, null, "payload");
    assertThat(n.validate(bad, draft))
        .extracting(com.modcron.node.Problem::field)
        .containsExactly("answerAs");
    var good =
        new SoarIntegrationBot.Config(
            "soar", "b", null, "{{payload.address}}", "hi", null, 0, null, false, false, null,
            "payload");
    assertThat(n.validate(good, draft)).isEmpty();
    for (String a : AddressesTest.GOOD) {
      var c =
          new SoarIntegrationBot.Config(
              "soar", "b", null, a, "hi", null, 0, null, false, false, null, "payload");
      assertThat(n.validate(c, draft)).as(a).isEmpty();
    }
    for (String a : AddressesTest.BAD) {
      var c =
          new SoarIntegrationBot.Config(
              "soar", "b", null, a, "hi", null, 0, null, false, false, null, "payload");
      assertThat(n.validate(c, draft))
          .as(a)
          .extracting(com.modcron.node.Problem::field)
          .containsExactly("answerAs");
    }
  }

  private FakeSoar restart(String capabilities) {
    soar.close();
    Integration.Shared.forget();
    try {
      FakeSoar s = new FakeSoar();
      s.on("GET", API + "/capabilities", recorded(capabilities));
      return s;
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }
}
