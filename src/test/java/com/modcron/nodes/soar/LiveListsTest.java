package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Choice;
import com.modcron.node.Param;
import com.modcron.nodes.soar.FakeSoar.Reply;
import com.modcron.testing.NodeHarness;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * The live lists of the integration nodes' forms (Node API 0.7), asked as a form asks ({@code
 * NodeHarness.options} and {@code params}), against a stand-in SOAR answering the recorded fixtures.
 */
class LiveListsTest {
  FakeSoar soar;
  NodeHarness h;

  @BeforeEach
  void up() throws Exception {
    soar = Recorded.standIn();
    soar.on("GET", Recorded.API + "/bots", Recorded.keyedReply("list-bots"));
    soar.on("GET", Recorded.API + "/groups", Recorded.keyedReply("list-groups"));
  }

  @AfterEach
  void down() {
    if (h != null) {
      h.close();
    }
    soar.close();
  }

  NodeHarness start(Class<?> type, Map<String, Object> config) {
    return start(type, config, Recorded.KEY);
  }

  NodeHarness start(Class<?> type, Map<String, Object> config, String key) {
    Map<String, Object> c = new HashMap<>(config);
    c.put("service", "soar");
    h =
        NodeHarness.of(type)
            .config(c)
            .service("soar", new SoarIntegrationService(soar.base(), key))
            .start();
    return h;
  }

  static List<String> values(List<Choice> choices) {
    return choices.stream().map(Choice::value).toList();
  }

  static List<String> recorded(String fixture, String list) {
    List<String> names = new ArrayList<>();
    Recorded.body(fixture).path(list).forEach(x -> names.add(x.path("name").asString()));
    return names;
  }

  @Test
  void theBotsAreSoarsRecordedBotsWithTeamAndState() {
    start(SoarIntegrationBot.class, Map.of("bot", "demo-bot", "sender", "demo-user", "text", "hi"));
    List<Choice> bots = h.options("bot");
    assertThat(values(bots)).containsExactlyElementsOf(recorded("list-bots", "bots"));
    Choice keeper = bots.getFirst();
    assertThat(keeper.label()).isEqualTo("demo-keeper");
    assertThat(keeper.description()).isEqualTo("team research, stopped");
    Choice bolt = bots.get(1);
    assertThat(bolt.description()).isEqualTo("team platform, running, busy");
    assertThat(bots.get(2).description()).isEqualTo("team research, host offline");
    assertThat(soar.requests("GET", Recorded.API + "/bots").getFirst().headers().get("authorization"))
        .isEqualTo("Bearer " + Recorded.KEY);
  }

  @Test
  void theGroupsAreSoarsRecordedGroupsLogGroupsToo() {
    start(SoarIntegrationGroup.class, Map.of("group", "log-demo-deploys", "sender", "ci", "text", "hi"));
    List<Choice> groups = h.options("group");
    assertThat(values(groups)).containsExactlyElementsOf(recorded("list-groups", "groups"));
    Choice log = groups.stream().filter(g -> g.value().equals("log-demo-deploys")).findFirst().get();
    assertThat(log.description()).isEqualTo("log group, 1 member");
    assertThat(groups.getFirst().description()).isEqualTo("chat group, 3 members");
  }

  @Test
  void membersThatAreTeamsOrAllBotsAreNotCountedAsPeople() throws Exception {
    soar.close();
    soar = Recorded.standIn();
    soar.on(
        "GET",
        Recorded.API + "/groups",
        s ->
            FakeSoar.Reply.ok(
                "{\"ok\":true,\"groups\":["
                    + "{\"name\":\"a\",\"mode\":\"announce\",\"members\":[\"all:bots\"]},"
                    + "{\"name\":\"b\",\"mode\":\"chat\",\"members\":[\"tim\",\"team:ops\",\"x\",\"team:dev\"]},"
                    + "{\"name\":\"c\",\"mode\":\"chat\",\"members\":[]},"
                    + "{\"name\":\"d\",\"mode\":\"chat\",\"members\":[\"tim\"]}]}"));
    start(SoarIntegrationGroup.class, Map.of("group", "a", "sender", "ci", "text", "hi"));
    List<Choice> groups = h.options("group");
    assertThat(groups.get(0).description()).isEqualTo("announce group, all bots");
    assertThat(groups.get(1).description()).isEqualTo("chat group, 2 members, team ops, team dev");
    assertThat(groups.get(2).description()).isEqualTo("chat group, 0 members");
    assertThat(groups.get(3).description()).isEqualTo("chat group, 1 member");
  }

  @Test
  void anEnumKeyOnAParameterIsNotReadSoarSendsNone() {
    ObjectNode p = FakeSoar.J.createObjectNode();
    p.put("name", "x").put("type", "string").put("in", "body");
    p.putArray("enum").add("a").add("b");
    Param param = LiveLists.param(p);
    assertThat(param.type()).isEqualTo("string");
    assertThat(param.enumValues()).isEmpty();
  }

  @Test
  void everyRecordedCapabilityIsOfferedActionsFirstThenReads() {
    start(SoarIntegrationAction.class, Map.of("action", "bot.restart", "bot", "demo-bot"));
    List<Choice> offered = h.options("action");
    List<String> actions = new ArrayList<>();
    List<String> reads = new ArrayList<>();
    for (JsonNode c : Recorded.body("capabilities").path("capabilities")) {
      (c.path("method").asString().equals("GET") ? reads : actions).add(c.path("id").asString());
    }
    List<String> expected = new ArrayList<>(actions);
    expected.addAll(reads);
    assertThat(values(offered)).containsExactlyElementsOf(expected).hasSize(15);
    assertThat(reads)
        .containsExactly("instance.list-bots", "instance.list-groups", "instance.file", "bot.messages");
    for (Choice c : offered) {
      String group = reads.contains(c.value()) ? "Reads › " : "Actions › ";
      assertThat(c.label()).as(c.value()).startsWith(group).endsWith(" (" + c.value() + ")");
    }
    Choice restart = offered.stream().filter(a -> a.value().equals("bot.restart")).findFirst().get();
    assertThat(restart.label()).isEqualTo("Actions › Restart a bot (bot.restart)");
    assertThat(restart.description()).isEqualTo("Stops and starts the bot's process.");
    Choice bots =
        offered.stream().filter(a -> a.value().equals("instance.list-bots")).findFirst().get();
    assertThat(bots.label()).isEqualTo("Reads › List bots (instance.list-bots)");
    assertThat(values(h.options("bot"))).contains("demo-bot");
  }

  @Test
  void aSwitchedOffActionIsNotOffered() throws Exception {
    soar.close();
    soar = Recorded.standIn("capabilities-compact-disabled");
    start(SoarIntegrationAction.class, Map.of("action", "bot.restart", "bot", "demo-bot"));
    assertThat(values(h.options("action"))).hasSize(14).doesNotContain("bot.compact");
  }

  @Test
  void aReadsParametersGoInTheAddressOrTheQuery() {
    start(SoarIntegrationAction.class, Map.of("action", "bot.messages", "bot", "demo-bot"));
    List<Param> ps = h.params("params");
    assertThat(ps.stream().map(Param::name).toList())
        .containsExactly("sender", "after", "limit", "wait", "until");
    assertThat(ps).allSatisfy(p -> assertThat(p.description()).endsWith("(in the query)"));
    h.close();
    start(SoarIntegrationAction.class, Map.of("action", "instance.file"));
    assertThat(h.params("params")).singleElement().satisfies(p -> {
      assertThat(p.name()).isEqualTo("fileId");
      assertThat(p.description()).endsWith("(in the address)");
    });
  }

  @Test
  void theRecordedActionsTakeNoParametersBeyondTheBot() {
    start(SoarIntegrationAction.class, Map.of("action", "bot.restart", "bot", "demo-bot"));
    assertThat(h.params("params")).isEmpty();
    h.close();
    start(SoarIntegrationAction.class, Map.of("action", "instance.pause-all"));
    assertThat(h.params("params")).isEmpty();
  }

  @Test
  void noActionChosenYetHasNoParameters() throws Exception {
    // The form asks with what it has; an empty action is a form not yet filled in.
    assertThat(LiveLists.params(null, "soar", " ")).isEmpty();
  }

  @Test
  void anActionSoarDoesNotOfferHasNoParametersAndSaysWhy() throws Exception {
    soar.close();
    soar = Recorded.standIn("capabilities-compact-disabled");
    start(SoarIntegrationAction.class, Map.of("action", "bot.compact", "bot", "demo-bot"));
    assertThatThrownBy(() -> h.params("params"))
        .hasMessageStartingWith("SOAR does not offer this capability to this integration");
  }

  @Test
  void soarsParameterDescriptionsBecomeFormInputs() {
    // The recorded capability of reading a conversation has every kind SOAR uses today.
    JsonNode messages =
        LiveLists.capability(Recorded.body("capabilities"), "bot.messages").path("params");
    List<Param> ps = new ArrayList<>();
    for (JsonNode p : messages) {
      if (!LiveLists.covered(p)) {
        ps.add(LiveLists.param(p));
      }
    }
    assertThat(ps.stream().map(Param::name)).containsExactly("sender", "after", "limit", "wait", "until");
    Param sender = ps.get(0);
    assertThat(sender.type()).isEqualTo("string");
    assertThat(sender.required()).isTrue();
    assertThat(sender.description()).endsWith("(in the query)");
    Param wait = ps.get(3);
    assertThat(wait.type()).isEqualTo("number");
    assertThat(wait.required()).isFalse();
    assertThat(wait.defaultValue().asInt()).isEqualTo(0);
    JsonNode attachments =
        LiveLists.capability(Recorded.body("capabilities"), "bot.message").path("params").get(3);
    Param a = LiveLists.param(attachments);
    assertThat(a.type()).isEqualTo("string");
    assertThat(a.description()).contains("SOAR's type array, as JSON").endsWith("(in the body)");
  }

  /** A list over 10 MB, the stop every other answer had as released, is refused in words. */
  @Test
  void aListOverTenMegabytesIsRefusedInWordsInTheForm() throws Exception {
    soar.close();
    soar = Recorded.standIn();
    byte[] big = ("{\"ok\":true,\"bots\":[],\"pad\":\"" + "x".repeat(11 << 20) + "\"}")
        .getBytes(java.nio.charset.StandardCharsets.UTF_8);
    soar.on("GET", Recorded.API + "/bots", new Reply(200, big, Map.of("Content-Type", "application/json")));
    start(SoarIntegrationBot.class, Map.of("bot", "demo-bot", "sender", "demo-user", "text", "hi"));
    assertThatThrownBy(() -> h.options("bot")).hasMessageContaining("larger than 10 MB");
  }

  @Test
  void aRefusedKeyIsSaidInWordsInTheForm() {
    String wrong = "mck_ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";
    start(SoarIntegrationBot.class, Map.of("bot", "demo-bot", "sender", "demo-user", "text", "hi"), wrong);
    assertThatThrownBy(() -> h.options("bot"))
        .hasMessage(Integration.KEY_REFUSED + ".")
        .satisfies(e -> assertThat(e.getMessage()).doesNotContain(wrong));
  }

  /** A form's view with this service (null: none of that name), as the server gives it. */
  static com.modcron.node.FormView formWith(SoarIntegrationService s) {
    return new com.modcron.node.FormView() {
      @Override
      public <S extends Record> S service(String name, Class<S> type) {
        return s == null ? null : type.cast(s);
      }

      @Override
      public java.net.http.HttpClient.Builder httpClient() {
        return java.net.http.HttpClient.newBuilder();
      }

      @Override
      public java.net.http.HttpClient.Builder httpClient(com.modcron.node.TlsTrust trust) {
        return java.net.http.HttpClient.newBuilder();
      }

      @Override
      public String accessToken(String serviceName) {
        return null;
      }

      @Override
      public java.time.Instant now() {
        return java.time.Instant.now();
      }

      @Override
      public java.time.ZoneId timeZone() {
        return java.time.ZoneOffset.UTC;
      }
    };
  }

  @Test
  void aServiceThatCannotBeHadIsSaidAsWhatToDoNotAsAMissingKey() {
    // Not saved, or a server service not shared with namespaces: the server gives none.
    assertThatThrownBy(() -> LiveLists.actions(formWith(null), "not-saved"))
        .hasMessage(LiveLists.NO_SERVICE);
    assertThatThrownBy(
            () -> LiveLists.actions(formWith(new SoarIntegrationService(soar.base(), "")), "soar"))
        .hasMessage(LiveLists.NO_KEY);
    assertThatThrownBy(() -> LiveLists.actions(formWith(null), " "))
        .hasMessage("Choose a SOAR integration service first.");
    assertThat(soar.seen).as("nothing asked of SOAR").isEmpty();
  }

  @Test
  void anAddressThatIsNotSoarSaysToCheckTheAddress() throws Exception {
    // Another server on the address: its own 404, not SOAR's {ok:false, error} words.
    soar.close();
    soar = new FakeSoar();
    soar.on(
        "GET",
        Recorded.API + "/capabilities",
        Reply.json(404, "{\"error\":{\"code\":\"not-found\",\"message\":\"No such call\"}}"));
    start(SoarIntegrationAction.class, Map.of("action", "instance.pause-all"));
    assertThatThrownBy(() -> h.options("action"))
        .hasMessage(
            "The SOAR address answered 404 for /api/integrations/v1/capabilities: it is not a SOAR"
                + " with the integration API (1.1 or later). Check the SOAR address in the"
                + " service: the address only, without a path.");
  }

  @Test
  void everyWordOfTheFormIsAWholeSentence() {
    assertThat(LiveLists.sentence("SOAR answered 404: no such bot")).isEqualTo("SOAR answered 404: no such bot.");
    assertThat(LiveLists.sentence("Done.")).isEqualTo("Done.");
    assertThat(LiveLists.sentence(null)).isEmpty();
  }

  @Test
  void soarOutOfReachIsSaidInWordsInTheForm() {
    start(SoarIntegrationGroup.class, Map.of("group", "ops", "sender", "ci", "text", "hi"));
    soar.close();
    assertThatThrownBy(() -> h.options("group"))
        .hasMessageStartingWith("Could not reach SOAR")
        .satisfies(e -> assertThat(e.getMessage()).doesNotContain(Recorded.KEY));
  }

  @Test
  void aWebPageInTheFormIsSaidInWordsWithoutThePage() {
    start(SoarIntegrationBot.class, Map.of("bot", "demo-bot", "sender", "demo-user", "text", "hi"));
    // A proxy in front of SOAR now answers on its port with an error page.
    soar.close();
    try {
      soar = new FakeSoar(java.net.URI.create(soar.base()).getPort());
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    soar.on(
        "GET",
        Recorded.API + "/bots",
        new Reply(
            502,
            "<html><body>MARKER-IN-THE-PAGE</body></html>".getBytes(),
            Map.of("Content-Type", "text/html")));
    assertThatThrownBy(() -> h.options("bot"))
        .hasMessageStartingWith("SOAR's address answered with a web page, not SOAR (HTTP 502")
        .satisfies(e -> assertThat(e.getMessage()).doesNotContain("MARKER"));
  }

  // ------------------------------------------------------- saved configs and the run

  @Test
  void savedConfigsFromTheTextFieldsStillLoadAndWork() {
    String restart = Recorded.API + "/bots/demo-bot/actions/restart";
    soar.on("POST", restart, Recorded.keyedReply("action-restart"));
    // An earlier form saved Parameters as text: empty, or a JSON object as text.
    for (Object saved : new Object[] {"", "{}", "  ", null}) {
      Map<String, Object> c = new HashMap<>(Map.of("action", "bot.restart", "bot", "demo-bot"));
      if (saved != null) {
        c.put("parameters", saved);
      }
      start(SoarIntegrationAction.class, c);
      h.send("{}");
      assertThat(h.next("out").payload()).as("saved " + saved).isEqualTo(Recorded.body("action-restart"));
      h.close();
      h = null;
    }
    assertThat(soar.requests("POST", restart)).hasSize(4);
    assertThat(soar.requests("POST", restart).stream().map(s -> s.bodyBytes().length))
        .containsOnly(0);
  }

  @Test
  void aTypedOrTemplatedBotStillWorks() {
    soar.on("POST", Recorded.API + "/bots/demo-bot/messages", Recorded.keyedReply("bot-message-send"));
    start(SoarIntegrationBot.class, Map.of("bot", "{{payload.to}}", "sender", "demo-user", "text", "hi"));
    h.send("{\"to\": \"demo-bot\"}");
    assertThat(h.next("out").payload().path("seq").asLong()).isEqualTo(63);
  }

  /**
   * A capability as a later SOAR might describe it: the recorded bot.restart with parameters in the
   * query and the body, taken from the recorded descriptions of {@code wait} and {@code text}.
   */
  static String laterCapabilities() {
    ObjectNode answer = ((ObjectNode) Recorded.body("capabilities")).deepCopy();
    JsonNode all = answer.path("capabilities");
    ObjectNode restart = (ObjectNode) LiveLists.capability(answer, "bot.restart");
    ArrayNode params = (ArrayNode) restart.path("params");
    params.add(LiveLists.capability(answer, "bot.message").path("params").get(4).deepCopy()); // wait
    ObjectNode text = (ObjectNode) LiveLists.capability(answer, "bot.message").path("params").get(2).deepCopy();
    text.put("required", false);
    params.add(text); // text, in the body
    assertThat(all.size()).isEqualTo(15);
    return answer.toString();
  }

  @Test
  void eachParameterGoesWhereSoarSays() throws Exception {
    soar.close();
    soar = new FakeSoar();
    soar.on("GET", Recorded.API + "/capabilities", Reply.ok(laterCapabilities()));
    String restart = Recorded.API + "/bots/demo-bot/actions/restart";
    soar.on("POST", restart, Recorded.keyedReply("action-restart"));
    start(
        SoarIntegrationAction.class,
        Map.of(
            "action", "bot.restart",
            "bot", "demo-bot",
            "params", Map.of("wait", 5, "text", "for {{payload.who}}")));
    SoarIntegrationBotTest.awaitLog(h, "capabilities enabled");
    List<Param> ps = h.params("params");
    assertThat(ps.stream().map(Param::name)).containsExactly("wait", "text");
    h.send("{\"who\": \"demo-user\"}");
    h.next("out");
    FakeSoar.Seen post = soar.requests("POST", restart).getFirst();
    assertThat(post.params()).isEqualTo(Map.of("wait", "5"));
    assertThat(post.body().toString()).isEqualTo("{\"text\":\"for demo-user\"}");
  }

  @Test
  void aLegacyTextParameterSoarDoesNotListIsLeftOutWithOneLogLine() {
    // Saved before the form, when SOAR ignored body fields it did not know; the form cannot show
    // the text to clear it, so it must not stop every message.
    String restart = Recorded.API + "/bots/demo-bot/actions/restart";
    soar.on("POST", restart, Recorded.keyedReply("action-restart"));
    start(
        SoarIntegrationAction.class,
        Map.of("action", "bot.restart", "bot", "demo-bot", "parameters", "{\"note\": 1}"));
    SoarIntegrationBotTest.awaitLog(h, "capabilities enabled");
    h.send("{}");
    h.send("{}");
    assertThat(h.next("out").payload()).isEqualTo(Recorded.body("action-restart"));
    assertThat(h.next("out").payload()).isEqualTo(Recorded.body("action-restart"));
    assertThat(soar.requests("POST", restart)).hasSize(2);
    assertThat(soar.requests("POST", restart).getFirst().bodyBytes()).isEmpty();
    assertThat(h.log().stream().filter(l -> l.startsWith("Left out of every call: note")))
        .hasSize(1);
  }

  @Test
  void aFormParameterSoarDoesNotListIsStillRefusedThoughLegacyTextHasIt() {
    String restart = Recorded.API + "/bots/demo-bot/actions/restart";
    soar.on("POST", restart, Recorded.keyedReply("action-restart"));
    start(
        SoarIntegrationAction.class,
        Map.of(
            "action", "bot.restart", "bot", "demo-bot",
            "parameters", "{\"force\": false}", "params", Map.of("force", true)));
    SoarIntegrationBotTest.awaitLog(h, "capabilities enabled");
    h.send("{}");
    assertThat(h.nextError().error().what())
        .isEqualTo("The action bot.restart has no parameter force (SOAR lists none)");
    assertThat(soar.requests("POST", restart)).isEmpty();
  }

  @Test
  void aParameterSoarDoesNotListIsRefusedBeforeSending() {
    String restart = Recorded.API + "/bots/demo-bot/actions/restart";
    soar.on("POST", restart, Recorded.keyedReply("action-restart"));
    start(
        SoarIntegrationAction.class,
        Map.of("action", "bot.restart", "bot", "demo-bot", "params", Map.of("force", true)));
    SoarIntegrationBotTest.awaitLog(h, "capabilities enabled");
    h.send("{}");
    assertThat(h.nextError().error().what())
        .isEqualTo("The action bot.restart has no parameter force (SOAR lists none)");
    assertThat(soar.requests("POST", restart)).isEmpty();
  }
}
