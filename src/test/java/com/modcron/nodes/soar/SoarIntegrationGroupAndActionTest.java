package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.NodeTypeInfo;
import com.modcron.node.Message;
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

/**
 * SOAR Group and SOAR Action in a real engine against a stand-in SOAR answering SOAR's recorded
 * fixtures; the node's request is checked against the recorded request.
 */
class SoarIntegrationGroupAndActionTest {
  static final String PAUSE = Recorded.API + "/instance/actions/pause-all";

  FakeSoar soar;
  NodeHarness h;

  @BeforeEach
  void up() throws Exception {
    soar = Recorded.standIn();
  }

  @AfterEach
  void down() {
    if (h != null) {
      h.close();
    }
    soar.close();
  }

  NodeHarness start(Class<?> type, Map<String, Object> config, boolean simulating) {
    Map<String, Object> c = new HashMap<>(config);
    c.put("service", "soar");
    h =
        NodeHarness.of(type)
            .config(c)
            .service("soar", new SoarIntegrationService(soar.base(), Recorded.KEY))
            .simulating(simulating)
            .start();
    return h;
  }

  void keyNowhere(Message m) {
    assertThat(String.join("\n", h.log())).doesNotContain(Recorded.KEY);
    assertThat(m.toString()).doesNotContain(Recorded.KEY);
  }

  // ------------------------------------------------------------------ SOAR Group

  /** The group node's config and message that send what the fixture's request sent. */
  static Map<String, Object> groupFor(String fixture) {
    JsonNode r = Recorded.fixture(fixture).path("request");
    String group = r.path("path").asString().replaceAll(".*/groups/([^/]+)/messages", "$1");
    return Map.of(
        "group", group, "sender", "{{payload.sender}}", "text", "{{payload.text}}");
  }

  static String inFor(String fixture) {
    return Recorded.fixture(fixture).path("request").path("body").toString();
  }

  static String pathOf(String fixture) {
    return Recorded.fixture(fixture).path("request").path("path").asString();
  }

  @Test
  void aChatGroupMessageIsTheRecordedPost() {
    groupSend("group-message-chat", 67);
  }

  @Test
  void aLogGroupMessageIsTheRecordedPost() {
    groupSend("group-message-log", 68);
  }

  void groupSend(String fixture, long seq) {
    String path = pathOf(fixture);
    soar.on("POST", path, Recorded.keyedReply(fixture));
    start(SoarIntegrationGroup.class, groupFor(fixture), false);
    h.send(inFor(fixture));
    JsonNode out = h.next("out").payload();
    assertThat(out.path("messageId").asString()).isEqualTo("m" + seq);
    assertThat(out.path("seq").asLong()).isEqualTo(seq);
    List<FakeSoar.Seen> posts = soar.requests("POST", path);
    assertThat(posts).hasSize(1);
    assertThat(posts.getFirst().body())
        .isEqualTo(Recorded.fixture(fixture).path("request").path("body"));
    assertThat(posts.getFirst().query()).isNull();
  }

  @Test
  void aQueuedGroupMessageSaysSoAndRoughlyWhen() {
    String path = pathOf("group-message-queued");
    soar.on("POST", path, Recorded.keyedReply("group-message-queued"));
    start(SoarIntegrationGroup.class, groupFor("group-message-queued"), false);
    h.send(inFor("group-message-queued"));
    JsonNode out = h.next("out").payload();
    assertThat(soar.requests("POST", path).getFirst().body())
        .isEqualTo(Recorded.fixture("group-message-queued").path("request").path("body"));
    assertThat(out.path("queued").asBoolean()).isTrue();
    assertThat(out.path("delaySeconds").asLong()).isEqualTo(58);
    assertThat(out.path("messageId").isNull()).isTrue();
    assertThat(out.path("seq").isNull()).isTrue();
    assertThat(out.path("note").asString())
        .isEqualTo("SOAR queued the post for the group's rate limit; it goes out in about 58 s");
  }

  @Test
  void aSenderSoarWontLetPostIsSaidInWordsNotAsASwitchedOffCapability() {
    for (String fixture : List.of("403-group-sender-not-member", "403-group-announce-bot-sender")) {
      String path = pathOf(fixture);
      String group = path.replaceAll(".*/groups/([^/]+)/messages", "$1");
      soar.on("POST", path, Recorded.keyedReply(fixture));
      start(SoarIntegrationGroup.class, groupFor(fixture), false);
      SoarIntegrationBotTest.awaitLog(h, "capabilities enabled");
      h.send(inFor(fixture));
      String what = h.nextError().error().what();
      assertThat(what).as(fixture).startsWith("SOAR won't let 'demo-bot' post in '" + group + "': ");
      assertThat(what).as(fixture).doesNotContain("switched off");
      assertThat(h.alarm()).as(fixture + ": about this message, not the node").isNull();
      h.close();
      h = null;
    }
  }

  @Test
  void theFilesAGroupPostSentLeaveTheMessageAndAreNamedInTheResult() {
    String path = pathOf("group-message-log");
    soar.on("POST", path, Recorded.keyedReply("group-message-log"));
    Map<String, Object> c = new HashMap<>(groupFor("group-message-log"));
    c.put("attachments", List.of("*"));
    start(SoarIntegrationGroup.class, c, false);
    h.send(h.message(inFor("group-message-log")).withAttachment("log.txt", "text/plain", "ok".getBytes()));
    Message out = h.next("out");
    assertThat(out.attachments()).isEmpty();
    assertThat(out.payload().path("sentAttachments").get(0).path("name").asString())
        .isEqualTo("log.txt");
    assertThat(soar.requests("POST", path).getFirst().body().path("attachments")).hasSize(1);
  }

  @Test
  void aGroupMessageIsNeverSentAgainAfterALostConnection() {
    String path = pathOf("group-message-log");
    soar.on("POST", path, Reply.drop());
    start(SoarIntegrationGroup.class, groupFor("group-message-log"), false);
    h.send(inFor("group-message-log"));
    Message e = h.nextError();
    assertThat(e.error().what()).contains("may or may not have been carried out");
    assertThat(soar.requests("POST", path)).hasSize(1);
    keyNowhere(e);
  }

  @Test
  void aGroupMessageWithARefusedKeyIsSaidInWords() {
    String path = pathOf("group-message-log");
    soar.on("POST", path, Recorded.reply("401-wrong-key"));
    start(SoarIntegrationGroup.class, groupFor("group-message-log"), false);
    h.send(inFor("group-message-log"));
    assertThat(h.nextError().error().what()).isEqualTo(Integration.KEY_REFUSED);
  }

  @Test
  void aSimulatedGroupMessageSendsNothing() {
    String path = pathOf("group-message-log");
    soar.on("POST", path, Recorded.keyedReply("group-message-log"));
    start(SoarIntegrationGroup.class, groupFor("group-message-log"), true);
    h.send(inFor("group-message-log"));
    JsonNode out = h.next("out").payload();
    assertThat(soar.requests("POST", path)).isEmpty();
    assertThat(out.path("request").path("path").asString()).isEqualTo(path);
    assertThat(out.path("request").path("body").path("text").asString())
        .isEqualTo("deploy finished");
  }

  // ------------------------------------------------------------------ SOAR Action

  @Test
  void aBotActionIsTheRecordedPost() {
    for (String action : List.of("restart", "compact")) {
      String fixture = "action-" + action;
      String path = pathOf(fixture);
      soar.on("POST", path, Recorded.keyedReply(fixture));
      start(SoarIntegrationAction.class, Map.of("action", "bot." + action, "bot", "demo-bot"), false);
      h.send("{}");
      JsonNode out = h.next("out").payload();
      assertThat(out).isEqualTo(Recorded.body(fixture));
      List<FakeSoar.Seen> posts = soar.requests("POST", path);
      assertThat(posts).hasSize(1);
      assertThat(posts.getFirst().bodyBytes()).as("no parameters: no body").isEmpty();
      assertThat(posts.getFirst().headers().get("authorization")).isEqualTo("Bearer " + Recorded.KEY);
      h.close();
      h = null;
    }
  }

  @Test
  void pauseAllAndResumeAllAreTheRecordedPosts() {
    for (String action : List.of("pause-all", "resume-all")) {
      String fixture = "instance-" + action;
      String path = pathOf(fixture);
      soar.on("POST", path, Recorded.keyedReply(fixture));
      start(SoarIntegrationAction.class, Map.of("action", "instance." + action), false);
      h.send("{}");
      assertThat(h.next("out").payload()).isEqualTo(Recorded.body(fixture));
      assertThat(soar.requests("POST", path)).hasSize(1);
      assertThat(soar.requests("POST", path).getFirst().bodyBytes()).isEmpty();
      h.close();
      h = null;
    }
  }

  @Test
  void aBotThatIsNotOnlineIsSoarsOwnWords() {
    String path = pathOf("action-compact-bot-not-online");
    soar.on("POST", path, Recorded.keyedReply("action-compact-bot-not-online"));
    start(SoarIntegrationAction.class, Map.of("action", "bot.compact", "bot", "demo-keeper"), false);
    h.send("{}");
    assertThat(h.nextError().error().what()).startsWith("SOAR answered 409: ");
    assertThat(soar.requests("POST", path)).hasSize(1);
  }

  @Test
  void anActionIsNeverSentAgainAfterA5xx() {
    String path = pathOf("action-restart");
    soar.on("POST", path, Reply.json(502, "<html>bad gateway</html>")); // a gateway's, not SOAR's
    start(SoarIntegrationAction.class, Map.of("action", "bot.restart", "bot", "demo-bot"), false);
    h.send("{}");
    Message e = h.nextError();
    assertThat(e.error().what()).contains("may or may not have been carried out");
    assertThat(soar.requests("POST", path)).hasSize(1);
    keyNowhere(e);
  }

  @Test
  void aSwitchedOffActionIsNamedAtStartAndWhenCalled() throws Exception {
    soar.close();
    soar = Recorded.standIn("capabilities-compact-disabled");
    String path = pathOf("403-capability-disabled");
    soar.on("POST", path, Recorded.keyedReply("403-capability-disabled"));
    start(SoarIntegrationAction.class, Map.of("action", "bot.compact", "bot", "demo-bot"), false);
    String words =
        "SOAR has switched off 'Compact the context' for this integration: turn it on in SOAR →"
            + " Settings → Modcron";
    assertThat(h.awaitAlarm().text()).isEqualTo(words);
    assertThat(h.log()).contains("SOAR 1.1.0: 14 capabilities enabled for this integration");
    h.send("{}");
    Message e = h.nextError();
    assertThat(e.error().what()).isEqualTo(words);
    assertThat(soar.requests("POST", path)).hasSize(1);
    keyNowhere(e);
  }

  @Test
  void anEnabledActionRaisesNoAlarmAtStart() {
    start(SoarIntegrationAction.class, Map.of("action", "bot.compact", "bot", "demo-bot"), false);
    SoarIntegrationBotTest.awaitLog(h, "15 capabilities enabled");
    assertThat(h.alarm()).isNull();
  }

  @Test
  void anActionSoarDoesNotListRaisesTheAlarmAtStart() {
    start(SoarIntegrationAction.class, Map.of("action", "instance.dance"), false);
    assertThat(h.awaitAlarm().text())
        .isEqualTo(
            "SOAR has switched off 'instance.dance' for this integration: turn it on in SOAR →"
                + " Settings → Modcron");
  }

  @Test
  void aSimulatedActionDoesNothingAndShowsWhatItWouldCall() {
    String path = pathOf("action-restart");
    soar.on("POST", path, Recorded.keyedReply("action-restart"));
    start(SoarIntegrationAction.class, Map.of("action", "bot.restart", "bot", "demo-bot"), true);
    h.send("{}");
    JsonNode out = h.next("out").payload();
    assertThat(soar.requests("POST", path)).isEmpty();
    assertThat(out.path("simulated").asBoolean()).isTrue();
    assertThat(out.path("request").path("path").asString()).isEqualTo(path);
    assertThat(out.path("note").asString()).contains("restart a bot");
  }

  @Test
  void aSimulatedInstanceActionNeedsNoBot() {
    start(SoarIntegrationAction.class, Map.of("action", "instance.pause-all"), true);
    h.send("{}");
    assertThat(h.next("out").payload().path("request").path("path").asString()).isEqualTo(PAUSE);
    assertThat(soar.requests("POST", PAUSE)).isEmpty();
  }

  @Test
  void parametersMustBeAJsonObject() {
    start(
        SoarIntegrationAction.class,
        Map.of("action", "instance.pause-all", "parameters", "[1]"),
        false);
    h.send("{}");
    assertThat(h.nextError().error().what()).isEqualTo("Parameters must be a JSON object");
  }

  // ------------------------------------------------------------------ suggestions

  @Test
  void theActionSuggestionsAndHelpAreSoarsRecordedActions() {
    List<String> ids = new ArrayList<>();
    List<JsonNode> actions = new ArrayList<>();
    for (JsonNode c : Recorded.json("capabilities.json").path("capabilities")) {
      if (c.path("method").asString().equals("POST") && c.path("path").asString().contains("/actions/")) {
        ids.add(c.path("id").asString());
        actions.add(c);
      }
    }
    assertThat(ids).hasSize(9);
    Engine engine =
        Engine.builder().classPathNodeTypes(false).nodeTypes(SoarIntegrationAction.class).build();
    engine.start();
    NodeTypeInfo t;
    try {
      t = engine.monitor().nodeTypes().getFirst();
    } finally {
      engine.shutdown(java.time.Duration.ZERO);
    }
    var action = t.fields().stream().filter(f -> f.name().equals("action")).findFirst().get();
    // Live from SOAR (LiveListsTest); the static list is what the form shows when SOAR cannot be
    // asked.
    assertThat(action.kind()).isEqualTo("select");
    assertThat(action.options()).containsExactlyElementsOf(ids);
    for (JsonNode c : actions) {
      String d = c.path("description").asString();
      String said = Character.toLowerCase(d.charAt(0)) + d.substring(1, d.length() - 1);
      assertThat(t.description())
          .as(c.path("id").asString())
          .contains(c.path("id").asString() + " (" + c.path("title").asString() + ": " + said + ")");
    }
    assertThat(t.description()).contains("act on SOAR immediately");
    var bot = t.fields().stream().filter(f -> f.name().equals("bot")).findFirst().get();
    assertThat(bot.showWhen())
        .isEqualTo("action=" + String.join("|", ids.stream().filter(i -> i.startsWith("bot.")).toList()));
  }
}
