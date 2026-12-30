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
    noGuessedPaths();
  }

  /**
   * Every call the nodes made is one SOAR lists: its method and a path of SOAR's with each
   * {placeholder} filled. A test that gives its own list of capabilities names its own paths.
   */
  void noGuessedPaths() {
    List<String> allowed = new ArrayList<>(List.of("GET " + Recorded.API + "/capabilities"));
    for (JsonNode c : Recorded.json("capabilities.json").path("capabilities")) {
      allowed.add(
          c.path("method").asString()
              + " "
              + Recorded.API
              + c.path("path").asString().replaceAll("\\{[a-zA-Z]+}", "[^/]+"));
    }
    allowed.add("DELETE " + Recorded.API + "/somewhere/[^/]+/memory");
    for (FakeSoar.Seen r : soar.seen) {
      String call = r.method() + " " + r.path();
      assertThat(allowed.stream().anyMatch(call::matches)).as("a call SOAR lists: " + call).isTrue();
    }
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
      assertThat(what).as(fixture).startsWith("SOAR will not let 'demo-bot' post in '" + group + "': ");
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
  void aSwitchedOffActionIsNamedAtStartAndRefusedWithoutSending() throws Exception {
    soar.close();
    soar = Recorded.standIn("capabilities-compact-disabled");
    String path = pathOf("403-capability-disabled");
    soar.on("POST", path, Recorded.keyedReply("403-capability-disabled"));
    start(SoarIntegrationAction.class, Map.of("action", "bot.compact", "bot", "demo-bot"), false);
    String words =
        "SOAR does not offer 'Compact the context' (bot.compact) to this integration: it is not in"
            + " SOAR's list of capabilities (switched off in Settings › Modcron in SOAR, or this"
            + " SOAR has no such capability)";
    assertThat(h.awaitAlarm().text()).isEqualTo(words);
    assertThat(h.log()).contains("SOAR 1.1.0: 14 capabilities enabled for this integration");
    h.send("{}");
    Message e = h.nextError();
    assertThat(e.error().what()).isEqualTo(words + ". Nothing was sent.");
    assertThat(soar.requests("POST", ".*")).isEmpty();
    keyNowhere(e);
  }

  @Test
  void anEnabledActionRaisesNoAlarmAtStart() {
    start(SoarIntegrationAction.class, Map.of("action", "bot.compact", "bot", "demo-bot"), false);
    SoarIntegrationBotTest.awaitLog(h, "15 capabilities enabled");
    assertThat(h.alarm()).isNull();
  }

  @Test
  void anIdSoarDoesNotListIsRefusedByNameAtStartAndPerMessage() {
    start(SoarIntegrationAction.class, Map.of("action", "instance.dance"), false);
    String words =
        "SOAR does not offer 'instance.dance' to this integration: it is not in SOAR's list of"
            + " capabilities (switched off in Settings › Modcron in SOAR, or this SOAR has no such"
            + " capability)";
    assertThat(h.awaitAlarm().text()).isEqualTo(words);
    h.send("{}");
    assertThat(h.nextError().error().what()).isEqualTo(words + ". Nothing was sent.");
    assertThat(soar.seen).allSatisfy(r -> assertThat(r.path()).isEqualTo(Recorded.API + "/capabilities"));
  }

  // ------------------------------------------------------------------ SOAR Action: reads

  @Test
  void listBotsIsAGetOfBotsAndTheListIsTheResult() {
    soar.on("GET", Recorded.API + "/bots", Recorded.keyedReply("list-bots"));
    start(SoarIntegrationAction.class, Map.of("action", "instance.list-bots"), false);
    h.send("{}");
    JsonNode out = h.next("out").payload();
    assertThat(out).isEqualTo(Recorded.body("list-bots"));
    assertThat(out.path("bots").size()).isEqualTo(9);
    List<FakeSoar.Seen> gets = soar.requests("GET", Recorded.API + "/bots");
    assertThat(gets).hasSize(1);
    assertThat(gets.getFirst().query()).isNull();
    assertThat(gets.getFirst().bodyBytes()).isEmpty();
    // What 0.5.1 sent for it, and got 404 for: never again.
    assertThat(soar.requests("POST", ".*")).isEmpty();
    assertThat(soar.requests(".*", ".*/instance/actions/list-bots")).isEmpty();
    assertThat(h.alarm()).isNull();
  }

  @Test
  void aReadOverItsCapIsRefusedInWordsThatNameASmallerPage() {
    String path = Recorded.API + "/bots/demo-bot/messages";
    soar.on("GET", path, r -> overTheCap());
    Map<String, Object> c = new HashMap<>();
    c.put("action", "bot.messages");
    c.put("bot", "demo-bot");
    c.put("params", Map.of("sender", "demo-user", "limit", 500));
    start(SoarIntegrationAction.class, c, false);
    h.send("{}");
    assertThat(h.nextError().error().what())
        .isEqualTo(
            "The answer from SOAR is larger than 2 MB, the most this node reads. Ask for fewer:"
                + " set a smaller limit in Parameters.");
  }

  @Test
  void aReadWithNoPageOverItsCapSaysSOAROffersNone() {
    soar.on("GET", Recorded.API + "/bots", r -> overTheCap());
    start(SoarIntegrationAction.class, Map.of("action", "instance.list-bots"), false);
    h.send("{}");
    assertThat(h.nextError().error().what())
        .isEqualTo(
            "The answer from SOAR is larger than 2 MB, the most this node reads. SOAR offers no"
                + " smaller page for this read.");
  }

  @Test
  void aReadThatFailsForAnotherReasonSaysItsOwnWordsWithoutTheAdvice() {
    String path = Recorded.API + "/bots/demo-bot/messages";
    soar.on("GET", path, Reply.json(404, "{\"ok\":false,\"error\":\"no such bot\"}"));
    Map<String, Object> c = new HashMap<>();
    c.put("action", "bot.messages");
    c.put("bot", "demo-bot");
    c.put("params", Map.of("sender", "demo-user", "limit", 500));
    start(SoarIntegrationAction.class, c, false);
    h.send("{}");
    assertThat(h.nextError().error().what())
        .contains("no such bot")
        .doesNotContain("Ask for fewer")
        .doesNotContain("smaller page");
  }

  @Test
  void aFileReadRefusedAsTooLargeSaysItsOwnWordsWithoutTheAdvice() {
    byte[] big = new byte[(int) Integration.MAX_FILE + 1];
    soar.on(
        "GET",
        Recorded.API + "/files/f14",
        new Reply(200, big, Map.of("Content-Type", "application/octet-stream")));
    Map<String, Object> c = new HashMap<>();
    c.put("action", "instance.file");
    c.put("params", Map.of("fileId", "f14"));
    start(SoarIntegrationAction.class, c, false);
    h.send("{}");
    assertThat(h.nextError().error().what())
        .contains("as an attachment")
        .doesNotContain("Ask for fewer")
        .doesNotContain("smaller page");
  }

  /** A JSON answer one byte over a read's cap. */
  static Reply overTheCap() {
    byte[] b = new byte[(int) SoarIntegrationAction.READ_ANSWER_CAP + 1];
    java.util.Arrays.fill(b, (byte) ' ');
    b[0] = '{';
    b[b.length - 1] = '}';
    return new Reply(200, b, Map.of("Content-Type", "application/json"));
  }

  @Test
  void listGroupsIsAGetOfGroups() {
    soar.on("GET", Recorded.API + "/groups", Recorded.keyedReply("list-groups"));
    start(SoarIntegrationAction.class, Map.of("action", "instance.list-groups"), false);
    h.send("{}");
    assertThat(h.next("out").payload()).isEqualTo(Recorded.body("list-groups"));
    assertThat(soar.requests("POST", ".*")).isEmpty();
  }

  @Test
  void aReadsParametersGoInTheQueryAndItsAddressIsFilledAndEncoded() {
    String path = Recorded.API + "/bots/demo%20bot/messages";
    soar.on("GET", path, Recorded.keyedReply("bot-messages-wait-turn-ended"));
    Map<String, Object> c = new HashMap<>();
    c.put("action", "bot.messages");
    c.put("bot", "demo bot");
    c.put("params", Map.of("sender", "demo-user", "after", 63, "wait", 5));
    start(SoarIntegrationAction.class, c, false);
    h.send("{}");
    assertThat(h.next("out").payload()).isEqualTo(Recorded.body("bot-messages-wait-turn-ended"));
    FakeSoar.Seen get = soar.requests("GET", path).getFirst();
    assertThat(get.params()).isEqualTo(Map.of("sender", "demo-user", "after", "63", "wait", "5"));
    assertThat(get.bodyBytes()).isEmpty();
  }

  @Test
  void aReadIsAskedAgainAfterAGatewayOutageAnActionNeverIs() {
    int[] n = {0};
    soar.on(
        "GET",
        Recorded.API + "/bots",
        r -> n[0]++ == 0 ? Reply.json(502, "<html>bad gateway</html>") : Recorded.reply("list-bots"));
    start(SoarIntegrationAction.class, Map.of("action", "instance.list-bots"), false);
    h.send("{}");
    assertThat(h.next("out").payload()).isEqualTo(Recorded.body("list-bots"));
    assertThat(soar.requests("GET", Recorded.API + "/bots")).hasSize(2);
  }

  @Test
  void aFileReadComesAsAnAttachment() {
    byte[] png = {(byte) 0x89, 'P', 'N', 'G', 1, 2, 3};
    soar.on(
        "GET",
        Recorded.API + "/files/f12",
        new Reply(200, png, Map.of("Content-Type", "image/png")));
    Map<String, Object> c = new HashMap<>();
    c.put("action", "instance.file");
    c.put("params", Map.of("fileId", "f12"));
    start(SoarIntegrationAction.class, c, false);
    h.send("{}");
    Message out = h.next("out");
    assertThat(out.payload().path("file").asString()).isEqualTo("f12");
    assertThat(out.payload().path("mimeType").asString()).isEqualTo("image/png");
    assertThat(out.payload().path("size").asLong()).isEqualTo(png.length);
    assertThat(out.attachments()).containsKey("f12");
    assertThat(out.attachments().get("f12").size()).isEqualTo(png.length);
  }

  @Test
  void aFileOverSoarsLimitIsRefusedInWords() {
    byte[] big = new byte[(int) Integration.MAX_FILE + 1];
    soar.on(
        "GET",
        Recorded.API + "/files/f13",
        new Reply(200, big, Map.of("Content-Type", "application/octet-stream")));
    Map<String, Object> c = new HashMap<>();
    c.put("action", "instance.file");
    c.put("params", Map.of("fileId", "f13"));
    start(SoarIntegrationAction.class, c, false);
    h.send("{}");
    assertThat(h.nextError().error().what())
        .startsWith("The answer from SOAR is larger than ")
        .contains("as an attachment");
  }

  @Test
  void aWaitingConversationReadWaitsLongerThanSoarHoldsIt() {
    // The recorded follow-up read with wait=5; the stand-in holds it 2 s, as SOAR holds a wait.
    String path = Recorded.API + "/bots/demo-bot/messages";
    soar.on(
        "GET",
        path,
        r -> {
          try {
            Thread.sleep(2000);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return Recorded.reply("bot-messages-wait-turn-ended");
        });
    Map<String, Object> c = new HashMap<>();
    c.put("action", "bot.messages");
    c.put("bot", "demo-bot");
    c.put("params", Map.of("sender", "demo-user", "after", 63, "wait", 5));
    start(SoarIntegrationAction.class, c, false);
    h.send("{}");
    JsonNode out = h.next("out").payload();
    assertThat(out).isEqualTo(Recorded.body("bot-messages-wait-turn-ended"));
    assertThat(out.path("turnEnded").asBoolean()).isTrue();
    assertThat(soar.requests("GET", path)).hasSize(1);
    assertThat(soar.requests("GET", path).getFirst().params())
        .containsEntry("wait", "5")
        .containsEntry("sender", "demo-user")
        .containsEntry("after", "63");
  }

  @Test
  void theTimeLimitIsSoarsHoldPlus30Seconds() {
    for (int wait : new int[] {120, 300, 5, 0}) {
      Map<String, Object> c = new HashMap<>();
      c.put("action", "bot.messages");
      c.put("bot", "demo-bot");
      c.put("params", Map.of("sender", "demo-user", "wait", wait));
      start(SoarIntegrationAction.class, c, true);
      h.send("{}");
      JsonNode r = h.next("out").payload().path("request");
      long expected = wait == 0 ? 30 : Math.min(wait, 120) + 30;
      assertThat(r.path("timeoutSeconds").asLong()).as("wait " + wait).isEqualTo(expected);
      assertThat(r.path("method").asString()).isEqualTo("GET");
      h.close();
      h = null;
    }
    assertThat(soar.requests(".*", Recorded.API + "/bots/.*")).isEmpty();
  }

  @Test
  void aReadWithoutItsRequiredParameterIsRefusedBeforeSending() {
    start(SoarIntegrationAction.class, Map.of("action", "instance.file"), false);
    h.send("{}");
    assertThat(h.nextError().error().what())
        .isEqualTo("The read instance.file needs the parameter fileId");
    assertThat(soar.requests(".*", Recorded.API + "/files/.*")).isEmpty();
  }

  @Test
  void whenSoarCannotBeAskedAtStartNothingIsGuessedAndItIsAskedAgainPerMessage() throws Exception {
    soar.down();
    start(SoarIntegrationAction.class, Map.of("action", "instance.pause-all"), false);
    assertThat(h.awaitAlarm().text()).startsWith("Could not reach SOAR");
    Integration.Shared.forget();
    h.send("{}");
    String what = h.nextError().error().what();
    assertThat(what)
        .startsWith(
            "Not sent: SOAR's list of capabilities is not known yet, so the method and address of"
                + " 'Pause all' (instance.pause-all) are not known (they are never guessed);"
                + " asking SOAR for the list failed: Could not reach SOAR");
    soar.up();
    soar.on("POST", PAUSE, Recorded.keyedReply("instance-pause-all"));
    Integration.Shared.forget();
    h.send("{}");
    assertThat(h.next("out").payload()).isEqualTo(Recorded.body("instance-pause-all"));
    assertThat(soar.requests("POST", ".*")).hasSize(1);
    assertThat(h.alarm()).isNull();
  }

  @Test
  void aCapabilityIsCalledWithTheMethodAndPathSoarGivesNotByItsName() throws Exception {
    // A later SOAR may give any path: the node follows it, and a DELETE is never repeated.
    soar.close();
    soar = new FakeSoar();
    Integration.Shared.forget();
    soar.on(
        "GET",
        Recorded.API + "/capabilities",
        Reply.ok(
            "{\"ok\":true,\"serverVersion\":\"9.9.9\",\"capabilities\":["
                + "{\"id\":\"bot.forget\",\"title\":\"Forget\",\"method\":\"DELETE\","
                + "\"path\":\"/somewhere/{bot}/memory\",\"params\":[{\"name\":\"bot\","
                + "\"in\":\"path\",\"required\":true}]}]}"));
    soar.on("DELETE", Recorded.API + "/somewhere/demo-bot/memory", Reply.json(502, "<html>x</html>"));
    start(SoarIntegrationAction.class, Map.of("action", "bot.forget", "bot", "demo-bot"), false);
    SoarIntegrationBotTest.awaitLog(h, "1 capabilities enabled");
    h.send("{}");
    assertThat(h.nextError().error().what()).contains("may or may not have been carried out");
    assertThat(soar.requests("DELETE", ".*")).hasSize(1);
    assertThat(soar.requests("POST", ".*")).isEmpty();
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
  void theSuggestionsAndHelpAreSoarsRecordedCapabilities() {
    List<String> ids = new ArrayList<>();
    List<String> reads = new ArrayList<>();
    List<String> bots = new ArrayList<>();
    List<JsonNode> actions = new ArrayList<>();
    for (JsonNode c : Recorded.json("capabilities.json").path("capabilities")) {
      String id = c.path("id").asString();
      if (c.path("method").asString().equals("GET")) {
        reads.add(id);
      } else {
        ids.add(id);
      }
      if (c.path("path").asString().contains("{bot}")) {
        bots.add(id);
      }
      if (c.path("path").asString().contains("/actions/")) {
        actions.add(c);
      }
    }
    assertThat(actions).hasSize(9);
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
    // asked: the actions, then the reads.
    assertThat(action.kind()).isEqualTo("select");
    assertThat(action.options().subList(0, ids.size())).containsExactlyInAnyOrderElementsOf(ids);
    assertThat(action.options().subList(ids.size(), action.options().size()))
        .containsExactlyInAnyOrderElementsOf(reads);
    for (JsonNode c : actions) {
      String d = c.path("description").asString();
      String said = Character.toLowerCase(d.charAt(0)) + d.substring(1, d.length() - 1);
      assertThat(t.description())
          .as(c.path("id").asString())
          .contains(c.path("id").asString() + " (" + c.path("title").asString() + ": " + said + ")");
    }
    for (String r : reads) {
      assertThat(t.description()).contains(r + " (" + Capabilities.title(r) + ": ");
    }
    assertThat(t.name()).isEqualTo("SOAR Action");
    assertThat(t.description()).contains("acts on SOAR immediately").contains("never an address of its own making");
    var bot = t.fields().stream().filter(f -> f.name().equals("bot")).findFirst().get();
    assertThat(List.of(bot.showWhen().substring("action=".length()).split("\\|")))
        .containsExactlyInAnyOrderElementsOf(bots);
  }
}
