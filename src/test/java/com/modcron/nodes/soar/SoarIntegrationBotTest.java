package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.nodes.soar.FakeSoar.Reply;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/** SOAR Bot (integration) in a real engine against a stand-in SOAR answering the recorded files. */
class SoarIntegrationBotTest {
  static final String MESSAGES = Recorded.API + "/bots/demo-bot/messages";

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

  NodeHarness start(Map<String, Object> extra) {
    return start(extra, false, Recorded.KEY);
  }

  NodeHarness start(Map<String, Object> extra, boolean simulating, String key) {
    Map<String, Object> config = new HashMap<>();
    config.put("service", "soar");
    config.put("bot", "demo-bot");
    config.put("sender", "{{payload.from}}");
    config.put("text", "{{payload.text}}");
    config.putAll(extra);
    h =
        NodeHarness.of(SoarIntegrationBot.class)
            .config(config)
            .service("soar", new SoarIntegrationService(soar.base(), key))
            .simulating(simulating)
            .start();
    return h;
  }

  /** Waits up to 10 s for a log line holding the text (the start runs beside the test). */
  static void awaitLog(NodeHarness h, String text) {
    long end = System.nanoTime() + 10_000_000_000L;
    while (h.log().stream().noneMatch(l -> l.contains(text))) {
      if (System.nanoTime() > end) {
        throw new AssertionError("No log line with '" + text + "' in " + h.log());
      }
      Thread.onSpinWait();
    }
  }

  static final String IN = "{\"from\": \"demo-user\", \"text\": \"Where is order 17?\"}";

  /** Nothing the node wrote holds the key: its log, its alarm. */
  void keyNowhere() {
    assertThat(String.join("\n", h.log())).doesNotContain(Recorded.KEY).doesNotContain("mck_");
    if (h.alarm() != null) {
      assertThat(h.alarm().text()).doesNotContain(Recorded.KEY);
    }
  }

  @Test
  void theStartReadsTheCapabilitiesAndLogsSoarsVersionAndTheirCount() {
    start(Map.of());
    awaitLog(h, "capabilities enabled");
    assertThat(soar.requests("GET", Recorded.API + "/capabilities")).hasSize(1);
    assertThat(h.log()).contains("SOAR 1.1.0: 15 capabilities enabled for this integration");
    assertThat(h.alarm()).isNull();
    keyNowhere();
  }

  @Test
  void waitingUpTo120SecondsIsOnePostThatSoarHolds() {
    soar.on("POST", MESSAGES, s -> Recorded.keyed(s) ? Recorded.answer("wait-answer.json") : Recorded.REFUSED_KEY);
    start(Map.of("waitSeconds", 90, "replyTextAt", "payload.answer"));
    h.send(IN);
    JsonNode out = h.next("out").payload();

    List<FakeSoar.Seen> posts = soar.requests("POST", MESSAGES);
    assertThat(posts).hasSize(1);
    assertThat(posts.getFirst().params()).isEqualTo(Map.of("wait", "90"));
    assertThat(posts.getFirst().headers().get("authorization")).isEqualTo("Bearer " + Recorded.KEY);
    JsonNode body = posts.getFirst().body();
    assertThat(body.path("text").asString()).isEqualTo("Where is order 17?");
    assertThat(body.path("sender").asString()).isEqualTo("demo-user");
    assertThat(body.has("attachments")).isFalse();
    assertThat(soar.requests("GET", MESSAGES)).isEmpty();

    assertThat(out.path("messageId").asString()).isEqualTo("m9");
    assertThat(out.path("seq").asLong()).isEqualTo(9);
    assertThat(out.path("botState").asString()).isEqualTo("running");
    assertThat(out.path("botBusy").asBoolean()).isFalse();
    assertThat(out.path("turnEnded").asBoolean()).isTrue();
    assertThat(out.path("timedOut").asBoolean()).isFalse();
    assertThat(out.path("replies")).hasSize(2);
    JsonNode r = out.path("replies").get(1);
    assertThat(r.path("seq").asLong()).isEqualTo(12);
    assertThat(r.path("from").asString()).isEqualTo("demo-support");
    assertThat(r.path("text").asString()).isEqualTo("Order 17 shipped yesterday.");
    assertThat(r.path("sentAt").asString()).isEqualTo("2026-12-08T00:01:13.230Z");
    assertThat(r.path("attachments").isArray()).isTrue();
    assertThat(out.path("answer").asString()).isEqualTo("on it...\n\nOrder 17 shipped yesterday.");
  }

  @Test
  void untilTheFirstReplyAsksSoarForIt() {
    soar.on("POST", MESSAGES, Recorded.answer("wait-answer.json"));
    start(Map.of("waitSeconds", 30, "until", SoarIntegrationBot.FIRST));
    h.send(IN);
    h.next("out");
    assertThat(soar.requests("POST", MESSAGES).getFirst().params())
        .isEqualTo(Map.of("wait", "30", "until", "first"));
  }

  /** The Modcron message that makes the node send what the fixture's request sent. */
  static String inFor(String fixture) {
    JsonNode b = Recorded.fixture(fixture).path("request").path("body");
    return FakeSoar.J.createObjectNode()
        .put("from", b.path("sender").asString())
        .put("text", b.path("text").asString())
        .toString();
  }

  /** The request the node made is the recorded one: path, query and body. */
  static void sentAsRecorded(FakeSoar.Seen seen, String fixture) {
    JsonNode r = Recorded.fixture(fixture).path("request");
    assertThat(seen.method()).isEqualTo(r.path("method").asString());
    assertThat(seen.path()).isEqualTo(r.path("path").asString());
    Map<String, String> query = new HashMap<>();
    r.path("query").properties().forEach(e -> query.put(e.getKey(), e.getValue().asString()));
    assertThat(seen.params()).isEqualTo(query);
    assertThat(seen.body()).isEqualTo(r.path("body"));
  }

  @Test
  void withoutWaitingThePostIsTheRecordedOne() {
    soar.on("POST", MESSAGES, Recorded.keyedReply("bot-message-send"));
    start(Map.of());
    h.send(inFor("bot-message-send"));
    JsonNode out = h.next("out").payload();
    sentAsRecorded(soar.requests("POST", MESSAGES).getFirst(), "bot-message-send");
    assertThat(out.path("messageId").asString()).isEqualTo("m63");
    assertThat(out.path("seq").asLong()).isEqualTo(63);
    assertThat(out.path("botState").asString()).isEqualTo("running");
    assertThat(out.path("botBusy").isNull()).as("botBusy only comes with a wait").isTrue();
    assertThat(out.path("timedOut").asBoolean()).isFalse();
    assertThat(out.path("turnEnded").isNull()).isTrue();
    assertThat(out.path("replies")).isEmpty();
  }

  @Test
  void anOutsideSenderIsSentAsRecorded() {
    String sage = Recorded.API + "/bots/demo-sage/messages";
    soar.on("POST", sage, Recorded.keyedReply("bot-message-external-sender"));
    start(Map.of("bot", "demo-sage"));
    h.send(inFor("bot-message-external-sender"));
    JsonNode out = h.next("out").payload();
    sentAsRecorded(soar.requests("POST", sage).getFirst(), "bot-message-external-sender");
    assertThat(out.path("seq").asLong()).isEqualTo(65);
  }

  @Test
  void aShortWaitThatRunsOutIsTheRecordedOne() {
    soar.on("POST", MESSAGES, Recorded.keyedReply("bot-message-send-wait"));
    start(Map.of("waitSeconds", 3));
    h.send(inFor("bot-message-send-wait"));
    JsonNode out = h.next("out").payload();
    sentAsRecorded(soar.requests("POST", MESSAGES).getFirst(), "bot-message-send-wait");
    assertThat(out.path("seq").asLong()).isEqualTo(64);
    assertThat(out.path("timedOut").asBoolean()).isTrue();
    assertThat(out.path("turnEnded").asBoolean()).isFalse();
    assertThat(out.path("botBusy").asBoolean(true)).isFalse();
    assertThat(out.path("replies")).isEmpty();
    assertThat(soar.requests("GET", MESSAGES)).isEmpty();
  }

  @Test
  void aStoppedBotIsNotWaitedForAndTheResultSaysSo() {
    String keeper = Recorded.API + "/bots/demo-keeper/messages";
    soar.on("POST", keeper, Recorded.keyedReply("bot-message-stopped-bot"));
    soar.on("GET", keeper, Reply.empty(500)); // must not be asked
    start(Map.of("bot", "demo-keeper", "waitSeconds", 300));
    h.send(inFor("bot-message-stopped-bot"));
    JsonNode out = h.next("out").payload();
    assertThat(soar.requests("POST", keeper)).hasSize(1);
    assertThat(soar.requests("GET", keeper)).isEmpty();
    assertThat(out.path("botState").asString()).isEqualTo("stopped");
    assertThat(out.path("timedOut").asBoolean()).isFalse();
    assertThat(out.path("replies")).isEmpty();
    assertThat(out.path("note").asString())
        .isEqualTo(Recorded.body("bot-message-stopped-bot").path("note").asString());
  }

  @Test
  void anUnknownBotIsSoarsOwnWords() {
    String nobody = Recorded.API + "/bots/nobody/messages";
    soar.on("POST", nobody, Recorded.keyedReply("bot-message-unknown-bot"));
    start(Map.of("bot", "nobody"));
    h.send(inFor("bot-message-unknown-bot"));
    assertThat(h.nextError().error().what()).startsWith("SOAR answered 404: ");
    assertThat(soar.requests("POST", nobody)).hasSize(1);
  }

  @Test
  void beyond120SecondsTheNodeKeepsWaitingWithTheFollowUpRead() {
    // The recorded main path: the send's wait ran out before the bot answered, and the follow-up
    // read has its reply and the end of its turn.
    soar.on("POST", MESSAGES, Recorded.keyedReply("bot-message-send-wait-before-reply"));
    soar.on("GET", MESSAGES, Recorded.keyedReply("bot-messages-wait-turn-ended"));
    start(Map.of("waitSeconds", 300, "replyTextAt", "payload.answer"));
    h.send(inFor("bot-message-send-wait-before-reply"));
    JsonNode out = h.next("out").payload();

    List<FakeSoar.Seen> posts = soar.requests("POST", MESSAGES);
    assertThat(posts).hasSize(1);
    assertThat(posts.getFirst().params()).isEqualTo(Map.of("wait", "120"));
    assertThat(posts.getFirst().body())
        .isEqualTo(
            Recorded.fixture("bot-message-send-wait-before-reply").path("request").path("body"));
    List<FakeSoar.Seen> gets = soar.requests("GET", MESSAGES);
    assertThat(gets).hasSize(1);
    Map<String, String> q = gets.getFirst().params();
    JsonNode recorded =
        Recorded.fixture("bot-messages-wait-turn-ended").path("request").path("query");
    assertThat(q)
        .containsEntry("sender", recorded.path("sender").asString())
        .containsEntry("after", recorded.path("after").asString());
    assertThat(Integer.parseInt(q.get("wait"))).isBetween(1, 120);
    assertThat(gets.getFirst().headers().get("authorization")).isEqualTo("Bearer " + Recorded.KEY);

    JsonNode reply = Recorded.body("bot-messages-wait-turn-ended").path("messages").get(0);
    assertThat(out.path("seq").asLong()).isEqualTo(63);
    assertThat(out.path("timedOut").asBoolean()).isFalse();
    assertThat(out.path("turnEnded").asBoolean()).isTrue();
    assertThat(out.path("replies")).hasSize(1);
    assertThat(out.path("replies").get(0).path("seq").asLong()).isEqualTo(64);
    assertThat(out.path("replies").get(0).path("from").asString()).isEqualTo("demo-bot");
    assertThat(out.path("replies").get(0).path("text").asString())
        .isEqualTo(reply.path("text").asString());
    assertThat(out.path("answer").asString()).isEqualTo(reply.path("text").asString());
  }

  @Test
  void aMissingTimedOutMeansFalse() {
    soar.on(
        "POST",
        MESSAGES,
        s -> {
          ObjectNode a = ((ObjectNode) Recorded.json("wait-answer.json")).deepCopy();
          a.remove("timedOut");
          return Reply.ok(a.toString());
        });
    start(Map.of("waitSeconds", 300));
    h.send(IN);
    JsonNode out = h.next("out").payload();
    assertThat(out.path("timedOut").asBoolean(true)).isFalse();
    assertThat(soar.requests("GET", MESSAGES)).isEmpty();
  }

  @Test
  void aWaitThatRunsOutIsAnOrdinaryResultWithTimedOut() {
    soar.on("POST", MESSAGES, Recorded.answer("timeout-answer.json"));
    start(Map.of("waitSeconds", 60));
    h.send(IN);
    JsonNode out = h.next("out").payload();
    assertThat(out.path("timedOut").asBoolean()).isTrue();
    assertThat(out.path("turnEnded").asBoolean()).isFalse();
    assertThat(out.path("botBusy").asBoolean()).isTrue();
    assertThat(out.path("replies").findValuesAsString("text")).containsExactly("working on it");
    assertThat(soar.requests("GET", MESSAGES)).isEmpty();
  }

  @Test
  void beyond120SecondsAWaitThatRunsOutEndsAtTheDeadline() {
    // Both from the same recorded run (the test bot never replies).
    soar.on("POST", MESSAGES, Recorded.keyedReply("bot-message-send-wait"));
    // Each read holds until its time is up: the clock moves on by what it asked for.
    soar.on(
        "GET",
        MESSAGES,
        s -> {
          h.advance(Duration.ofSeconds(Long.parseLong(s.params().get("wait"))));
          return Recorded.reply("bot-messages-wait-timeout");
        });
    start(Map.of("waitSeconds", 300));
    h.send(inFor("bot-message-send-wait"));
    JsonNode out = h.next("out").payload();
    assertThat(out.path("timedOut").asBoolean()).isTrue();
    assertThat(out.path("turnEnded").asBoolean()).isFalse();
    assertThat(out.path("replies")).isEmpty();
    assertThat(soar.requests("GET", MESSAGES).getFirst().params()).containsEntry("after", "64");
    // 300 s in all: SOAR held the POST 120 s (the clock here only moves with the reads), then
    // reads of 120 and 120 and 60 s.
    assertThat(soar.requests("GET", MESSAGES)).hasSizeBetween(2, 3);
  }

  @Test
  void timeoutIsAnErrorSendsTheResultToTheErrorOutput() {
    soar.on("POST", MESSAGES, Recorded.answer("timeout-answer.json"));
    start(Map.of("waitSeconds", 60, "timeoutIsError", true));
    h.send(IN);
    Message e = h.nextError();
    assertThat(e.error().what()).isEqualTo("The bot's turn had not ended after 60 s (the result holds what it said so far)");
    assertThat(e.payload().path("timedOut").asBoolean()).isTrue();
    assertThat(e.payload().path("replies")).hasSize(1);
  }

  @Test
  void aRefusedKeyIsSaidInWordsAndTheKeyNowhere() {
    soar.on("POST", MESSAGES, s -> Recorded.keyed(s) ? Recorded.answer("wait-answer.json") : Recorded.REFUSED_KEY);
    String wrong = "mck_ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";
    start(Map.of(), false, wrong);
    assertThat(h.awaitAlarm().text()).isEqualTo(Integration.KEY_REFUSED);
    h.send(IN);
    Message e = h.nextError();
    assertThat(e.error().what())
        .isEqualTo(
            "SOAR refused the integration key (wrong, revoked or expired): make a new key in"
                + " Settings › Modcron in SOAR");
    assertThat(String.join("\n", h.log())).doesNotContain(wrong);
    assertThat(e.toString()).doesNotContain(wrong);
    assertThat(h.alarm().text()).doesNotContain(wrong);
  }

  @Test
  void anAnswerWithoutASeqIsSaidInWordsAndNothingIsReadFromTheStart() {
    for (String answer :
        new String[] {
          "{\"ok\":true,\"messageId\":\"m1\",\"timedOut\":true,\"replies\":[]}",
          "{\"ok\":true,\"messageId\":\"m1\",\"seq\":\"7\",\"timedOut\":true}"
        }) {
      soar.close();
      try {
        soar = Recorded.standIn();
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
      soar.on("POST", MESSAGES, Reply.ok(answer));
      soar.on("GET", MESSAGES, Reply.ok("{\"messages\":[],\"lastSeq\":0}"));
      start(Map.of("waitSeconds", 200));
      h.send(IN);
      Message e = h.nextError();
      assertThat(e.error().what()).contains("no seq").contains("may have been sent").contains("not sent again");
      assertThat(soar.requests("POST", MESSAGES)).hasSize(1);
      assertThat(soar.requests("GET", MESSAGES)).isEmpty();
      h.close();
    }
  }

  @Test
  void aPostIsNeverSentAgainAfterTheConnectionWasLost() {
    soar.on("POST", MESSAGES, Reply.drop());
    start(Map.of("waitSeconds", 30));
    h.send(IN);
    Message e = h.nextError();
    assertThat(e.error().what()).contains("may or may not have been carried out");
    assertThat(soar.requests("POST", MESSAGES)).hasSize(1);
    keyNowhere();
  }

  @Test
  void aPostIsNeverSentAgainAfterA5xx() {
    // A gateway's 503 (no SOAR answer: nothing to record).
    soar.on("POST", MESSAGES, Reply.empty(503));
    start(Map.of());
    h.send(IN);
    Message e = h.nextError();
    assertThat(e.error().what()).contains("503").contains("may or may not");
    assertThat(soar.requests("POST", MESSAGES)).hasSize(1);
  }

  @Test
  void soarOutOfReachRaisesTheAlarmNamingTheCauseNeverTheKey() throws Exception {
    soar.close(); // nothing listens on the port now
    start(Map.of());
    String alarm = h.awaitAlarm().text();
    assertThat(alarm).startsWith("Could not reach SOAR").doesNotContain(Recorded.KEY);
    keyNowhere();
  }

  @Test
  void simulatedItSendsNothingAndShowsTheRequest() {
    soar.on("POST", MESSAGES, Recorded.answer("wait-answer.json"));
    start(Map.of("waitSeconds", 300), true, Recorded.KEY);
    h.send(IN);
    JsonNode out = h.next("out").payload();
    assertThat(soar.requests("POST", MESSAGES)).isEmpty();
    assertThat(soar.requests("GET", MESSAGES)).isEmpty();
    assertThat(out.path("simulated").asBoolean()).isTrue();
    assertThat(out.path("request").path("method").asString()).isEqualTo("POST");
    assertThat(out.path("request").path("path").asString())
        .isEqualTo(MESSAGES + "?wait=120");
    assertThat(out.path("request").path("body").path("sender").asString()).isEqualTo("demo-user");
    assertThat(out.path("then").asString()).contains("GET " + MESSAGES);
    assertThat(out.toString()).doesNotContain(Recorded.KEY);
  }

  @Test
  void attachmentsGoAsBase64() {
    soar.on("POST", MESSAGES, Recorded.answer("wait-answer.json"));
    start(Map.of("attachments", List.of("*")));
    h.send(
        h.message(IN)
            .withAttachment("a.txt", "text/plain", "hello".getBytes())
            .withAttachment("kept.txt", "text/plain", "not sent".getBytes()));
    Message out = h.next("out");
    JsonNode a = soar.requests("POST", MESSAGES).getFirst().body().path("attachments").get(0);
    assertThat(soar.requests("POST", MESSAGES).getFirst().body().path("attachments")).hasSize(2);
    assertThat(a.path("name").asString()).isEqualTo("a.txt");
    assertThat(a.path("mimeType").asString()).isEqualTo("text/plain");
    assertThat(a.path("data").asString()).isEqualTo("aGVsbG8=");
    // By default the files sent leave the message; the result names them.
    assertThat(out.attachments()).isEmpty();
    assertThat(out.payload().path("sentAttachments").toString())
        .isEqualTo("[{\"name\":\"a.txt\",\"size\":5},{\"name\":\"kept.txt\",\"size\":8}]");
  }

  @Test
  void onlyTheFilesSentLeaveTheMessageAndKeepSentFilesKeepsThem() {
    soar.on("POST", MESSAGES, Recorded.answer("wait-answer.json"));
    start(Map.of("attachments", List.of("a.txt")));
    h.send(
        h.message(IN)
            .withAttachment("a.txt", "text/plain", "hello".getBytes())
            .withAttachment("other.txt", "text/plain", "x".getBytes()));
    assertThat(h.next("out").attachments().keySet()).containsExactly("other.txt");
    h.close();
    start(Map.of("attachments", List.of("*"), "keepSentFiles", true));
    h.send(h.message(IN).withAttachment("a.txt", "text/plain", "hello".getBytes()));
    Message out = h.next("out");
    assertThat(out.attachments().keySet()).containsExactly("a.txt");
    assertThat(out.payload().path("sentAttachments")).hasSize(1);
  }
}
