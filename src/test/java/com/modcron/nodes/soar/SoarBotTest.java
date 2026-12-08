package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.DraftView;
import com.modcron.node.Message;
import com.modcron.node.Problem;
import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** SOAR Bot in a real engine (NodeHarness) against SOAR's remote caller API on a local port. */
class SoarBotTest {
  FakeSoar soar;
  FakeRemote remote;
  final List<Long> sleeps = new CopyOnWriteArrayList<>();
  final List<NodeHarness> harnesses = new ArrayList<>();

  @BeforeEach
  void start() throws Exception {
    soar = new FakeSoar();
    remote = new FakeRemote(soar);
    SoarClients.sleeper = sleeps::add;
  }

  @AfterEach
  void stop() {
    harnesses.forEach(NodeHarness::close);
    soar.close();
    SoarClients.sleeper = null;
  }

  NodeHarness harness(Map<String, ?> config) {
    return harness(config, soar.base());
  }

  NodeHarness harness(Map<String, ?> config, String base) {
    Map<String, Object> c = new HashMap<>(Map.of("service", "soar", "callerKey", "support-key"));
    c.putAll(config);
    NodeHarness h =
        NodeHarness.of(SoarBot.class)
            .config(c)
            .service("soar", new SoarService(base))
            .secret("support-key", FakeRemote.KEY)
            .start();
    harnesses.add(h);
    return h;
  }

  /** The next message to out or the error output, advancing the clock while the node polls. */
  static Message settle(NodeHarness h) {
    for (int i = 0; i < 400; i++) {
      Message m = h.poll("out", Duration.ofMillis(25));
      if (m != null) {
        return m;
      }
      Message e = h.poll("error", Duration.ZERO);
      if (e != null) {
        return e;
      }
      h.advance(Duration.ofSeconds(2));
    }
    throw new AssertionError("nothing left the node; log: " + h.log());
  }

  static void assertNoKey(NodeHarness h, Message m) {
    assertThat(m.toString()).doesNotContain(FakeRemote.KEY);
    assertThat(m.payload().toString()).doesNotContain(FakeRemote.KEY);
    if (m.error() != null) {
      assertThat(m.error().what()).doesNotContain(FakeRemote.KEY);
    }
    assertThat(String.join("\n", h.log())).doesNotContain(FakeRemote.KEY);
  }

  @Test
  void askWaitsForTheTurnAndJoinsTheReplies() {
    remote.answers = List.of("On it…", "Done: 42");
    NodeHarness h = harness(Map.of());
    h.send("{\"text\":\"What is 6 x 7?\"}");
    Message out = settle(h);
    JsonNode p = out.payload();
    assertThat(p.path("timedOut").asBoolean()).isFalse();
    assertThat(p.path("botState").asString()).isEqualTo("running");
    assertThat(p.path("seq").asLong()).isEqualTo(remote.toBot().getFirst().path("seq").asLong());
    assertThat(p.path("messageId").asString()).startsWith("m");
    assertThat(p.path("replies")).hasSize(2);
    assertThat(p.path("replies").get(1).path("from").asString()).isEqualTo("demo-support");
    assertThat(p.path("replies").get(1).has("sentAt")).isTrue();
    assertThat(p.path("text").asString()).isEqualTo("On it…\n\nDone: 42");
    assertThat(p.path("lastSeq").asLong()).isEqualTo(p.path("replies").get(1).path("seq").asLong());

    FakeSoar.Seen post = remote.posts().getFirst();
    assertThat(post.params()).containsEntry("wait", "50").doesNotContainKey("until");
    assertThat(post.headers().get("authorization")).isEqualTo("Bearer " + FakeRemote.KEY);
    assertThat(post.body().path("text").asString()).isEqualTo("What is 6 x 7?");
    assertThat(post.body().has("sender")).isFalse();
    assertNoKey(h, out);
  }

  @Test
  void waitForFirstAndAShortTimeLimitAreAskedOfSoar() {
    remote.answers = List.of("On it…", "Done");
    NodeHarness h = harness(Map.of("waitFor", "first", "timeLimit", 20));
    h.send("{\"text\":\"hi\"}");
    JsonNode p = settle(h).payload();
    assertThat(remote.posts().getFirst().params())
        .containsEntry("wait", "20")
        .containsEntry("until", "first");
    assertThat(p.path("replies")).hasSize(1);
    assertThat(p.path("text").asString()).isEqualTo("On it…");
  }

  /**
   * SOAR 0.10.1: after SOAR's own wait runs out, the node long-polls until SOAR says the turn has
   * ended: a bot that pauses longer than the quiet time is not cut short.
   */
  @Test
  void afterSoarsWaitRunsOutItLongPollsUntilSoarSaysTheTurnHasEnded() {
    remote.answers = List.of("On it…");
    remote.timesOut = true;
    remote.later = List.of("Here it is.");
    remote.laterAfterPolls = 3;
    remote.busyPolls = 4; // the bot says nothing for a long while, then more, then ends its turn
    NodeHarness h = harness(Map.of("quietSeconds", 1));
    h.send("{\"text\":\"long job\"}");
    JsonNode p = settle(h).payload();
    assertThat(p.path("timedOut").asBoolean()).isFalse();
    assertThat(p.path("text").asString()).isEqualTo("On it…\n\nHere it is.");
    long seq = p.path("seq").asLong();
    var waits = remote.polls().stream().filter(s -> s.params().containsKey("wait")).toList();
    assertThat(waits).hasSize(5); // until busy ends: the quiet time plays no part
    assertThat(waits)
        .allSatisfy(s -> {
          assertThat(s.params()).containsEntry("after", Long.toString(seq));
          assertThat(s.params()).containsEntry("limit", "1");
          assertThat(s.params()).containsEntry("wait", "50");
          assertThat(s.params()).doesNotContainKey("until");
        });
    assertThat(sleeps).isEmpty();
    // Reads go on from a cursor, without wait: no message is read twice.
    var all = remote.polls();
    int firstWait = all.indexOf(waits.getFirst());
    var reads =
        all.subList(firstWait, all.size()).stream()
            .filter(s -> !s.params().containsKey("wait"))
            .toList();
    assertThat(reads).hasSize(waits.size()); // one read after each waiting poll
    assertThat(reads.stream().map(s -> Long.parseLong(s.params().get("after"))))
        .allMatch(a -> a >= seq);
    assertThat(reads.getLast().params().get("after"))
        .isEqualTo(Long.toString(p.path("lastSeq").asLong()));
  }

  /**
   * polls that come back early (a proxy, SOAR answering on each message) do
   * not end the wait before the time limit.
   */
  @Test
  void pollsThatComeBackEarlyDoNotEndTheWaitBeforeTheTimeLimit() {
    remote.answers = List.of("On it…");
    remote.timesOut = true;
    remote.later = List.of("Done.");
    remote.laterAfterPolls = 25; // far more polls than time limit / 50 s (12)
    remote.busyPolls = 25;
    NodeHarness h = harness(Map.of("timeLimit", 600));
    h.send("{\"text\":\"slow\"}");
    JsonNode p = settle(h).payload();
    assertThat(p.path("timedOut").asBoolean()).isFalse();
    assertThat(p.path("text").asString()).isEqualTo("On it…\n\nDone.");
  }

  @Test
  void waitForFirstLongPollsUntilTheFirstReply() {
    remote.answers = List.of();
    remote.timesOut = true;
    remote.later = List.of("Hi!", "More");
    remote.laterAfterPolls = 2;
    NodeHarness h = harness(Map.of("waitFor", "first"));
    h.send("{\"text\":\"hello\"}");
    JsonNode p = settle(h).payload();
    assertThat(p.path("timedOut").asBoolean()).isFalse();
    assertThat(p.path("replies").get(0).path("text").asString()).isEqualTo("Hi!");
    assertThat(remote.polls().stream().filter(s -> s.params().containsKey("wait")))
        .allMatch(s -> "first".equals(s.params().get("until")));
  }

  /** A SOAR before 0.10.1 says nothing of turns: the quiet-time rule is kept for it. */
  @Test
  void anOlderSoarFallsBackToTheQuietTime() {
    remote.reportsTurns = false;
    remote.answers = List.of("On it…");
    remote.timesOut = true;
    remote.later = List.of("Here it is.");
    remote.laterAfterPolls = 3;
    NodeHarness h = harness(Map.of("quietSeconds", 10));
    h.send("{\"text\":\"long job\"}");
    JsonNode p = settle(h).payload();
    assertThat(p.path("timedOut").asBoolean()).isFalse();
    assertThat(p.path("text").asString()).isEqualTo("On it…\n\nHere it is.");
    long seq = p.path("seq").asLong();
    // Polling reads on from what it has seen, starting after our message.
    assertThat(remote.polls().stream().skip(1).map(s -> Long.parseLong(s.params().get("after"))))
        .allMatch(a -> a >= seq);
  }

  @Test
  void anOlderSoarWaitForFirstStopsPollingAtTheFirstReply() {
    remote.reportsTurns = false;
    remote.answers = List.of();
    remote.timesOut = true;
    remote.later = List.of("Hi!", "More");
    NodeHarness h = harness(Map.of("waitFor", "first"));
    h.send("{\"text\":\"hello\"}");
    JsonNode p = settle(h).payload();
    assertThat(p.path("timedOut").asBoolean()).isFalse();
    assertThat(p.path("replies").get(0).path("text").asString()).isEqualTo("Hi!");
  }

  @Test
  void aTimeLimitReachedGoesToOutWithTimedOut() {
    remote.answers = List.of();
    remote.timesOut = true;
    NodeHarness h = harness(Map.of("timeLimit", 10));
    h.send("{\"text\":\"anyone?\"}");
    Message out = settle(h);
    assertThat(out.error()).isNull();
    assertThat(out.payload().path("timedOut").asBoolean()).isTrue();
    assertThat(out.payload().path("replies")).isEmpty();
    assertThat(out.payload().path("text").asString()).isEmpty();
    assertThat(h.received("error")).isEmpty();
  }

  @Test
  void aStoppedBotIsNotWaitedFor() {
    for (String state : List.of("stopped", "crashed", "host_offline")) {
      remote.botState = state;
      NodeHarness h = harness(Map.of());
      int polls = remote.polls().size();
      h.send("{\"text\":\"hi\"}");
      JsonNode p = h.next("out").payload();
      assertThat(p.path("botState").asString()).isEqualTo(state);
      assertThat(p.path("timedOut").asBoolean()).isFalse();
      assertThat(p.path("replies")).isEmpty();
      assertThat(p.path("note").asString()).contains("queued");
      assertThat(remote.polls().size() - polls).as("only the catch-up read").isEqualTo(1);
    }
  }

  @Test
  void aConflictNamesTheBotState() {
    remote.conflict = "direct_mode";
    NodeHarness h = harness(Map.of());
    h.send("{\"text\":\"hi\"}");
    Message e = h.nextError();
    assertThat(e.error().what())
        .isEqualTo("SOAR answered 409: the bot is direct mode (botState: direct_mode)");
    assertThat(remote.posts()).hasSize(1);
    assertNoKey(h, e);
  }

  @Test
  void a401GoesToTheErrorOutputWithoutTheKey() {
    NodeHarness h =
        NodeHarness.of(SoarBot.class)
            .config(Map.of("service", "soar", "callerKey", "support-key"))
            .service("soar", new SoarService(soar.base()))
            .secret("support-key", "rck_wrong")
            .start();
    harnesses.add(h);
    h.send("{\"text\":\"hi\"}");
    Message e = h.nextError();
    assertThat(e.error().what()).startsWith("SOAR answered 401: invalid key");
    assertThat(e.error().what()).doesNotContain("rck_wrong");
    assertThat(String.join("\n", h.log())).doesNotContain("rck_wrong");
    assertThat(remote.posts()).isEmpty(); // the catch-up read failed first
  }

  @Test
  void a400And404GoToTheErrorOutput() {
    // A SOAR under a path prefix, answering 400 to the post.
    soar.on(
        "GET",
        "/x/api/remote/v1/messages",
        FakeSoar.Reply.ok("{\"ok\":true,\"messages\":[],\"lastSeq\":0}"));
    soar.on(
        "POST",
        "/x/api/remote/v1/messages",
        FakeSoar.Reply.json(400, "{\"ok\":false,\"error\":\"text over 64 KB\"}"));
    NodeHarness h = harness(Map.of(), soar.base() + "/x");
    h.send("{\"text\":\"hi\"}");
    assertThat(h.nextError().error().what()).isEqualTo("SOAR answered 400: text over 64 KB");
    assertThat(soar.requests("POST", "/x/api/remote/v1/messages")).hasSize(1);

    NodeHarness gone = harness(Map.of("operation", "whoami"), soar.base() + "/gone");
    gone.send("{}");
    assertThat(gone.nextError().error().what()).startsWith("SOAR answered 404: ");
  }

  @Test
  void anEmptyMessageIsRefusedBeforeSending() {
    NodeHarness h = harness(Map.of());
    h.send("{\"text\":\"   \"}");
    assertThat(h.nextError().error().what())
        .isEqualTo("There is no text and no attachment to send");
    assertThat(remote.posts()).isEmpty();
  }

  @Test
  void a429IsWaitedOutAndTheMessageSentOnce() {
    remote.faults.add("429");
    NodeHarness h = harness(Map.of());
    h.send("{\"text\":\"hi\"}");
    JsonNode p = h.next("out").payload();
    assertThat(p.path("replies")).hasSize(1);
    assertThat(sleeps).containsExactly(7000L);
    assertThat(remote.posts()).hasSize(2);
    assertThat(remote.toBot()).hasSize(1);
  }

  @Test
  void aMessageStoredThenDroppedIsNotSentAgain() {
    remote.faults.add("drop");
    remote.answers = List.of("Got it");
    NodeHarness h = harness(Map.of());
    h.send("{\"text\":\"pay invoice 17\"}");
    JsonNode p = settle(h).payload();
    assertThat(remote.posts()).hasSize(1);
    assertThat(remote.toBot()).hasSize(1);
    assertThat(p.path("seq").asLong()).isEqualTo(remote.toBot().getFirst().path("seq").asLong());
    assertThat(p.path("text").asString()).isEqualTo("Got it");
    assertThat(p.path("botState").isNull()).isTrue();
  }

  @Test
  void aMessageStoredThenAnswered500IsNotSentAgain() {
    remote.faults.add("500");
    NodeHarness h = harness(Map.of("waitFor", "first"));
    h.send("{\"text\":\"hi\"}");
    JsonNode p = settle(h).payload();
    assertThat(remote.posts()).hasSize(1);
    assertThat(remote.toBot()).hasSize(1);
    assertThat(p.path("text").asString()).isEqualTo("Hello!");
  }

  @Test
  void anEarlierMessageWithTheSameTextIsNotTakenForOurs() {
    NodeHarness h = harness(Map.of("waitFor", "first"));
    h.send("{\"text\":\"hi\"}");
    settle(h);
    remote.faults.add("drop-unstored");
    h.send("{\"text\":\"hi\"}");
    JsonNode p = settle(h).payload();
    assertThat(remote.posts()).hasSize(3); // first ask, the lost one, the one sent again
    assertThat(sleeps).as("a pause before sending again").containsExactly(1000L);
    assertThat(remote.toBot()).hasSize(2);
    assertThat(p.path("seq").asLong()).isEqualTo(remote.toBot().get(1).path("seq").asLong());
  }

  @Test
  void aMessageNotStoredIsSentAgain() {
    remote.faults.add("500-unstored");
    NodeHarness h = harness(Map.of());
    h.send("{\"text\":\"hi\"}");
    JsonNode p = settle(h).payload();
    assertThat(remote.posts()).hasSize(2);
    assertThat(remote.toBot()).hasSize(1);
    assertThat(p.path("timedOut").asBoolean()).isFalse();
  }

  @Test
  void theLastSeqKnownBeforeSendingComesFromTheNodeContext() {
    NodeHarness h = harness(Map.of("waitFor", "first"));
    h.send("{\"text\":\"one\"}");
    long last = settle(h).payload().path("lastSeq").asLong();
    assertThat(remote.polls().getFirst().params()).containsEntry("after", "0");
    int before = remote.polls().size();
    h.send("{\"text\":\"two\"}");
    settle(h);
    assertThat(remote.polls().get(before).params())
        .containsEntry("after", Long.toString(last))
        .containsEntry("limit", String.valueOf(SoarBot.READ_PAGE));
  }

  static int freePort() throws Exception {
    try (var s = new java.net.ServerSocket(0)) {
      return s.getLocalPort();
    }
  }

  @Test
  void aRefusedConnectionIsTriedAgainThenReported() throws Exception {
    NodeHarness h = harness(Map.of(), "http://127.0.0.1:" + freePort());
    h.send("{\"text\":\"hi\"}");
    Message e = h.nextError();
    assertThat(e.error().what()).startsWith("The call to SOAR failed: ConnectException");
    assertThat(sleeps).containsExactly(1000L, 2000L, 4000L, 8000L);
    assertNoKey(h, e);
  }

  @Test
  void aRefusedConnectionIsFineOnceSoarIsUp() throws Exception {
    int port = freePort();
    List<FakeSoar> late = new ArrayList<>();
    SoarClients.sleeper =
        millis -> {
          if (late.isEmpty()) {
            try {
              FakeSoar f = new FakeSoar(port);
              new FakeRemote(f);
              late.add(f);
            } catch (java.io.IOException e) {
              throw new IllegalStateException(e);
            }
          }
        };
    try {
      NodeHarness h = harness(Map.of(), "http://127.0.0.1:" + port);
      h.send("{\"text\":\"hi\"}");
      assertThat(h.next("out").payload().path("text").asString()).isEqualTo("Hello!");
    } finally {
      late.forEach(FakeSoar::close);
    }
  }

  @Test
  void attachmentsAreSentAsMultipart() {
    NodeHarness h = harness(Map.of("attachments", List.of("notes.txt"), "waitFor", "first"));
    h.send(
        h.message("{\"text\":\"see attached\"}")
            .withAttachment("notes.txt", "text/plain", "hello".getBytes(StandardCharsets.UTF_8)));
    settle(h);
    FakeSoar.Seen post = remote.posts().getFirst();
    assertThat(post.headers().get("content-type")).startsWith("multipart/form-data; boundary=");
    String body = new String(post.bodyBytes(), StandardCharsets.UTF_8);
    assertThat(body)
        .contains("name=\"text\"")
        .contains("see attached")
        .contains("name=\"files\"; filename=\"notes.txt\"")
        .contains("Content-Type: text/plain")
        .contains("hello");
    assertThat(remote.toBot().getFirst().path("attachments").get(0).path("name").asString())
        .isEqualTo("notes.txt");
  }

  @Test
  void aMissingAttachmentIsAnError() {
    NodeHarness h = harness(Map.of("attachments", List.of("nope.txt")));
    h.send("{\"text\":\"x\"}");
    assertThat(h.nextError().error().what())
        .isEqualTo("The message has no attachment named nope.txt");
  }

  @Test
  void replyAttachmentsAreDownloadedWhenAsked() {
    byte[] pdf = "%PDF-1.7 fake".getBytes(StandardCharsets.UTF_8);
    remote.answerFiles = Map.of("answer.pdf", pdf);
    NodeHarness h = harness(Map.of("downloadAttachments", true));
    h.send(
        h.message("{\"text\":\"report?\"}")
            .withAttachment("answer.pdf", "text/plain", new byte[1]));
    Message out = settle(h);
    JsonNode a = out.payload().path("replies").get(0).path("attachments").get(0);
    assertThat(a.path("name").asString()).isEqualTo("answer.pdf");
    assertThat(a.path("attachment").asString()).isEqualTo("answer (2).pdf");
    assertThat(out.attachments().get("answer (2).pdf").copyBytes()).isEqualTo(pdf);
    assertThat(out.attachments().get("answer (2).pdf").contentType()).isEqualTo("application/pdf");
    FakeSoar.Seen get = soar.requests("GET", "/api/remote/v1/files/.*").getFirst();
    assertThat(get.headers().get("authorization")).isEqualTo("Bearer " + FakeRemote.KEY);
  }

  @Test
  void replyAttachmentsAreNotDownloadedByDefault() {
    remote.answerFiles = Map.of("answer.pdf", new byte[] {1});
    NodeHarness h = harness(Map.of());
    h.send("{\"text\":\"report?\"}");
    Message out = settle(h);
    assertThat(out.attachments()).isEmpty();
    assertThat(
            out.payload().path("replies").get(0).path("attachments").get(0).path("url").asString())
        .endsWith("/api/remote/v1/files/f1");
    assertThat(soar.requests("GET", "/api/remote/v1/files/.*")).isEmpty();
  }

  @Test
  void aFileAddressOffTheServerIsRefused() {
    for (String bad :
        List.of("http://evil.example/api/remote/v1", soar.base() + "/api/remote/v1/x%2f..")) {
      remote.answerFiles = Map.of("answer.pdf", new byte[] {1});
      remote.fileUrlOverride = bad;
      NodeHarness h = harness(Map.of("downloadAttachments", true));
      h.send("{\"text\":\"report?\"}");
      Message e = settle(h);
      assertThat(e.error()).as(bad).isNotNull();
      assertThat(e.error().what()).containsAnyOf("Refusing to call", "encoded /");
      assertNoKey(h, e);
    }
    assertThat(soar.requests("GET", "/api/remote/v1/files/.*")).isEmpty();
  }

  @Test
  void sendDoesNotWait() {
    NodeHarness h = harness(Map.of("operation", "send", "text", "FYI: {{payload.what}}"));
    h.send("{\"what\":\"deploy done\"}");
    JsonNode p = h.next("out").payload();
    assertThat(p.size()).isEqualTo(2);
    assertThat(p.path("seq").asLong()).isEqualTo(remote.toBot().getFirst().path("seq").asLong());
    assertThat(p.path("messageId").asString()).isEqualTo("m" + p.path("seq").asLong());
    assertThat(remote.posts().getFirst().params()).doesNotContainKey("wait");
    assertThat(remote.posts().getFirst().body().path("text").asString())
        .isEqualTo("FYI: deploy done");
  }

  @Test
  void sendAlsoLooksBeforeSendingAgain() {
    remote.faults.add("drop");
    NodeHarness h = harness(Map.of("operation", "send"));
    h.send("{\"text\":\"once only\"}");
    JsonNode p = h.next("out").payload();
    assertThat(remote.posts()).hasSize(1);
    assertThat(p.path("seq").asLong()).isEqualTo(remote.toBot().getFirst().path("seq").asLong());
  }

  @Test
  void pollReadsAfterTheGivenSeq() {
    NodeHarness h = harness(Map.of("operation", "send"));
    h.send("{\"text\":\"one\"}");
    long seq = h.next("out").payload().path("seq").asLong();
    NodeHarness poll =
        harness(Map.of("operation", "poll", "limit", 50, "resultPath", "payload.poll"));
    poll.send("{\"lastSeq\":" + seq + "}");
    JsonNode p = poll.next("out").payload().path("poll");
    assertThat(p.path("messages")).hasSize(1); // the bot's "Hello!"
    assertThat(p.path("messages").get(0).path("direction").asString()).isEqualTo("from-bot");
    assertThat(remote.polls().getLast().params())
        .containsEntry("after", Long.toString(seq))
        .containsEntry("limit", "50");

    poll.send("{}"); // no lastSeq: from the start
    assertThat(poll.next("out").payload().path("poll").path("messages")).hasSize(2);
    poll.send("{\"lastSeq\":\"soon\"}");
    assertThat(poll.nextError().error().what()).isEqualTo("After seq is not a number: soon");
  }

  @Test
  void whoamiChecksTheKey() {
    NodeHarness h = harness(Map.of("operation", "whoami"));
    h.send("{}");
    JsonNode p = h.next("out").payload();
    assertThat(p.path("bot").asString()).isEqualTo("demo-support");
    assertThat(p.path("caller").asString()).isEqualTo("demo-support-caller");
    assertThat(soar.seen.getFirst().path()).isEqualTo("/api/remote/v1");
  }

  @Test
  void theKeyNeverLeaks() {
    remote.answers = List.of("the key is " + "not here");
    for (Map<String, ?> c :
        List.<Map<String, ?>>of(
            Map.of(),
            Map.of("operation", "send"),
            Map.of("operation", "poll"),
            Map.of("operation", "whoami"))) {
      NodeHarness h = harness(c);
      h.send("{\"text\":\"hi\"}");
      Message m = settle(h);
      assertNoKey(h, m);
    }
    remote.conflict = "terminated";
    NodeHarness h = harness(Map.of());
    h.send("{\"text\":\"hi\"}");
    assertNoKey(h, h.nextError());
  }

  @Test
  void aKeyInAnErrorTextIsBlanked() {
    var e = SoarBot.scrub(new com.modcron.node.NodeError("echo " + FakeRemote.KEY), FakeRemote.KEY);
    assertThat(e.getMessage()).isEqualTo("echo ***");
  }

  @Test
  void validation() {
    DraftView draft =
        new DraftView() {
          public boolean reachableDownstream(String t) {
            return false;
          }

          public boolean reachableUpstream(String t) {
            return false;
          }

          public boolean secretExists(String n) {
            return n.equals("support-key");
          }

          public boolean variableExists(String n) {
            return false;
          }

          public boolean outputWired(String o) {
            return false;
          }
        };
    var ok =
        com.modcron.node.Configs.build(
            SoarBot.Config.class, Map.of("service", "soar", "callerKey", "support-key"));
    assertThat(new SoarBot().validate(ok, draft)).isEmpty();
    var bad =
        com.modcron.node.Configs.build(
            SoarBot.Config.class,
            Map.of("service", "soar", "callerKey", "other", "timeLimit", 601, "text", ""));
    assertThat(new SoarBot().validate(bad, draft))
        .extracting(Problem::field)
        .containsExactlyInAnyOrder("callerKey", "timeLimit", "text");
    var poll =
        com.modcron.node.Configs.build(
            SoarBot.Config.class,
            Map.of(
                "service", "soar", "callerKey", "support-key", "operation", "poll", "limit", 501));
    assertThat(new SoarBot().validate(poll, draft))
        .extracting(Problem::field)
        .containsExactly("limit");
  }

  @Test
  void theTextLimitCountsUtf8Bytes() {
    NodeHarness h = harness(Map.of("operation", "send"));
    h.send("{\"text\":\"" + "é".repeat(32_768) + "\"}"); // 65,536 bytes: allowed
    assertThat(h.next("out").payload().has("seq")).isTrue();
    h.send("{\"text\":\"" + "é".repeat(32_769) + "\"}"); // 32,769 chars but 65,538 bytes
    assertThat(h.nextError().error().what())
        .isEqualTo("The text is longer than SOAR's limit of 64 KB");
    assertThat(remote.posts()).hasSize(1);
  }

  @Test
  void lineBreaksInAnAttachmentTypeCannotAddHeaders() {
    NodeHarness h = harness(Map.of("operation", "send", "attachments", List.of("a.txt")));
    h.send(
        h.message("{\"text\":\"x\"}")
            .withAttachment(
                "a.txt", "text/plain\r\nX-Evil: 1", "hi".getBytes(StandardCharsets.UTF_8)));
    h.next("out");
    String body = new String(remote.posts().getFirst().bodyBytes(), StandardCharsets.UTF_8);
    assertThat(body).contains("Content-Type: text/plainX-Evil: 1\r\n").doesNotContain("\r\nX-Evil");
  }
}
