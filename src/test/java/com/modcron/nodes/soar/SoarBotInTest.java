package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Context;
import com.modcron.node.HttpReply;
import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** SOAR Bot In in a real engine (NodeHarness): signed reply webhooks of a remote caller. */
class SoarBotInTest {
  static final String SECRET = "whsec-test-0123456789";
  static final Instant NOW = Instant.parse("2026-12-02T18:00:00Z");
  static final String PATH = "/soar/support-replies";

  NodeHarness h;

  @AfterEach
  void close() {
    if (h != null) {
      h.close();
    }
  }

  NodeHarness start(boolean withSecret) {
    var b =
        NodeHarness.of(SoarBotIn.class)
            .config(Map.of("path", PATH, "signingSecret", "support-signing"))
            .startingAt(NOW);
    if (withSecret) {
      b.secret("support-signing", SECRET);
    }
    h = b.start();
    return h;
  }

  static String body(long seq) {
    return "{\"event\":\"message\",\"bot\":\"demo-support\",\"caller\":\"demo-support-caller\",\"seq\":"
        + seq
        + ",\"messageId\":\"m"
        + seq
        + "\",\"direction\":\"from-bot\",\"from\":\"demo-support\",\"text\":\"Of course!\","
        + "\"sentAt\":\"2026-12-02T17:50:13Z\",\"attachments\":[]}";
  }

  static String sign(String secret, String ts, byte[] body) throws Exception {
    Mac m = Mac.getInstance("HmacSHA256");
    m.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
    m.update((ts + ".").getBytes(StandardCharsets.UTF_8));
    return "sha256=" + HexFormat.of().formatHex(m.doFinal(body));
  }

  HttpReply post(String body, Long ts, String signature) {
    Map<String, String> headers = new LinkedHashMap<>();
    headers.put("Content-Type", "application/json");
    headers.put("User-Agent", "soar-remote");
    if (ts != null) {
      headers.put("X-SOAR-Timestamp", Long.toString(ts));
    }
    if (signature != null) {
      headers.put("X-SOAR-Signature", signature);
    }
    return h.http(
        "POST", PATH, headers, body.getBytes(StandardCharsets.UTF_8), Duration.ofSeconds(10));
  }

  HttpReply signed(String body, long ts) throws Exception {
    return post(body, ts, sign(SECRET, Long.toString(ts), body.getBytes(StandardCharsets.UTF_8)));
  }

  @Test
  void aSignedReplyIsEmittedAsReceived() throws Exception {
    start(true);
    String body = body(4713);
    HttpReply r = signed(body, NOW.getEpochSecond());
    assertThat(r.status()).isEqualTo(200);
    var m = h.next("out");
    assertThat(m.payload()).isEqualTo(SoarClient.JSON.readTree(body));
    assertThat(m.tags()).containsExactly("soar-bot-reply");
  }

  @Test
  void aBodyNestedDeeperThanTwoHundredLevelsIsAnswered400() throws Exception {
    start(true);
    long ts = NOW.getEpochSecond();
    assertThat(signed(nested(200), ts).status()).isEqualTo(200);
    h.next("out");
    HttpReply r = signed(nested(201), ts);
    assertThat(r.status()).isEqualTo(400);
    assertThat(new String(r.body(), StandardCharsets.UTF_8))
        .contains("nested deeper than 200 levels");
    h.expectNothing(Duration.ofMillis(100));
  }

  /** A body that is an object holding an array, nested so that the whole body is this deep. */
  static String nested(int levels) {
    return "{\"seq\":"
        + System.nanoTime()
        + ",\"text\":"
        + "[".repeat(levels - 1)
        + "]".repeat(levels - 1)
        + "}";
  }

  @Test
  void aWrongOrMissingSignatureIs401() throws Exception {
    start(true);
    String body = body(1);
    long ts = NOW.getEpochSecond();
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    assertThat(post(body, ts, sign("other-secret", Long.toString(ts), bytes)).status())
        .isEqualTo(401);
    assertThat(post(body, ts, null).status()).isEqualTo(401);
    assertThat(post(body, null, sign(SECRET, Long.toString(ts), bytes)).status()).isEqualTo(401);
    assertThat(post(body, ts, "sha256=").status()).isEqualTo(401);
    assertThat(post(body, ts, sign(SECRET, Long.toString(ts), bytes).substring(7)).status())
        .as("without the sha256= prefix")
        .isEqualTo(401);
    // Signed for another timestamp, or another body.
    assertThat(post(body, ts, sign(SECRET, Long.toString(ts - 1), bytes)).status()).isEqualTo(401);
    assertThat(post(body(2), ts, sign(SECRET, Long.toString(ts), bytes)).status()).isEqualTo(401);
    h.expectNothing(Duration.ofMillis(100));
  }

  /**
   * A refused post is said in the node log, why and with the secret's name but never the secret:
   * once at first, then at most once in ten seconds with a count of those in between.
   */
  @Test
  void aRefusedPostIsSaidInTheNodeLogAtMostOnceInTenSeconds() throws Exception {
    start(true);
    String body = body(1);
    long ts = NOW.getEpochSecond();
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    String wrong = sign("other-secret", Long.toString(ts), bytes);
    assertThat(post(body, ts, wrong).status()).isEqualTo(401);
    assertThat(warns()).hasSize(1);
    assertThat(warns().get(0))
        .contains("A post was refused (401), checked with the secret 'support-signing'")
        .contains(SoarBotIn.WRONG_SIGNATURE)
        .doesNotContain(SECRET)
        .doesNotContain(wrong.substring(7));
    assertThat(post(body, ts, null).status()).isEqualTo(401);
    assertThat(post(body, null, wrong).status()).isEqualTo(401);
    h.advance(Duration.ofSeconds(SoarBotIn.LOG_EVERY_SECONDS - 1));
    assertThat(post(body, ts, wrong).status()).isEqualTo(401);
    assertThat(warns()).hasSize(1);
    h.advance(Duration.ofSeconds(1));
    // Signed with the right secret, but 310 s old by the engine's clock now.
    assertThat(signed(body, ts - SoarBotIn.WINDOW_SECONDS).status()).isEqualTo(401);
    assertThat(warns()).hasSize(2);
    assertThat(warns().get(1))
        .contains("its timestamp is " + (SoarBotIn.WINDOW_SECONDS + 10) + " s behind")
        .endsWith("(3 more refused since the last line)");
    h.expectNothing(Duration.ofMillis(100));
  }

  java.util.List<String> warns() {
    return h.log().stream().filter(l -> l.contains("A post was refused")).toList();
  }

  @Test
  void anOldOrFutureTimestampIs401() throws Exception {
    start(true);
    long now = NOW.getEpochSecond();
    assertThat(signed(body(1), now - 301).status()).isEqualTo(401);
    assertThat(signed(body(2), now + 301).status()).isEqualTo(401);
    h.expectNothing(Duration.ofMillis(100));
    assertThat(signed(body(3), now - 300).status()).isEqualTo(200);
    assertThat(signed(body(4), now + 299).status()).isEqualTo(200);
    assertThat(h.next("out").payload().path("seq").asLong()).isEqualTo(3);
    assertThat(h.next("out").payload().path("seq").asLong()).isEqualTo(4);
  }

  @Test
  void theWindowFollowsTheEngineClock() throws Exception {
    start(true);
    long ts = NOW.getEpochSecond();
    h.advance(Duration.ofMinutes(10));
    assertThat(signed(body(1), ts).status()).isEqualTo(401);
    assertThat(signed(body(1), ts + 600).status()).isEqualTo(200);
  }

  @Test
  void aRepeatedSeqIsAnsweredButNotSentOn() throws Exception {
    start(true);
    long now = NOW.getEpochSecond();
    assertThat(signed(body(4713), now).status()).isEqualTo(200);
    assertThat(signed(body(4713), now + 2).status()).isEqualTo(200); // SOAR's try after 2 s
    assertThat(signed(body(4713), now + 8).status()).isEqualTo(200); // and after 8 s
    assertThat(signed(body(4716), now + 9).status()).isEqualTo(200);
    assertThat(h.next("out").payload().path("seq").asLong()).isEqualTo(4713);
    assertThat(h.next("out").payload().path("seq").asLong()).isEqualTo(4716);
    h.expectNothing(Duration.ofMillis(200));
    JsonNode seen = h.context(Context.Level.NODE).get(SoarBotIn.SEEN);
    assertThat(seen).hasSize(2);
  }

  @Test
  void onlyTheLastSeqsAreKept() {
    var ctx = new java.util.HashMap<String, JsonNode>();
    Context c =
        new Context() {
          public JsonNode get(String k) {
            return ctx.get(k);
          }

          public void set(String k, JsonNode v) {
            ctx.put(k, v);
          }

          public void delete(String k) {
            ctx.remove(k);
          }

          public JsonNode update(String k, java.util.function.UnaryOperator<JsonNode> f) {
            JsonNode v = f.apply(ctx.get(k));
            ctx.put(k, v);
            return v;
          }

          public java.util.Set<String> keys() {
            return ctx.keySet();
          }
        };
    for (long s = 1; s <= SoarBotIn.KEEP_SEQS + 10; s++) {
      assertThat(SoarBotIn.firstTime(c, s)).isTrue();
    }
    assertThat(ctx.get(SoarBotIn.SEEN)).hasSize(SoarBotIn.KEEP_SEQS);
    assertThat(SoarBotIn.firstTime(c, SoarBotIn.KEEP_SEQS + 10)).isFalse();
    assertThat(SoarBotIn.firstTime(c, 1)).as("forgotten").isTrue();
  }

  @Test
  void aSignedBodyThatIsNotAnObjectIs400() throws Exception {
    start(true);
    assertThat(signed("nope", NOW.getEpochSecond()).status()).isEqualTo(400);
    assertThat(signed("[1]", NOW.getEpochSecond()).status()).isEqualTo(400);
    h.expectNothing(Duration.ofMillis(100));
  }

  @Test
  void withoutTheSigningSecretEveryPostIsRefused() throws Exception {
    start(false);
    assertThat(signed(body(1), NOW.getEpochSecond()).status()).isEqualTo(503);
    h.expectNothing(Duration.ofMillis(100));
    assertThat(String.join("\n", h.log())).contains("no signing secret");
  }

  @Test
  void aDisabledTriggerAnswers503AndTakesTheRepeat() throws Exception {
    start(true);
    h.disable();
    assertThat(signed(body(9), NOW.getEpochSecond()).status()).isEqualTo(503);
    h.enable();
    assertThat(signed(body(9), NOW.getEpochSecond() + 2).status()).isEqualTo(200);
    assertThat(h.next("out").payload().path("seq").asLong()).isEqualTo(9);
  }

  @Test
  void validationNeedsAPathAndASigningSecret() {
    var p =
        new SoarBotIn()
            .validate(
                new SoarBotIn.Config(null, "no-slash", " "),
                new com.modcron.node.DraftView() {
                  public boolean reachableDownstream(String t) {
                    return false;
                  }

                  public boolean reachableUpstream(String t) {
                    return false;
                  }

                  public boolean secretExists(String n) {
                    return false;
                  }

                  public boolean variableExists(String n) {
                    return false;
                  }

                  public boolean outputWired(String o) {
                    return false;
                  }
                });
    assertThat(p)
        .extracting(com.modcron.node.Problem::field)
        .containsExactly("path", "signingSecret");
  }

  @Test
  void aNullBodyIsSignedAsAnEmptyOne() throws Exception {
    long ts = NOW.getEpochSecond();
    String sig = sign(SECRET, Long.toString(ts), new byte[0]);
    var request =
        new com.modcron.node.HttpRequest(
            "POST",
            PATH,
            Map.of(),
            Map.of(
                "x-soar-timestamp", java.util.List.of(Long.toString(ts)),
                "x-soar-signature", java.util.List.of(sig)),
            "application/json",
            null);
    assertThat(SoarBotIn.refusal(SECRET, request, ts)).isNull();
  }
}
