package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Message;
import com.modcron.nodes.soar.FakeSoar.Reply;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

class SoarMessagesTest extends SoarTestBase {
  static SoarMessages.Config group(String group, String text, List<String> attachments) {
    return new SoarMessages.Config(
        "soar",
        "send-to-group",
        group,
        null,
        null,
        "key",
        "modcron",
        text,
        attachments,
        null,
        null,
        null);
  }

  static SoarMessages.Config bot(String bot, String hook, String text) {
    return new SoarMessages.Config(
        "soar",
        "send-to-bot",
        null,
        bot,
        hook,
        "key",
        "{{payload.who}}",
        text,
        null,
        null,
        null,
        null);
  }

  static SoarMessages.Config download(String group, String id, String name) {
    return new SoarMessages.Config(
        "soar", "download-file", group, null, null, "key", null, null, null, id, name, null);
  }

  @Test
  void postsIntoAGroupWithTheSecretInThePath() throws Exception {
    soar.on(
        "POST",
        "/api/hooks/demo-ops-alerts/KEY-123",
        ok("{\"ok\":true,\"messageId\":\"m9\",\"seq\":88}"));
    JsonNode r =
        result(
            new SoarMessages(),
            group("demo-ops-alerts", "Build {{payload.n}} done", null),
            "{\"n\":42}");
    assertThat(r.path("messageId").asString()).isEqualTo("m9");
    var seen = soar.seen.getFirst();
    assertThat(seen.headers()).doesNotContainKey("authorization");
    assertThat(seen.body().path("sender").asString()).isEqualTo("modcron");
    assertThat(seen.body().path("text").asString()).isEqualTo("Build 42 done");
  }

  @Test
  void sendsAnEventToABotHookWithABearerSecret() throws Exception {
    soar.on(
        "POST", "/api/hooks/bot/my-bot/github", ok("{\"ok\":true,\"messageId\":\"m1\",\"seq\":5}"));
    JsonNode r =
        result(new SoarMessages(), bot("my-bot", "github", "pushed"), "{\"who\":\"octo\"}");
    assertThat(r.path("seq").asInt()).isEqualTo(5);
    var seen = soar.seen.getFirst();
    assertThat(seen.headers().get("authorization")).isEqualTo("Bearer KEY-123");
    assertThat(seen.path()).doesNotContain("KEY-123");
    assertThat(seen.body().path("sender").asString()).isEqualTo("octo");
  }

  @Test
  void sendsAttachmentsAsBase64() throws Exception {
    soar.on("POST", "/api/hooks/g/KEY-123", ok("{\"ok\":true,\"messageId\":\"m\",\"seq\":1}"));
    Message in =
        TestMessage.of("{}")
            .withAttachment("a.txt", "text/plain", "hello".getBytes(StandardCharsets.UTF_8))
            .withAttachment("b.bin", "application/octet-stream", new byte[] {1, 2});
    run(new SoarMessages(), group("g", "see", List.of("a.txt")), in);
    var atts = soar.seen.getFirst().body().path("attachments");
    assertThat(atts).hasSize(1);
    assertThat(atts.get(0).path("name").asString()).isEqualTo("a.txt");
    assertThat(atts.get(0).path("mimeType").asString()).isEqualTo("text/plain");
    assertThat(atts.get(0).path("data").asString()).isEqualTo("aGVsbG8=");
    soar.seen.clear();
    run(new SoarMessages(), group("g", "all", List.of("*")), in);
    assertThat(soar.seen.getFirst().body().path("attachments")).hasSize(2);
    assertThatThrownBy(() -> run(new SoarMessages(), group("g", "x", List.of("nope")), in))
        .hasMessageContaining("no attachment named nope");
  }

  @Test
  void downloadsAFileOfTheGroupAsAnAttachment() throws Exception {
    soar.on(
        "GET",
        "/api/hooks/g/KEY-123/files/f12",
        s -> new Reply(200, new byte[] {9, 8, 7}, java.util.Map.of("Content-Type", "image/png")));
    Message out =
        run(
            new SoarMessages(),
            download("g", "{{payload.id}}", "pic.png"),
            TestMessage.of("{\"id\":\"f12\"}"));
    assertThat(out.attachments().get("pic.png").copyBytes()).containsExactly(9, 8, 7);
    assertThat(out.attachments().get("pic.png").contentType()).isEqualTo("image/png");
    assertThat(out.payload().path("size").asInt()).isEqualTo(3);
  }

  @Test
  void aWrongSecretIsOneAnonymous404() {
    soar.on("POST", "/api/hooks/g/KEY-123", Reply.error(404, "not found"));
    assertThatThrownBy(() -> result(new SoarMessages(), group("g", "hi", null), "{}"))
        .hasMessage("SOAR answered 404: not found");
  }

  @Test
  void rateLimitOfABotHookIsRetriedThenReported() {
    soar.on(
        "POST",
        "/api/hooks/bot/b/h",
        s ->
            new Reply(
                429,
                "{\"ok\":false,\"error\":\"rate limit\"}".getBytes(),
                java.util.Map.of("Retry-After", "2")));
    assertThatThrownBy(() -> result(new SoarMessages(), bot("b", "h", "x"), "{\"who\":\"w\"}"))
        .hasMessage("SOAR answered 429: rate limit");
    assertThat(soar.seen).hasSize(5);
  }

  @Test
  void aMessageIsNotPostedAgainAfterA503() {
    soar.on("POST", "/api/hooks/g/KEY-123", Reply.error(503, "upstream timed out"));
    assertThatThrownBy(() -> result(new SoarMessages(), group("g", "hi", null), "{}"))
        .hasMessage(
            "SOAR answered 503: upstream timed out; the request may or may not have been carried"
                + " out (not repeated, as it is not safe to repeat)");
    assertThat(soar.requests("POST", "/api/hooks/g/KEY-123")).hasSize(1);
  }

  @Test
  void refusesWhatSoarWouldRefuse() {
    var node = new SoarMessages();
    assertThatThrownBy(() -> result(node, group("g", "  ", null), "{}"))
        .hasMessageContaining("no text");
    assertThatThrownBy(() -> result(node, group("g", "x".repeat(70_000), null), "{}"))
        .hasMessageContaining("64 KB");
    assertThatThrownBy(() -> result(node, group(null, "x", null), "{}"))
        .hasMessageContaining("no group");
    assertThatThrownBy(() -> result(node, bot("b", null, "x"), "{\"who\":\"w\"}"))
        .hasMessageContaining("no bot webhook");
    assertThat(soar.seen).isEmpty();
  }

  @Test
  void aMissingSecretIsAnErrorThatNamesItButNeverShowsValues() {
    var h = new TestHost<>(group("g", "x", null));
    h.services.put("soar", new SoarService(soar.base()));
    assertThatThrownBy(() -> new SoarMessages().onMessage(TestMessage.of("{}"), h))
        .hasMessageContaining("no secret named key");
    var h2 = new TestHost<>(group("g", "x", null));
    h2.secrets.put("key", "s");
    assertThatThrownBy(() -> new SoarMessages().onMessage(TestMessage.of("{}"), h2))
        .hasMessageContaining("no service named soar");
  }

  @Test
  void validatesTheConfig() {
    var node = new SoarMessages();
    var d = TestHost.draft(false, false, Set.of("key"));
    assertThat(node.validate(group("g", "x", null), d)).isEmpty();
    assertThat(node.validate(group(null, "", null), d))
        .extracting("field")
        .contains("group", "text");
    assertThat(node.validate(bot("b", null, "x"), d)).extracting("field").containsExactly("hook");
    assertThat(node.validate(group("g", "x", null), TestHost.draft(false, false, Set.of())))
        .extracting("severity")
        .containsExactly(com.modcron.node.Severity.WARNING);
  }
}
