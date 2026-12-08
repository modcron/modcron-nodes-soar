package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.HttpRequest;
import com.modcron.node.Message;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

class SoarMessageInTest {
  static final String BODY =
      "{\"group\":\"ops\",\"messageId\":\"m1\",\"sender\":\"kim\",\"senderKind\":\"human\","
          + "\"senderDisplayName\":\"Alex Rowe\",\"text\":\"hi\",\"sentAt\":\"2026-12-02T10:00:00Z\","
          + "\"attachments\":[{\"name\":\"fix.png\",\"mimeType\":\"image/png\",\"size\":12,"
          + "\"url\":\"https://soar.example/api/hooks/ops/SECRET/files/f12\"}]}";

  TestHost<SoarMessageIn.Config> started(SoarMessageIn node) {
    var h = new TestHost<>(new SoarMessageIn.Config(null, "/soar/ops-9f3a", List.of("modcron")));
    node.start(h);
    return h;
  }

  static HttpRequest post(String body) {
    return new HttpRequest(
        "POST", "/soar/ops-9f3a", Map.of(), Map.of(), "application/json", body.getBytes());
  }

  @Test
  void listensOnThePathAndEmitsWhatSoarPosts() {
    var h = started(new SoarMessageIn());
    assertThat(h.listenMethod).isEqualTo("POST");
    assertThat(h.listenPath).isEqualTo("/soar/ops-9f3a");
    assertThat(h.every).isNull(); // nothing is polled

    var reply = new TestHost.Reply();
    h.httpHandler.handle(post(BODY), reply);
    assertThat(reply.answer.status()).isEqualTo(200);
    Message m = (Message) h.emitted.getFirst()[1];
    JsonNode p = m.payload();
    assertThat(p.path("from").asString()).isEqualTo("kim");
    assertThat(p.path("fromKind").asString()).isEqualTo("human");
    assertThat(p.path("group").asString()).isEqualTo("ops");
    assertThat(p.path("text").asString()).isEqualTo("hi");
    assertThat(p.path("attachments").get(0).path("id").asString()).isEqualTo("f12");
    assertThat(m.tags()).containsExactly("group");
    assertThat(p.toString()).doesNotContain("SECRET").doesNotContain("url");
  }

  @Test
  void ignoredSendersAreAnsweredButNotSentOn() {
    var h = started(new SoarMessageIn());
    var reply = new TestHost.Reply();
    h.httpHandler.handle(post(BODY.replace("\"kim\"", "\"modcron\"")), reply);
    assertThat(reply.answer.status()).isEqualTo(200);
    assertThat(h.emitted).isEmpty();
  }

  @Test
  void aBackedUpFlowAnswersFlowBusyNotDisabled() {
    var h = started(new SoarMessageIn());
    h.emitRefusal =
        new com.modcron.node.Overloaded(
            "SOAR Message In: the inbox of gate is closed for want of memory; try again later");
    var busy = new TestHost.Reply();
    h.httpHandler.handle(post(BODY), busy);
    assertThat(busy.answer.status()).isEqualTo(503);
    assertThat(busy.answer.headers()).containsEntry("Retry-After", "5");
    assertThat(new String(busy.answer.body(), java.nio.charset.StandardCharsets.UTF_8))
        .contains("\"code\":\"flow-busy\"")
        .doesNotContain("gate");
    assertThat(h.logLines).anyMatch(l -> l.startsWith("warn: ") && l.contains("inbox of gate"));
    h.emitRefusal = null;
    h.disabled = true;
    var off = new TestHost.Reply();
    h.httpHandler.handle(post(BODY), off);
    assertThat(new String(off.answer.body(), java.nio.charset.StandardCharsets.UTF_8))
        .isEqualTo("this trigger is disabled");
    assertThat(off.answer.headers()).doesNotContainKey("Retry-After");
  }

  @Test
  void badBodiesAndADisabledTriggerAreAnsweredWithoutEmitting() {
    var h = started(new SoarMessageIn());
    var bad = new TestHost.Reply();
    h.httpHandler.handle(post("nope"), bad);
    assertThat(bad.answer.status()).isEqualTo(400);
    var arr = new TestHost.Reply();
    h.httpHandler.handle(post("[1]"), arr);
    assertThat(arr.answer.status()).isEqualTo(400);
    h.disabled = true;
    var off = new TestHost.Reply();
    h.httpHandler.handle(post(BODY), off);
    assertThat(off.answer.status()).isEqualTo(503);
    assertThat(h.emitted).isEmpty();
  }

  /** A body that is an object holding an array, nested so that the whole body is this deep. */
  static String nested(int levels) {
    return "{\"text\":" + "[".repeat(levels - 1) + "]".repeat(levels - 1) + "}";
  }

  @Test
  void aBodyNestedDeeperThanTwoHundredLevelsIsAnswered400() {
    var h = started(new SoarMessageIn());
    var ok = new TestHost.Reply();
    h.httpHandler.handle(post(nested(200)), ok);
    assertThat(ok.answer.status()).isEqualTo(200);
    assertThat(h.emitted).hasSize(1);
    var deep = new TestHost.Reply();
    h.httpHandler.handle(post(nested(201)), deep);
    assertThat(deep.answer.status()).isEqualTo(400);
    assertThat(new String(deep.answer.body())).contains("nested deeper than 200 levels");
    assertThat(h.emitted).hasSize(1);
  }

  @Test
  void stopClosesTheRegistration() {
    var node = new SoarMessageIn();
    var h = started(node);
    node.stop(h);
    assertThat(h.registrationClosed).isTrue();
  }

  @Test
  void validates() {
    var node = new SoarMessageIn();
    var d = TestHost.draft(false, false, Set.of());
    assertThat(node.validate(new SoarMessageIn.Config(null, "/soar/x-1a2b", null), d)).isEmpty();
    assertThat(node.validate(new SoarMessageIn.Config(null, "soar", null), d))
        .extracting("field")
        .containsExactly("path");
    assertThat(
            node.validate(
                new SoarMessageIn.Config(null, "/soar/my-group-change-this-secret", null), d))
        .extracting("severity")
        .containsExactly(com.modcron.node.Severity.WARNING);
  }

  @Test
  void anExtraListenerIsUsedAndMustExist() {
    var node = new SoarMessageIn();
    var h = new TestHost<>(new SoarMessageIn.Config("public", "/soar/a-1", null));
    node.start(h);
    assertThat(h.listenerName).isEqualTo("public");
    var h2 = new TestHost<>(new SoarMessageIn.Config("", "/soar/a-1", null));
    node.start(h2);
    assertThat(h2.listenerName).isNull();
    var h3 = new TestHost<>(new SoarMessageIn.Config("Public", "/soar/a-1", null));
    node.start(h3);
    assertThat(h3.listenerName).isEqualTo("Public"); // names are matched exactly, not lowercased
  }
}
