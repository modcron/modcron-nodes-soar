package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.HttpRequest;
import com.modcron.node.Overloaded;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.ZoneOffset;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * SOAR Bot In while the flow is backed up: 503 with Retry-After and the code flow-busy (not the
 * disabled answer), and the post's seq is not kept as seen, so SOAR's next try is sent on.
 */
class SoarBotInBusyTest {

  static HttpRequest signedPost(String body) throws Exception {
    long ts = SoarBotInTest.NOW.getEpochSecond();
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    return new HttpRequest(
        "POST",
        SoarBotInTest.PATH,
        Map.of(),
        Map.of(
            "content-type", java.util.List.of("application/json"),
            "x-soar-timestamp", java.util.List.of(Long.toString(ts)),
            "x-soar-signature",
                java.util.List.of(
                    SoarBotInTest.sign(SoarBotInTest.SECRET, Long.toString(ts), bytes))),
        "application/json",
        bytes);
  }

  @Test
  void aBackedUpFlowAnswersFlowBusyAndTheNextTryIsSentOn() throws Exception {
    var host = new TestHost<>(new SoarBotIn.Config(null, SoarBotInTest.PATH, "support-signing"));
    host.secrets.put("support-signing", SoarBotInTest.SECRET);
    host.clock = Clock.fixed(SoarBotInTest.NOW, ZoneOffset.UTC);
    var node = new SoarBotIn();
    node.start(host);
    host.emitRefusal =
        new Overloaded(
            "SOAR Bot In: the inbox of gate is closed for want of memory; try again later");
    var busy = new TestHost.Reply();
    host.httpHandler.handle(signedPost(SoarBotInTest.body(7)), busy);
    assertThat(busy.answer.status()).isEqualTo(503);
    assertThat(busy.answer.headers()).containsEntry("Retry-After", "5");
    assertThat(new String(busy.answer.body(), StandardCharsets.UTF_8))
        .contains("\"code\":\"flow-busy\"")
        .doesNotContain("gate");
    assertThat(host.logLines).anyMatch(l -> l.startsWith("warn: ") && l.contains("inbox of gate"));

    host.emitRefusal = null; // SOAR's next try of the same post
    var again = new TestHost.Reply();
    host.httpHandler.handle(signedPost(SoarBotInTest.body(7)), again);
    assertThat(again.answer.status()).isEqualTo(200);
    assertThat(host.emitted).hasSize(1);

    host.disabled = true; // a disabled trigger keeps its own answer
    var off = new TestHost.Reply();
    host.httpHandler.handle(signedPost(SoarBotInTest.body(8)), off);
    assertThat(new String(off.answer.body(), StandardCharsets.UTF_8))
        .isEqualTo("this trigger is disabled");
    assertThat(off.answer.headers()).doesNotContainKey("Retry-After");
    node.stop(host);
  }
}
