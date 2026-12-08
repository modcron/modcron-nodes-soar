package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Context;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.node.ObjectNode;

/** what SOAR Bot reads from a conversation, and what it remembers of it. */
class SoarBotReadingTest extends SoarTestBase {
  static SoarBot.Config config(String operation, String text, String after) {
    return new SoarBot.Config(
        "soar", "key", operation, text, null, null, null, null, null, after, 10, null);
  }

  @Test
  void aSendWorksInAConversationWhosePagesOfFiveHundredMessagesWouldPass10MB() throws Exception {
    FakeRemote remote = new FakeRemote(soar);
    String longText = "x".repeat(22 * 1024);
    for (int i = 0; i < 600; i++) {
      ObjectNode m = FakeSoar.J.createObjectNode();
      m.put("seq", 10 + i)
          .put("messageId", "m" + i)
          .put("direction", i % 2 == 0 ? "to-bot" : "from-bot")
          .put("from", "x")
          .put("text", longText)
          .put("sentAt", "2026-12-02T17:50:13Z");
      m.putArray("attachments");
      remote.messages.add(m);
    }
    remote.nextSeq = 10_000;
    var h = host(config("send", "hello", null));
    h.secrets.put("key", FakeRemote.KEY);
    new SoarBot().onMessage(TestMessage.of("{}"), h);
    assertThat(remote.posts()).hasSize(1);
    assertThat(h.context(Context.Level.NODE).get("lastSeq:soar:key").asLong())
        .isGreaterThanOrEqualTo(10_000);
  }

  @Test
  void aPollWithAnAfterFromTheFutureDoesNotMoveTheKeptSeq() throws Exception {
    FakeRemote remote = new FakeRemote(soar);
    var h = host(config("poll", null, "{{payload.lastSeq}}"));
    h.secrets.put("key", FakeRemote.KEY);
    new SoarBot().onMessage(TestMessage.of("{\"lastSeq\": 99999999}"), h);
    assertThat(h.context(Context.Level.NODE).get("lastSeq:soar:key")).isNull();

    // So the look before a resend still sees the message that was stored but answered 500.
    var send = host(config("send", "hello", null));
    send.secrets.put("key", FakeRemote.KEY);
    send.contexts.putAll(h.contexts);
    remote.faults.add("500");
    new SoarBot().onMessage(TestMessage.of("{}"), send);
    assertThat(remote.toBot()).hasSize(1);
    assertThat(remote.posts()).hasSize(1);
  }
}
