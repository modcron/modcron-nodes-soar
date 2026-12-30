package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Attachment;
import com.modcron.testing.NodeHarness;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** The message body streamed as it is sent: exactly the JSON it stands for, of the length given. */
class StreamedBodyTest {

  record Bytes(String name, String contentType, byte[] data) implements Attachment {
    public long size() {
      return data.length;
    }

    public String checksum() {
      return "";
    }

    public InputStream openStream() {
      return new java.io.ByteArrayInputStream(data);
    }

    public ByteBuffer asReadOnlyBuffer() {
      return ByteBuffer.wrap(data).asReadOnlyBuffer();
    }

    public byte[] copyBytes() {
      return data.clone();
    }

    public byte[] bytesDoNotModify() {
      return data;
    }
  }

  @Test
  void theStreamIsTheJsonItStandsForOfTheLengthGiven() throws Exception {
    Random r = new Random(7);
    List<Attachment> files = new ArrayList<>();
    for (int size : new int[] {0, 1, 2, 3, 3071, 3072, 3073, 100_000}) {
      byte[] d = new byte[size];
      r.nextBytes(d);
      files.add(new Bytes("f\"" + size + "é.bin", size % 2 == 0 ? null : "a/b", d));
    }
    Integration.Body body = Integration.body("hé \"quoted\"\n", "demo-user", files);
    byte[] sent;
    try (InputStream in = body.open()) {
      sent = in.readAllBytes();
    }
    assertThat((long) sent.length).isEqualTo(body.length());
    JsonNode j = FakeSoar.J.readTree(sent);
    assertThat(j.path("text").asString()).isEqualTo("hé \"quoted\"\n");
    assertThat(j.path("sender").asString()).isEqualTo("demo-user");
    assertThat(j.path("attachments")).hasSize(files.size());
    for (int i = 0; i < files.size(); i++) {
      JsonNode a = j.path("attachments").get(i);
      assertThat(a.path("name").asString()).isEqualTo(files.get(i).name());
      assertThat(a.has("mimeType")).isEqualTo(files.get(i).contentType() != null);
      assertThat(Base64.getDecoder().decode(a.path("data").asString()))
          .isEqualTo(files.get(i).bytesDoNotModify());
    }
    // A second try gets the same body afresh.
    try (InputStream in = body.open()) {
      assertThat(in.readAllBytes()).isEqualTo(sent);
    }
  }

  @Test
  void textAloneIsTheRecordedBody() throws Exception {
    JsonNode recorded = Recorded.fixture("bot-message-send").path("request").path("body");
    Integration.Body body =
        Integration.body(recorded.path("text").asString(), recorded.path("sender").asString(), List.of());
    try (InputStream in = body.open()) {
      assertThat(FakeSoar.J.readTree(in.readAllBytes())).isEqualTo(recorded);
    }
  }

  @Test
  void aSentMessageWhoseAnswerCannotBeReadSaysItMayHaveBeenCarriedOut() throws Exception {
    try (FakeSoar soar = Recorded.standIn()) {
      soar.on(
          "POST",
          Recorded.API + "/bots/demo-bot/messages",
          new FakeSoar.Reply(200, "not json".getBytes(), Map.of("Content-Type", "text/plain")));
      try (NodeHarness h =
          NodeHarness.of(SoarIntegrationBot.class)
              .config(Map.of("service", "soar", "bot", "demo-bot", "sender", "demo-user", "text", "hi"))
              .service("soar", new SoarIntegrationService(soar.base(), Recorded.KEY))
              .start()) {
        h.send("{}");
        assertThat(h.nextError().error().what()).contains("may or may not have been carried out");
        assertThat(soar.requests("POST", Recorded.API + "/bots/demo-bot/messages")).hasSize(1);
      }
    }
  }

  @Test
  void aFileOverSoarsLimitIsRefusedInWordsBeforeAnythingIsSent() throws Exception {
    try (FakeSoar soar = Recorded.standIn()) {
      soar.on("POST", Recorded.API + "/bots/demo-bot/messages", Recorded.keyedReply("bot-message-send"));
      try (NodeHarness h =
          NodeHarness.of(SoarIntegrationBot.class)
              .config(
                  Map.of("service", "soar", "bot", "demo-bot", "sender", "demo-user", "text", "hi",
                      "attachments", List.of("*")))
              .service("soar", new SoarIntegrationService(soar.base(), Recorded.KEY))
              .start()) {
        h.send(h.message("{}").withAttachment("big.bin", "a/b", new byte[(20 << 20) + 1]));
        assertThat(h.nextError().error().what())
            .isEqualTo(
                "Not sent: the attachment big.bin is 20.0 MB, more than SOAR's limit of 20 MB a"
                    + " file");
        assertThat(soar.requests("POST", Recorded.API + "/bots/demo-bot/messages")).isEmpty();
      }
    }
  }

  @Test
  void aWaitAnswerOverItsCapSaysTheMessageMayHaveBeenCarriedOut() throws Exception {
    try (FakeSoar soar = Recorded.standIn()) {
      String big =
          "{\"ok\":true,\"seq\":9,\"replies\":[{\"text\":\""
              + "x".repeat((int) Integration.WAIT_ANSWER_CAP)
              + "\"}]}";
      soar.on("POST", Recorded.API + "/bots/demo-bot/messages", FakeSoar.Reply.ok(big));
      try (NodeHarness h =
          NodeHarness.of(SoarIntegrationBot.class)
              .config(
                  Map.of("service", "soar", "bot", "demo-bot", "sender", "demo-user", "text", "hi",
                      "waitSeconds", 30))
              .service("soar", new SoarIntegrationService(soar.base(), Recorded.KEY))
              .start()) {
        h.send("{}");
        assertThat(h.nextError().error().what())
            .contains("larger than 2 MB")
            .contains("may or may not have been carried out");
        assertThat(soar.requests("POST", Recorded.API + "/bots/demo-bot/messages")).hasSize(1);
      }
    }
  }

  /** The answer to a send that does not wait is read up to 64 KB, as the README says. */
  @Test
  void aSendAnswerOverItsCapSaysTheMessageMayHaveBeenCarriedOut() throws Exception {
    try (FakeSoar soar = Recorded.standIn()) {
      String big =
          "{\"ok\":true,\"seq\":9,\"pad\":\"" + "x".repeat((int) Integration.SEND_ANSWER_CAP) + "\"}";
      soar.on("POST", Recorded.API + "/bots/demo-bot/messages", FakeSoar.Reply.ok(big));
      try (NodeHarness h =
          NodeHarness.of(SoarIntegrationBot.class)
              .config(Map.of("service", "soar", "bot", "demo-bot", "sender", "demo-user", "text", "hi"))
              .service("soar", new SoarIntegrationService(soar.base(), Recorded.KEY))
              .start()) {
        h.send("{}");
        assertThat(h.nextError().error().what())
            .contains("larger than 65536 bytes")
            .contains("may or may not have been carried out");
        assertThat(soar.requests("POST", Recorded.API + "/bots/demo-bot/messages")).hasSize(1);
      }
    }
  }
}
