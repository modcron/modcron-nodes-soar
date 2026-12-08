package com.modcron.nodes.soar;

import com.modcron.kit.testing.SmallServer;
import com.modcron.node.Field;
import com.modcron.node.Message;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * The limit test's work, run by {@link LimitTest} in a JVM of its own at 128 MB, the smallest
 * server: in a real engine with working memory sized as a server sizes it ({@link SmallServer}),
 * two SOAR Bot (integration) nodes wait at once, each for a reply of 1 MiB (16 replies of 64 KiB,
 * SOAR's longest text). The stand-in SOAR answers {@code GET /capabilities} with the recorded file
 * and each send with the recorded waited answer, its replies made 1 MiB, after holding both sends
 * until both have arrived. Each node must end in a result or a refusal in words, never an exit.
 * Prints what arrived; exits 0 when both came with all 16 replies or a refusal in words; 1
 * otherwise.
 */
public final class TwoBotsAtTheLimit {
  static final int REPLIES = 16;
  static final int TEXT = 64 * 1024;

  private TwoBotsAtTheLimit() {}

  /** Sends one Modcron message at start. */
  @NodeType(id = "soar-limit-once", name = "Once", category = "triggers")
  public static class Once implements TriggerNode<Once.Config> {
    public record Config(@Field String note) {}

    @Override
    public void start(TriggerHost<Config> host) {
      Thread.ofVirtual()
          .start(() -> host.emit("out", host.newMessage(host.json().objectNode().put("go", 1))));
    }
  }

  /** Puts an error's words in the payload, for the sink. */
  @NodeType(id = "soar-limit-words", name = "Words", category = "general")
  public static class Words implements ProcessNode<Words.Config> {
    public record Config(@Field String note) {}

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) {
      String what = in.error() == null ? "(no error)" : in.error().what();
      return Outputs.to("out", in.withPayload(host.json().objectNode().put("refused", what)));
    }
  }

  /** The recorded waited answer with its replies made 1 MiB. */
  static byte[] bigAnswer() {
    ObjectNode a = (ObjectNode) Recorded.json("wait-answer.json");
    JsonNode template = a.path("replies").get(1);
    ArrayNode replies = a.putArray("replies");
    String text = "x".repeat(TEXT);
    for (int i = 0; i < REPLIES; i++) {
      ObjectNode r = ((ObjectNode) template).deepCopy();
      r.put("seq", 10 + i).put("messageId", "m" + (10 + i)).put("text", text);
      replies.add(r);
    }
    return FakeSoar.J.writeValueAsBytes(a);
  }

  static void answer(HttpExchange ex, int status, byte[] body) throws IOException {
    ex.getResponseHeaders().add("Content-Type", "application/json");
    ex.sendResponseHeaders(status, body.length);
    ex.getResponseBody().write(body);
    ex.close();
  }

  public static void main(String[] args) throws Exception {
    System.out.println("Heap: " + (Runtime.getRuntime().maxMemory() >> 20) + " MB");
    byte[] capabilities = Recorded.bytes("capabilities.json");
    byte[] big = bigAnswer();
    CountDownLatch both = new CountDownLatch(2);
    HttpServer soar = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    soar.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    soar.createContext(
        "/",
        ex -> {
          ex.getRequestBody().readAllBytes();
          String path = ex.getRequestURI().getPath();
          if (!("Bearer " + Recorded.KEY).equals(ex.getRequestHeaders().getFirst("Authorization"))) {
            answer(ex, 401, "{\"ok\":false,\"error\":\"invalid integration key\"}".getBytes());
          } else if (path.endsWith("/capabilities")) {
            answer(ex, 200, capabilities);
          } else if (ex.getRequestMethod().equals("POST") && path.endsWith("/messages")) {
            both.countDown();
            try {
              both.await(30, TimeUnit.SECONDS); // both nodes wait at once
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            answer(ex, 200, big);
          } else {
            answer(ex, 404, "{\"ok\":false,\"error\":\"no such thing\"}".getBytes());
          }
        });
    soar.start();
    boolean ok;
    try (SmallServer server =
        SmallServer.start(
            SoarIntegrationBot.class, SoarIntegrationService.class, Once.class, Words.class)) {
      System.out.println("Working memory: " + (server.workBytes() >> 20) + " MiB");
      server.service(
          "soar",
          new SoarIntegrationService("http://127.0.0.1:" + soar.getAddress().getPort(), Recorded.KEY));
      for (String bot : new String[] {"a", "b"}) {
        server.node(
            bot,
            "soar-integration-bot",
            Map.of(
                "service", "soar",
                "bot", bot,
                "sender", "demo-user",
                "text", "go",
                "waitSeconds", 60,
                "replyTextAt", "payload.text"));
        server.wire("once", "out", bot).toSink(bot, "out");
        server.wire(bot, "error", "words");
      }
      server.node("once", "soar-limit-once", Map.of());
      server.node("words", "soar-limit-words", Map.of());
      server.toSink("words", "out");
      server.deploy();
      boolean arrived = server.awaitArrived(2, Duration.ofSeconds(120));
      int good = 0;
      for (SmallServer.Arrived a : server.arrived()) {
        JsonNode p = a.payload();
        if (p.has("refused")) {
          System.out.println("Refused in words: " + p.path("refused").asString());
          good++;
        } else {
          int n = p.path("replies").size();
          int text = p.path("text").asString("").length();
          System.out.println("A result with " + n + " replies, " + text + " characters of text");
          if (n == REPLIES && text >= REPLIES * TEXT) {
            good++;
          }
        }
      }
      ok = arrived && good == 2;
    } finally {
      soar.stop(0);
    }
    System.exit(ok ? 0 : 1);
  }
}
