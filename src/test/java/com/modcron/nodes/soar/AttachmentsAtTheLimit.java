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
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import tools.jackson.databind.JsonNode;

/**
 * A limit test's work, run by {@link LimitTest} in a JVM of its own at 128 MB, the smallest
 * server: SOAR Bot (integration) nodes each send a Modcron message with an attachment of {@code
 * mib} MiB ({@code attachments: ["*"]}) at once, each from a trigger of its own, in a real engine with working memory sized as a
 * server sizes it ({@link SmallServer}). The stand-in SOAR reads each body through without keeping
 * it, notes its length, and answers the recorded send ({@code fixtures/bot-message-send.json}).
 *
 * <p>Arguments: {@code <mib> <bots, comma-separated> <must deliver: true|false> [keep sent files:
 * true|false]}. Prints what
 * arrived; exits 0 when every node ended in a result or a refusal in words, and (with must
 * deliver) every send was a result whose whole body SOAR got; 1 otherwise. Running out of memory
 * ends the JVM ({@code -XX:+ExitOnOutOfMemoryError}).
 */
public final class AttachmentsAtTheLimit {
  private AttachmentsAtTheLimit() {}

  static int mib = 8;

  /**
   * Sends one Modcron message with the attachment at start (one such trigger per bot). While the
   * flow refuses it for memory, it tries again each second, at most a minute, as an inbound
   * trigger's caller would after a 503.
   */
  @NodeType(id = "soar-limit-file", name = "File", category = "triggers")
  public static class File implements TriggerNode<File.Config> {
    public record Config(@Field String note) {}

    @Override
    public void start(TriggerHost<Config> host) {
      Thread.ofVirtual()
          .start(
              () -> {
                for (int i = 0; i < 60; i++) {
                  try {
                    host.emit(
                        "out",
                        host.newMessage(host.json().objectNode().put("go", 1))
                            .withAttachment(
                                "file.bin", "application/octet-stream", new byte[mib << 20]));
                    return;
                  } catch (com.modcron.node.Overloaded busy) {
                    System.out.println("The flow refused the message for now: " + busy.getMessage());
                    try {
                      Thread.sleep(1000);
                    } catch (InterruptedException e) {
                      return;
                    }
                  }
                }
              });
    }
  }

  /** Puts an error's words in the payload, for the sink. */
  @NodeType(id = "soar-limit-file-words", name = "Words", category = "general")
  public static class Words implements ProcessNode<Words.Config> {
    public record Config(@Field String note) {}

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) {
      String what = in.error() == null ? "(no error)" : in.error().what();
      // The engine's own refusal of the node's result onward is told by its kind, result-refused,
      // in the error's details, whatever its words are and whatever its payload holds. (The input
      // riding on to the error target is itself subject to room there.) An error of the node's
      // own has no such kind.
      boolean onward = in.error() != null && "result-refused".equals(kind(in.error()));
      return Outputs.to(
          "out",
          in.withPayload(
              host.json().objectNode().put("refused", what).put("onward", onward)));
    }
  }

  /**
   * The kind in an error's details, or "". By reflection: the declared Node API has no {@code
   * details()}, and the tests compile against it too. Without it no refusal counts as the engine's,
   * which only makes the check stricter.
   */
  private static String kind(com.modcron.node.ErrorRecord error) {
    try {
      Object details = com.modcron.node.ErrorRecord.class.getMethod("details").invoke(error);
      return details == null ? "" : ((tools.jackson.databind.JsonNode) details).path("kind").asString("");
    } catch (NoSuchMethodException olderNodeApi) {
      return "";
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("ErrorRecord.details() could not be read", e);
    }
  }

  static void answer(HttpExchange ex, int status, byte[] body) throws IOException {
    ex.getResponseHeaders().add("Content-Type", "application/json");
    ex.sendResponseHeaders(status, body.length);
    ex.getResponseBody().write(body);
    ex.close();
  }

  public static void main(String[] args) throws Exception {
    mib = Integer.parseInt(args[0]);
    List<String> bots = List.of(args[1].split(","));
    boolean mustDeliver = Boolean.parseBoolean(args[2]);
    boolean keep = args.length > 3 && Boolean.parseBoolean(args[3]);
    System.out.println(
        "Heap: " + (Runtime.getRuntime().maxMemory() >> 20) + " MB; " + bots.size() + " x " + mib
            + " MB");
    byte[] capabilities = Recorded.bytes("capabilities.json");
    byte[] sent = FakeSoar.J.writeValueAsBytes(Recorded.body("bot-message-send"));
    long whole = Integration.base64Length((long) mib << 20);
    List<Long> got = new CopyOnWriteArrayList<>();
    HttpServer soar = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    soar.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    soar.createContext(
        "/",
        ex -> {
          long n = 0;
          byte[] buf = new byte[65536];
          try (InputStream in = ex.getRequestBody()) {
            for (int k; (k = in.read(buf)) >= 0; ) {
              n += k;
            }
          }
          String path = ex.getRequestURI().getPath();
          if (!("Bearer " + Recorded.KEY).equals(ex.getRequestHeaders().getFirst("Authorization"))) {
            answer(ex, 401, FakeSoar.J.writeValueAsBytes(Recorded.body("401-wrong-key")));
          } else if (path.endsWith("/capabilities")) {
            answer(ex, 200, capabilities);
          } else if (ex.getRequestMethod().equals("POST") && path.endsWith("/messages")) {
            got.add(n);
            System.out.println("SOAR got " + n + " bytes");
            answer(ex, 200, sent);
          } else {
            answer(ex, 404, "{\"ok\":false,\"error\":\"no such thing\"}".getBytes());
          }
        });
    soar.start();
    boolean ok;
    try (SmallServer server =
        SmallServer.start(
            SoarIntegrationBot.class, SoarIntegrationService.class, File.class, Words.class)) {
      System.out.println("Working memory: " + (server.workBytes() >> 20) + " MB");
      server.service(
          "soar",
          new SoarIntegrationService("http://127.0.0.1:" + soar.getAddress().getPort(), Recorded.KEY));
      server.node("words", "soar-limit-file-words", Map.of());
      server.toSink("words", "out");
      for (String bot : bots) {
        server.node(
            bot,
            "soar-integration-bot",
            Map.of("service", "soar", "bot", bot, "sender", "demo-user", "text", "a file",
                "attachments", List.of("*"), "keepSentFiles", keep));
        server.node("file-" + bot, "soar-limit-file", Map.of());
        server.wire("file-" + bot, "out", bot).toSink(bot, "out");
        server.wire(bot, "error", "words");
      }
      server.deploy();
      boolean arrived = server.awaitArrived(bots.size(), Duration.ofSeconds(120));
      int results = 0;
      int words = 0;
      for (SmallServer.Arrived a : server.arrived()) {
        JsonNode p = a.payload();
        if (p.has("refused")) {
          System.out.println("Refused in words: " + p.path("refused").asString());
          words++;
        } else {
          System.out.println(
              "A result: seq " + p.path("seq").asLong() + ", files on it " + a.attachments().keySet()
                  + ", sent " + p.path("sentAttachments"));
          results++;
        }
      }
      boolean whole_ = got.stream().allMatch(n -> n > whole);
      ok = arrived && results + words == bots.size() && whole_;
      if (mustDeliver) {
        ok &= results == bots.size() && got.size() == bots.size();
      }
      // A send SOAR got must never end as an error that hides it: each got body is a result, or
      // its error says it may or may not have been carried out.
      if (got.size() > results) {
        for (SmallServer.Arrived a : server.arrived()) {
          String w = a.payload().path("refused").asString("");
          // The engine's own refusal of the node's result onward (the result carries the
          // Modcron message's attachment, too large for the inboxes at this heap) is the
          // engine's words, not the node's: it is told by the note it carries (the payload was
          // not kept), not by its words, which are the engine's to change. Any error of the
          // node's must say it.
          boolean onward = a.payload().path("onward").asBoolean(false);
          if (!w.isEmpty() && !onward && !w.contains("may or may not")) {
            System.out.println("A delivered send ended as an error that does not say so: " + w);
            ok = false;
          }
        }
      }
    } finally {
      soar.stop(0);
    }
    System.exit(ok ? 0 : 1);
  }
}
