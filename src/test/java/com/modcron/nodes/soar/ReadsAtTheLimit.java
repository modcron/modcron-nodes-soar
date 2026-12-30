package com.modcron.nodes.soar;

import com.modcron.kit.testing.SmallServer;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * A limit test's work, run by {@link LimitTest} in a JVM of its own at 128 MB, the smallest
 * server: SOAR Action nodes each run a read at once, in a real engine with working memory sized as
 * a server sizes it ({@link SmallServer}). {@code list}: {@code instance.list-bots}, answered with
 * the recorded bot list made just under {@link #LIST_BYTES}; {@code file}: {@code instance.file},
 * answered with a file of 19 MiB, written a chunk at a time. The stand-in SOAR holds the reads
 * until all have arrived, so they are read at once.
 *
 * {@code file-over}: a file of 21 MiB, over the 20 MB this node once took at most: a result or a
 * refusal in words, as any other read. {@code list-big}: the bot list made just over {@link
 * #BIG_LIST_BYTES}, over the 2 MB a read's answer once was at most. {@code list-never}: an answer
 * that says it is {@link #NEVER_BYTES} long, more than the whole heap: it can never fit, and must
 * be refused in words. {@code file-unknown} and {@code list-unknown}: a file, and a JSON answer,
 * of {@link #UNKNOWN_BYTES} sent without a Content-Length (chunked): each a result or a refusal
 * in words, never an exit.
 *
 * <p>Arguments: {@code <list|file|file-over> <nodes, comma-separated> <must deliver: true|false>}. Prints
 * what arrived; exits 0 when every node ended in a result or a refusal in words, and (with must
 * deliver) every read was a whole result; 1 otherwise. Running out of memory ends the JVM.
 */
public final class ReadsAtTheLimit {
  private ReadsAtTheLimit() {}

  static final int FILE_MIB = 19;

  /** How large the bot list is made: 2 MB, the most a read's answer once was. */
  static final long LIST_BYTES = 2L * 1024 * 1024;

  /** How large the list over 2 MB is made. */
  static final long BIG_LIST_BYTES = 3L * 1024 * 1024;

  /** How large the answers sent without a length are: 150 MB. */
  static final long UNKNOWN_BYTES = 150L << 20;

  /** What the answer that can never fit says its length is: 1 GiB. */
  static final long NEVER_BYTES = 1L << 30;

  /** The size of the file over 20 MB. */
  static final long OVER_BYTES = 21L << 20;

  /** The recorded bot list, its bots repeated until it is just under {@link #LIST_BYTES}. */
  static byte[] bigList() {
    return list(LIST_BYTES - 300_000);
  }

  /** The recorded bot list, its bots repeated until it is longer than {@code bytes}. */
  static byte[] list(long bytes) {
    ObjectNode a = (ObjectNode) Recorded.body("list-bots").deepCopy();
    ArrayNode recorded = (ArrayNode) a.path("bots");
    ArrayNode bots = a.putArray("bots");
    int n = 0;
    while (true) {
      ObjectNode b = ((ObjectNode) recorded.get(n % recorded.size())).deepCopy();
      b.put("name", "demo-" + n + "-" + "x".repeat(400));
      bots.add(b);
      n++;
      if (n % 500 == 0
          && FakeSoar.J.writeValueAsBytes(a).length > bytes) {
        return FakeSoar.J.writeValueAsBytes(a);
      }
    }
  }

  public static void main(String[] args) throws Exception {
    boolean over = args[0].equals("file-over");
    boolean never = args[0].equals("list-never");
    boolean unknown = args[0].endsWith("-unknown");
    boolean padded = never || args[0].equals("list-unknown");
    boolean file = args[0].startsWith("file");
    List<String> nodes = List.of(args[1].split(","));
    boolean mustDeliver = Boolean.parseBoolean(args[2]);
    byte[] capabilities = Recorded.bytes("capabilities.json");
    // The file is written a chunk at a time, never held whole: the stand-in shares the heap.
    byte[] list =
        file || padded ? null : args[0].equals("list-big") ? list(BIG_LIST_BYTES) : bigList();
    long length =
        never ? NEVER_BYTES : unknown ? UNKNOWN_BYTES : over ? OVER_BYTES : file ? (long) FILE_MIB << 20 : list.length;
    System.out.println(
        "Heap: " + (Runtime.getRuntime().maxMemory() >> 20) + " MB; " + nodes.size() + " x "
            + length + " bytes (" + args[0] + ")");
    CountDownLatch all = new CountDownLatch(nodes.size());
    HttpServer soar = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    soar.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    soar.createContext(
        "/",
        ex -> {
          ex.getRequestBody().readAllBytes();
          String path = ex.getRequestURI().getPath();
          if (!("Bearer " + Recorded.KEY).equals(ex.getRequestHeaders().getFirst("Authorization"))) {
            TwoBotsAtTheLimit.answer(ex, 401, "{\"ok\":false,\"error\":\"invalid key\"}".getBytes());
          } else if (path.endsWith("/capabilities")) {
            TwoBotsAtTheLimit.answer(ex, 200, capabilities);
          } else if (ex.getRequestMethod().equals("GET")
              && (path.endsWith("/bots") || path.contains("/files/"))) {
            all.countDown();
            try {
              all.await(30, TimeUnit.SECONDS); // every read at once
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            ex.getResponseHeaders()
                .add("Content-Type", file ? "application/octet-stream" : "application/json");
            ex.sendResponseHeaders(200, unknown ? 0 : length);
            if (padded) {
              // A JSON object of spaces, a chunk at a time, until it ends or the node gives it up.
              byte[] chunk = new byte[64 * 1024];
              java.util.Arrays.fill(chunk, (byte) ' ');
              try {
                ex.getResponseBody().write('{');
                for (long sent = 2; sent < length; sent += chunk.length) {
                  ex.getResponseBody().write(chunk, 0, (int) Math.min(chunk.length, length - sent));
                }
                ex.getResponseBody().write('}');
              } catch (java.io.IOException given) {
                // the node closed it
              }
            } else if (file) {
              byte[] chunk = new byte[64 * 1024];
              try {
                for (long sent = 0; sent < length; sent += chunk.length) {
                  ex.getResponseBody().write(chunk);
                }
              } catch (java.io.IOException given) {
                // the node closed it
              }
            } else {
              ex.getResponseBody().write(list);
            }
            ex.close();
          } else {
            TwoBotsAtTheLimit.answer(ex, 404, "{\"ok\":false,\"error\":\"no such thing\"}".getBytes());
          }
        });
    soar.start();
    boolean ok;
    try (SmallServer server =
        SmallServer.start(
            SoarIntegrationAction.class,
            SoarIntegrationService.class,
            TwoBotsAtTheLimit.Once.class,
            TwoBotsAtTheLimit.Words.class)) {
      System.out.println("Working memory: " + (server.workBytes() >> 20) + " MB");
      server.service(
          "soar",
          new SoarIntegrationService("http://127.0.0.1:" + soar.getAddress().getPort(), Recorded.KEY));
      server.node("words", "soar-limit-words", Map.of());
      server.toSink("words", "out");
      for (String n : nodes) {
        server.node(
            n,
            "soar-integration-action",
            file
                ? Map.of(
                    "service", "soar", "action", "instance.file", "params", Map.of("fileId", "f" + n))
                : Map.of("service", "soar", "action", "instance.list-bots"));
        server.node("once-" + n, "soar-limit-once", Map.of());
        server.wire("once-" + n, "out", n).toSink(n, "out");
        server.wire(n, "error", "words");
      }
      server.deploy();
      boolean arrived = server.awaitArrived(nodes.size(), Duration.ofSeconds(120));
      int results = 0;
      int words = 0;
      for (SmallServer.Arrived a : server.arrived()) {
        JsonNode p = a.payload();
        if (p.has("refused")) {
          System.out.println("Refused in words: " + p.path("refused").asString());
          words++;
        } else if (file) {
          long size = a.attachments().values().stream().mapToLong(Long::longValue).sum();
          System.out.println("A file result: " + p + ", attached " + size + " bytes");
          if (size == length && p.path("size").asLong() == length) {
            results++;
          }
        } else if (padded) {
          System.out.println("A result: " + p.size() + " fields");
          results++;
        } else {
          System.out.println("A list result: " + p.path("bots").size() + " bots");
          if (p.path("bots").size() > 1000) {
            results++;
          }
        }
      }
      ok = arrived && results + words == nodes.size();
      if (never) {
        ok &= words == nodes.size(); // more than the heap: refused in words, never kept
      }
      if (mustDeliver) {
        ok &= results == nodes.size();
      }
    } finally {
      soar.stop(0);
    }
    System.exit(ok ? 0 : 1);
  }
}
