package com.modcron.nodes.soar;

import com.modcron.testing.ServerJvm;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * A limit test's work, run by {@link LimitTest} in a JVM of its own at 128 MB, the smallest
 * server: nodes that download a file from SOAR and put it on the message as an attachment, each at
 * once, in a real engine with working memory sized as a server sizes it.
 *
 * <ul>
 *   <li>{@code messages}: SOAR Messages' download-file, a file of {@code mib} MB (by default 50
 *       MB, the most a download once was).
 *   <li>{@code request}: SOAR Request's GET, answered with a JSON object of {@code mib} MB (one
 *       long text): the older nodes' JSON read. A result is the parsed answer, whole.
 *   <li>{@code bot}: SOAR Bot's ask with download attachments on; the bot's reply has one file of
 *       each size in {@code mib} (comma-separated, MB).
 * </ul>
 *
 * The stand-in SOAR writes each file a chunk at a time, never held whole (it shares the heap), and
 * holds the downloads until all have arrived, so they are read at once.
 *
 * <p>Arguments: {@code <messages|bot> <nodes, comma-separated> <expect: file|words|words:<what
 * they say>|either> [mib] [unknown-length]}: with {@code unknown-length} the files are sent
 * without a Content-Length (chunked), as a proxy may.
 * Prints what arrived; exits 0 when every node ended in a whole file (each attachment of the length
 * sent) or a refusal in words, as expected; 1 otherwise. Running out of memory ends the JVM.
 */
public final class DownloadsAtTheLimit {
  private DownloadsAtTheLimit() {}

  static final String HOOK_SECRET = "whs_0123456789abcdef";
  static final String CALLER_KEY = "rck_0123456789abcdef";

  static void json(HttpExchange ex, int status, String body) throws IOException {
    byte[] b = body.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    ex.getResponseHeaders().add("Content-Type", "application/json");
    ex.sendResponseHeaders(status, b.length);
    ex.getResponseBody().write(b);
    ex.close();
  }

  static volatile boolean unknownLength;

  static void file(HttpExchange ex, long length) throws IOException {
    ex.getResponseHeaders().add("Content-Type", "application/octet-stream");
    ex.sendResponseHeaders(200, unknownLength ? 0 : length);
    byte[] chunk = new byte[64 * 1024];
    try (OutputStream out = ex.getResponseBody()) {
      for (long sent = 0; sent < length; sent += chunk.length) {
        out.write(chunk, 0, (int) Math.min(chunk.length, length - sent));
      }
    } catch (IOException given) {
      // the node gave the answer up (refused in words)
    }
  }

  /** A JSON object {"pad": "xxx…"} of {@code length} bytes, a chunk at a time. */
  static void bigJson(HttpExchange ex, long length) throws IOException {
    ex.getResponseHeaders().add("Content-Type", "application/json");
    ex.sendResponseHeaders(200, unknownLength ? 0 : length);
    byte[] chunk = new byte[64 * 1024];
    java.util.Arrays.fill(chunk, (byte) 'x');
    try (OutputStream out = ex.getResponseBody()) {
      out.write("{\"pad\":\"".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
      for (long sent = 10; sent < length; sent += chunk.length) {
        out.write(chunk, 0, (int) Math.min(chunk.length, length - sent));
      }
      out.write("\"}".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
    } catch (IOException given) {
      // the node gave the answer up (refused in words)
    }
  }

  public static void main(String[] args) throws Exception {
    ServerJvm.requireImageCollector();
    String mode = args[0];
    List<String> nodes = List.of(args[1].split(","));
    String expect = args[2];
    unknownLength = args.length > 4 && args[4].equals("unknown-length");
    List<Long> sizes = new ArrayList<>();
    for (String m : (args.length > 3 ? args[3] : "50").split(",")) {
      sizes.add(Long.parseLong(m) << 20);
    }
    long whole = sizes.stream().mapToLong(Long::longValue).sum();
    System.out.println(
        "Heap: " + (Runtime.getRuntime().maxMemory() >> 20) + " MB; " + nodes.size() + " x "
            + mode + " of " + sizes + " bytes");
    CountDownLatch all = new CountDownLatch(nodes.size());
    Map<String, Long> files = new ConcurrentHashMap<>();
    HttpServer soar = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    soar.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    soar.createContext(
        "/",
        ex -> {
          ex.getRequestBody().readAllBytes();
          String path = ex.getRequestURI().getPath();
          String method = ex.getRequestMethod();
          String bearer = ex.getRequestHeaders().getFirst("Authorization");
          if (path.startsWith("/api/hooks/") && path.contains("/files/")) {
            if (!path.contains("/" + HOOK_SECRET + "/")) {
              json(ex, 401, "{\"ok\":false,\"error\":\"invalid secret\"}");
              return;
            }
            await(all);
            file(ex, sizes.getFirst());
          } else if (path.equals("/api/big")) {
            await(all);
            bigJson(ex, sizes.getFirst());
          } else if (!("Bearer " + CALLER_KEY).equals(bearer)) {
            json(ex, 401, "{\"ok\":false,\"error\":\"invalid key\"}");
          } else if (method.equals("GET") && path.equals(SoarBot.API + "/messages")) {
            json(ex, 200, "{\"ok\":true,\"messages\":[],\"lastSeq\":0}");
          } else if (method.equals("POST") && path.equals(SoarBot.API + "/messages")) {
            String host = "http://127.0.0.1:" + ex.getLocalAddress().getPort();
            ObjectNode out = FakeSoar.J.createObjectNode();
            out.put("ok", true).put("messageId", "m1").put("seq", 1);
            out.put("botState", "running").put("timedOut", false);
            ObjectNode reply = out.putArray("replies").addObject();
            reply.put("seq", 2).put("from", "demo-support").put("text", "here you are");
            reply.put("sentAt", "2026-12-02T17:50:13Z");
            ArrayNode a = reply.putArray("attachments");
            for (long size : sizes) {
              String id = "f" + files.size() + "-" + Thread.currentThread().threadId();
              files.put(id, size);
              a.addObject()
                  .put("name", "file-" + id + ".bin")
                  .put("mimeType", "application/octet-stream")
                  .put("size", size)
                  .put("url", host + SoarBot.API + "/files/" + id);
            }
            json(ex, 200, out.toString());
          } else if (method.equals("GET") && path.startsWith(SoarBot.API + "/files/")) {
            Long size = files.get(path.substring(path.lastIndexOf('/') + 1));
            if (size == null) {
              json(ex, 404, "{\"ok\":false,\"error\":\"no such file\"}");
              return;
            }
            if (size.equals(sizes.getFirst())) {
              await(all); // the first file of each node: every node reads at once
            }
            file(ex, size);
          } else {
            json(ex, 404, "{\"ok\":false,\"error\":\"no such thing\"}");
          }
        });
    soar.start();
    boolean ok;
    try (SmallServerWithSecrets server =
        new SmallServerWithSecrets(
            SoarMessages.class,
            SoarBot.class,
            SoarRequest.class,
            SoarService.class,
            TwoBotsAtTheLimit.Once.class,
            AttachmentsAtTheLimit.Words.class)) {
      System.out.println("Working memory: " + (server.workBytes() >> 20) + " MB");
      server.service("soar", new SoarService("http://127.0.0.1:" + soar.getAddress().getPort()));
      server.secret("hook", HOOK_SECRET).secret("caller", CALLER_KEY);
      server.node("words", "soar-limit-file-words", Map.of());
      server.toSink("words", "out");
      for (String n : nodes) {
        server.node(
            n,
            mode.equals("messages") ? "soar-messages" : mode.equals("request") ? "soar-request" : "soar-bot",
            mode.equals("request")
                ? Map.of("service", "soar", "method", "GET", "path", "/api/big")
                : mode.equals("messages")
                ? Map.of(
                    "service", "soar", "operation", "download-file", "group", "demo-group",
                    "fileId", "f-" + n, "secret", "hook", "name", "file-" + n + ".bin")
                : Map.of(
                    "service", "soar", "callerKey", "caller", "operation", "ask",
                    "text", "the report, please", "downloadAttachments", true));
        server.node("once-" + n, "soar-limit-once", Map.of());
        server.wire("once-" + n, "out", n).toSink(n, "out");
        server.wire(n, "error", "words");
      }
      server.deploy();
      boolean arrived = server.awaitArrived(nodes.size(), Duration.ofSeconds(180));
      int results = 0;
      int words = 0;
      for (SmallServerWithSecrets.Arrived a : server.arrived()) {
        JsonNode p = a.payload();
        if (p.has("refused")) {
          System.out.println("Refused in words: " + p.path("refused").asString());
          words++;
        } else if (mode.equals("request")) {
          int got = p.path("body").path("pad").asString("").length();
          System.out.println("A result: status " + p.path("status") + ", pad of " + got);
          if (got == whole - 10) {
            results++;
          }
        } else {
          long size = a.attachments().values().stream().mapToLong(Long::longValue).sum();
          System.out.println("A result: attachments " + a.attachments());
          if (size == whole && a.attachments().size() == sizes.size()) {
            results++;
          } else {
            System.out.println("... not the whole of what was sent (" + whole + " bytes)");
          }
        }
      }
      ok = arrived && results + words == nodes.size();
      if (expect.equals("file")) {
        ok &= results == nodes.size();
      } else if (expect.startsWith("words")) {
        ok &= words == nodes.size();
        // words:<text>: the refusals must say this (the node's own words, not the engine's)
        String must = expect.startsWith("words:") ? expect.substring(6) : "";
        for (SmallServerWithSecrets.Arrived a : server.arrived()) {
          ok &= a.payload().path("refused").asString("").contains(must);
        }
      }
      System.out.println(
          (ok ? "OK" : "NOT OK") + ": " + results + " whole, " + words + " in words, of "
              + nodes.size() + (arrived ? "" : " (not all arrived in time)"));
    } finally {
      soar.stop(0);
    }
    System.exit(ok ? 0 : 1);
  }

  private static void await(CountDownLatch all) {
    all.countDown();
    try {
      all.await(30, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
