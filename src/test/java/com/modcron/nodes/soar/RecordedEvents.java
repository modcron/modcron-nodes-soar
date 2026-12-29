package com.modcron.nodes.soar;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import tools.jackson.databind.JsonNode;

/**
 * A stand-in SOAR that answers SOAR Group In with SOAR's recorded answers ({@code
 * src/test/resources/soar-integrations/events/}): {@code /capabilities} and {@code /groups} from
 * the chosen recordings, and each {@code /events} call with the next recording of a script, in
 * order. Only one answer is made up: once the script is used up, a poll is held a moment and
 * answered empty with its own cursor, as SOAR answers a poll with nothing new. Only the right key
 * is answered (else 401). Never a real SOAR.
 */
final class RecordedEvents implements AutoCloseable {
  static final String DIR = "events/";

  private final HttpServer server;
  private final Deque<String> script = new ArrayDeque<>();
  volatile String capabilities = "capabilities";

  /** When set, the recorded /capabilities answer is changed by it first (made up, say so). */
  volatile java.util.function.UnaryOperator<tools.jackson.databind.node.ObjectNode> changeCapabilities;
  volatile boolean ownAddress;

  /** Every /events request's query, decoded, in order. */
  final List<Map<String, String>> polls = new CopyOnWriteArrayList<>();

  /**
   * When set, a recording is answered only to a poll whose query passes: one asked before every
   * node of the test has joined gets the made-up empty answer instead, and the script waits.
   */
  volatile java.util.function.Predicate<Map<String, String>> when;

  /** How long a made-up empty answer is held (a long-poll with nothing new). */
  volatile long holdMillis = 200;

  /**
   * The answers to {@code /addresses} calls, by "METHOD path" (such as "POST /addresses"): the
   * next recording of each list, in order; the last one stays for later calls.
   */
  final Map<String, Deque<String>> addressAnswers = new java.util.concurrent.ConcurrentHashMap<>();

  /** Every /addresses call, as "METHOD path body". */
  final List<String> addressCalls = new CopyOnWriteArrayList<>();

  /** The next calls of "METHOD path" are answered with these recordings ("raw:status:body" too). */
  RecordedEvents onAddresses(String call, String... names) {
    addressAnswers.computeIfAbsent(call, k -> new java.util.concurrent.ConcurrentLinkedDeque<>()).addAll(List.of(names));
    return this;
  }

  /** The recordings answered, in order. */
  final List<String> answered = new CopyOnWriteArrayList<>();

  RecordedEvents() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    server.createContext("/", this::handle);
    server.start();
    EventStream.floor = java.time.Duration.ofMillis(10); // it answers sooner than it is asked to
  }

  String base() {
    return "http://127.0.0.1:" + server.getAddress().getPort();
  }

  SoarIntegrationService service() {
    return new SoarIntegrationService(base(), FakeEvents.KEY);
  }

  /** The next /events calls are answered with these recordings, in order. */
  RecordedEvents then(String... names) {
    synchronized (script) {
      script.addAll(List.of(names));
    }
    return this;
  }

  boolean scriptUsedUp() {
    synchronized (script) {
      return script.isEmpty();
    }
  }

  /** A recording: in {@code events/} by its name, or by its folder and name ("datatables/x"). */
  static JsonNode recording(String name) {
    return Recorded.json((name.contains("/") ? "" : DIR) + name + ".json");
  }

  /** A recording with its first event changed: a made-up answer, for a case SOAR has not recorded. */
  static String changed(
      String name, java.util.function.Consumer<tools.jackson.databind.node.ObjectNode> change) {
    var body = (tools.jackson.databind.node.ObjectNode) recording(name).path("response").path("body").deepCopy();
    change.accept((tools.jackson.databind.node.ObjectNode) body.path("events").get(0));
    return "raw:200:" + body;
  }

  /** The recorded request's query, decoded. */
  static Map<String, String> recordedQuery(String name) {
    String path = recording(name).path("request").path("path").asString();
    int q = path.indexOf('?');
    return FakeEvents.query(q < 0 ? null : path.substring(q + 1));
  }

  private void handle(HttpExchange ex) throws IOException {
    try {
      if (!("Bearer " + FakeEvents.KEY).equals(ex.getRequestHeaders().getFirst("Authorization"))) {
        send(ex, 401, "{\"ok\":false,\"error\":\"invalid integration key\"}", Map.of());
        return;
      }
      String path = ex.getRequestURI().getRawPath();
      switch (path) {
        case FakeEvents.API + "/capabilities" -> {
          var change = changeCapabilities;
          if (change == null) {
            answer(ex, capabilities);
          } else {
            var body = (tools.jackson.databind.node.ObjectNode) recording(capabilities).path("response").path("body").deepCopy();
            send(ex, 200, change.apply(body).toString(), Map.of());
          }
        }
        case FakeEvents.API + "/groups" -> answer(ex, "groups-after-rename");
        case FakeEvents.API + "/events" -> {
          Map<String, String> q = FakeEvents.query(ex.getRequestURI().getRawQuery());
          polls.add(q);
          String next = null;
          var w = when;
          if (w == null || w.test(q)) {
            synchronized (script) {
              next = script.pollFirst();
            }
          }
          if (next != null) {
            answered.add(next);
            if (next.startsWith("raw:")) {
              // Made up: "raw:<status>:<body>", for an answer SOAR has no recording of.
              String[] parts = next.split(":", 3);
              send(ex, Integer.parseInt(parts[1]), parts[2], Map.of());
              return;
            }
            answer(ex, next);
            return;
          }
          // Made up: nothing new, held a moment, then empty with the same cursor.
          Thread.sleep(holdMillis);
          String cursor = q.getOrDefault("after", "0");
          if (!cursor.matches("\\d+")) {
            cursor = '"' + cursor + '"'; // a cursor that is text, as SOAR may choose to send
          }
          send(ex, 200, "{\"ok\":true,\"cursor\":" + cursor + ",\"events\":[]}", Map.of());
        }
        default -> {
          if (path.startsWith(FakeEvents.API + "/addresses")) {
            String call = ex.getRequestMethod() + " " + path.substring(FakeEvents.API.length());
            String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            addressCalls.add(call + (body.isEmpty() ? "" : " " + body));
            Deque<String> d = addressAnswers.get(call);
            String next = d == null ? null : d.size() > 1 ? d.pollFirst() : d.peekFirst();
            if (next == null) {
              send(ex, 404, "{\"ok\":false,\"error\":\"no route\"}", Map.of());
            } else if (next.startsWith("raw:")) {
              String[] parts = next.split(":", 3);
              send(ex, Integer.parseInt(parts[1]), parts[2], Map.of());
            } else {
              answer(ex, next);
            }
          } else {
            send(ex, 404, "{\"ok\":false,\"error\":\"no route\"}", Map.of());
          }
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      ex.close();
    }
  }

  private void answer(HttpExchange ex, String name) throws IOException {
    JsonNode r = recording(name).path("response");
    String body = r.path("body").toString();
    if (ownAddress) {
      body = body.replace("https://soar.example", base());
    }
    Map<String, String> headers = new java.util.LinkedHashMap<>();
    r.path("headers").properties().forEach(e -> headers.put(e.getKey(), e.getValue().asString()));
    send(ex, r.path("status").asInt(), body, headers);
  }

  private static void send(HttpExchange ex, int status, String body, Map<String, String> headers)
      throws IOException {
    byte[] b = body.getBytes(StandardCharsets.UTF_8);
    headers.forEach((k, v) -> ex.getResponseHeaders().add(k, v));
    ex.getResponseHeaders().set("Content-Type", "application/json");
    ex.sendResponseHeaders(status, b.length);
    ex.getResponseBody().write(b);
  }

  @Override
  public void close() {
    EventStream.floor = java.time.Duration.ofSeconds(1);
    server.stop(0);
  }
}
