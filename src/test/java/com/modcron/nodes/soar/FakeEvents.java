package com.modcron.nodes.soar;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * A stand-in for SOAR's integration API events, shaped by SOAR's note on the events API (until
 * SOAR's recordings replace it): {@code GET /events} as a long-poll with an opaque cursor,
 * at-least-once, 409 {@code {oldest, current}} for a cursor too old or above the current one, 404
 * with {@code unknown} for groups it does not know, 403 with {@code capability} when the capability
 * is off, 429 beyond {@value #OPEN_POLLS} open polls per key, and at shutdown every open poll
 * answering empty with its own cursor. Plus {@code GET /groups} (with ids and former names) and
 * {@code GET /capabilities}. Every request is served on a thread of its own. Never a real SOAR.
 */
final class FakeEvents implements AutoCloseable {
  static final String KEY = "mck_test-key-not-real";
  static final String API = "/api/integrations/v1";
  static final int OPEN_POLLS = 16;

  private final HttpServer server;
  private final ReentrantLock lock = new ReentrantLock();
  private final Condition more = lock.newCondition();
  private final List<ObjectNode> events = new ArrayList<>();
  private final Map<String, ObjectNode> groups = new LinkedHashMap<>();
  private long current = 1000;
  private long oldest = 0;
  private boolean closing;
  private long seq = 50_000;

  volatile String version = "1.4.13";
  volatile boolean capabilityOn = true;

  /** Whether /capabilities also says which are switched off ({@code disabled}). */
  volatile boolean saysDisabled;

  /** Whether this SOAR knows the events capability at all. */
  volatile boolean knowsEvents = true;

  /** Every /events request's query, decoded. */
  final List<Map<String, String>> polls = new CopyOnWriteArrayList<>();

  final AtomicInteger open = new AtomicInteger();
  final AtomicInteger mostOpen = new AtomicInteger();

  /** When set, the next answers repeat the last event already sent (at-least-once). */
  volatile boolean repeatLast;

  FakeEvents() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    server.createContext("/", this::handle);
    server.start();
    group("g-1", "client-x");
    group("g-2", "ops-log");
  }

  String base() {
    return "http://127.0.0.1:" + server.getAddress().getPort();
  }

  SoarIntegrationService service() {
    return new SoarIntegrationService(base(), KEY);
  }

  void group(String id, String name, String... formerNames) {
    ObjectNode g = Json.MAPPER.createObjectNode();
    g.put("id", id);
    g.put("name", name);
    g.put("mode", "chat");
    g.putArray("members");
    ArrayNode f = g.putArray("formerNames");
    for (String n : formerNames) {
      f.add(n);
    }
    groups.put(id, g);
  }

  /** A group is renamed: its former name kept, and a system note posted in it. */
  long rename(String id, String to) {
    ObjectNode g = groups.get(id);
    ((ArrayNode) g.path("formerNames")).add(g.path("name").asString());
    g.put("name", to);
    return post(id, "system", "system", "renamed the group to " + to, false, null);
  }

  /** A message posted in a group: a new event; its id. */
  long post(String groupId, String sender, String text) {
    return post(groupId, sender, "human", text, false, null);
  }

  long post(
      String groupId, String sender, String senderKind, String text, boolean via, String fileUrl) {
    lock.lock();
    try {
      current += 3; // the counter has gaps
      ObjectNode e = Json.MAPPER.createObjectNode();
      e.put("id", current);
      e.put("type", "group.message");
      e.put("at", "2026-12-21T10:00:00Z");
      e.put("group", groups.get(groupId).path("name").asString());
      e.put("groupId", groupId);
      e.put("messageId", "m-" + current);
      e.put("seq", ++seq); // the message's place in its conversation: never the event id
      e.put("sender", sender);
      e.put("senderKind", senderKind);
      e.put("text", text);
      ArrayNode a = e.putArray("attachments");
      if (fileUrl != null) {
        ObjectNode f = a.addObject();
        f.put("name", "a.png");
        f.put("mimeType", "image/png");
        f.put("size", 1234);
        f.put("url", fileUrl);
      }
      e.putNull("replyTo");
      e.put("viaIntegration", via);
      events.add(e);
      more.signalAll();
      return current;
    } finally {
      lock.unlock();
    }
  }

  /** SOAR forgets every event up to and including this id (its replay window moved on). */
  void forgetUpTo(long id) {
    lock.lock();
    try {
      oldest = id;
      events.removeIf(e -> e.path("id").asLong() <= id);
      more.signalAll();
    } finally {
      lock.unlock();
    }
  }

  /** SOAR restored from a backup: the counter goes back, events after it are gone. */
  void restoreTo(long id) {
    lock.lock();
    try {
      current = id;
      events.removeIf(e -> e.path("id").asLong() > id);
    } finally {
      lock.unlock();
    }
  }

  long current() {
    lock.lock();
    try {
      return current;
    } finally {
      lock.unlock();
    }
  }

  /** SOAR shuts down: every open poll answers empty with its own cursor. */
  void shutDown() {
    lock.lock();
    try {
      closing = true;
      more.signalAll();
    } finally {
      lock.unlock();
    }
  }

  void startAgain() {
    lock.lock();
    try {
      closing = false;
    } finally {
      lock.unlock();
    }
  }

  private void handle(HttpExchange ex) throws IOException {
    try {
      String path = ex.getRequestURI().getRawPath();
      if (!("Bearer " + KEY).equals(ex.getRequestHeaders().getFirst("Authorization"))) {
        send(ex, 401, "{\"ok\":false,\"error\":\"invalid integration key\"}");
        return;
      }
      Map<String, String> q = query(ex.getRequestURI().getRawQuery());
      switch (path) {
        case API + "/capabilities" -> send(ex, 200, capabilities());
        case API + "/groups" -> {
          ObjectNode o = Json.MAPPER.createObjectNode();
          o.put("ok", true);
          ArrayNode a = o.putArray("groups");
          groups.values().forEach(a::add);
          send(ex, 200, o.toString());
        }
        case API + "/events" -> events(ex, q);
        default -> send(ex, 404, "{\"ok\":false,\"error\":\"no route\"}");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      ex.close();
    }
  }

  private String capabilities() {
    ObjectNode o = Json.MAPPER.createObjectNode();
    o.put("ok", true);
    o.put("serverVersion", version);
    ArrayNode a = o.putArray("capabilities");
    a.addObject().put("id", "instance.list-groups");
    if (capabilityOn && knowsEvents) {
      a.addObject().put("id", "events.group-messages");
    }
    if (saysDisabled) {
      ArrayNode d = o.putArray("disabled");
      if (!capabilityOn && knowsEvents) {
        d.add("events.group-messages");
      }
    }
    return o.toString();
  }

  private void events(HttpExchange ex, Map<String, String> q)
      throws IOException, InterruptedException {
    polls.add(q);
    int now = open.incrementAndGet();
    mostOpen.accumulateAndGet(now, Math::max);
    try {
      if (now > OPEN_POLLS) {
        send(ex, 429, "{\"ok\":false,\"error\":\"too many open event polls\",\"limit\":16}");
        return;
      }
      if (!capabilityOn) {
        send(
            ex,
            403,
            "{\"ok\":false,\"error\":\"capability events.group-messages is disabled\","
                + "\"capability\":\"events.group-messages\"}");
        return;
      }
      Set<String> wanted = null;
      if (q.containsKey("groups")) {
        wanted = new TreeSet<>(List.of(q.get("groups").split(",")));
        List<String> unknown = new ArrayList<>();
        for (String g : wanted) {
          if (!groups.containsKey(g)) {
            unknown.add(g);
          }
        }
        if (!unknown.isEmpty()) {
          ObjectNode o = Json.MAPPER.createObjectNode();
          o.put("ok", false);
          o.put("error", "no group '" + unknown.getFirst() + "'");
          ArrayNode u = o.putArray("unknown");
          unknown.forEach(u::add);
          send(ex, 404, o.toString());
          return;
        }
      }
      if (!q.containsKey("after")) {
        send(ex, 200, answer(current(), List.of()));
        return;
      }
      long after = Long.parseLong(q.get("after"));
      int wait = Math.min(60, Integer.parseInt(q.getOrDefault("wait", "30")));
      int limit = Integer.parseInt(q.getOrDefault("limit", "100"));
      long deadline = System.nanoTime() + wait * 1_000_000_000L;
      lock.lock();
      try {
        if (after < oldest || after > current) {
          send(
              ex,
              409,
              "{\"ok\":false,\"error\":\"cursor too old\",\"oldest\":"
                  + oldest
                  + ",\"current\":"
                  + current
                  + "}");
          return;
        }
        while (true) {
          if (after < oldest) {
            // The window moved past this poll's cursor while it waited (forgetUpTo): answered as
            // a new poll from that cursor would be, so a test meets the 409 whatever the timing.
            send(
                ex,
                409,
                "{\"ok\":false,\"error\":\"cursor too old\",\"oldest\":"
                    + oldest
                    + ",\"current\":"
                    + current
                    + "}");
            return;
          }
          if (closing) {
            send(ex, 200, answer(after, List.of()));
            return;
          }
          List<ObjectNode> out = new ArrayList<>();
          long from = after;
          if (repeatLast) {
            from = after - 3; // the last event sent comes again
          }
          for (ObjectNode e : events) {
            if (e.path("id").asLong() > from
                && (wanted == null || wanted.contains(e.path("groupId").asString()))) {
              out.add(e);
              if (out.size() == limit) {
                break;
              }
            }
          }
          if (!out.isEmpty()) {
            long cursor = out.size() == limit ? out.getLast().path("id").asLong() : current;
            send(ex, 200, answer(cursor, out));
            return;
          }
          long left = deadline - System.nanoTime();
          if (left <= 0) {
            send(ex, 200, answer(current, List.of()));
            return;
          }
          more.awaitNanos(left);
        }
      } finally {
        lock.unlock();
      }
    } finally {
      open.decrementAndGet();
    }
  }

  private static String answer(long cursor, List<ObjectNode> events) {
    ObjectNode o = Json.MAPPER.createObjectNode();
    o.put("ok", true);
    o.put("cursor", cursor);
    ArrayNode a = o.putArray("events");
    events.forEach(a::add);
    return o.toString();
  }

  private static void send(HttpExchange ex, int status, String body) throws IOException {
    byte[] b = body.getBytes(StandardCharsets.UTF_8);
    ex.getResponseHeaders().add("Content-Type", "application/json");
    ex.sendResponseHeaders(status, b.length);
    ex.getResponseBody().write(b);
  }

  static Map<String, String> query(String raw) {
    Map<String, String> m = new LinkedHashMap<>();
    if (raw != null) {
      for (String p : raw.split("&")) {
        String[] kv = p.split("=", 2);
        m.put(
            java.net.URLDecoder.decode(kv[0], StandardCharsets.UTF_8),
            kv.length > 1 ? java.net.URLDecoder.decode(kv[1], StandardCharsets.UTF_8) : "");
      }
    }
    return m;
  }

  JsonNode lastPoll() {
    return Json.MAPPER.valueToTree(polls.getLast());
  }

  @Override
  public void close() {
    shutDown();
    server.stop(0);
  }
}
