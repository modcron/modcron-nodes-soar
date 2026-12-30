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
  private final Map<String, ObjectNode> groups =
      java.util.Collections.synchronizedMap(new LinkedHashMap<>());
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

  /** What answers instead of SOAR: a status and a body, sent as it is. */
  record Instead(int status, String body) {}

  /** When set, every call whose path (after the API's base) starts with the key gets it. */
  final Map<String, Instead> instead = new java.util.concurrent.ConcurrentHashMap<>();

  /** When set, polls that ask for an answer at once ({@code wait=0}) get this status. */
  volatile int atOnceStatus;

  /** When set, the next poll with a place finds it older than SOAR keeps. */
  volatile boolean nextConflict;

  /** The next polls get these statuses, one each, before SOAR answers again. */
  final java.util.Queue<Integer> nextStatuses = new java.util.concurrent.ConcurrentLinkedQueue<>();

  /** How many calls got an answer of {@link #instead}. */
  final AtomicInteger insteadGiven = new AtomicInteger();

  /** When each /events request came, by {@link System#nanoTime}. */
  final List<Long> pollTimes = new CopyOnWriteArrayList<>();

  /** Every /events request's query, decoded. */
  final List<Map<String, String>> polls = new CopyOnWriteArrayList<>();

  final AtomicInteger open = new AtomicInteger();
  final AtomicInteger mostOpen = new AtomicInteger();

  /** When set, the next answers repeat the last event already sent (at-least-once). */
  volatile boolean repeatLast;

  /** The integration's addresses: name → {name, description, active, createdBy}. */
  final Map<String, ObjectNode> addresses = new java.util.concurrent.ConcurrentHashMap<>();

  /** Names SOAR will not give this integration (a human's, another integration's address). */
  final Set<String> taken = java.util.concurrent.ConcurrentHashMap.newKeySet();

  /** When set, /capabilities answers 500 (SOAR cannot say what it can do). */
  volatile boolean capabilitiesFail;

  /** How many polls were refused with 429. */
  final AtomicInteger tooMany = new AtomicInteger();

  /** Whether events.bot-outbound and addresses.manage are on, and whether this SOAR knows them. */
  volatile boolean outboundOn = true;

  volatile boolean manageOn = true;

  volatile boolean knowsAddresses = true;

  /** Every /addresses request, as "METHOD path body". */
  final List<String> addressCalls = new CopyOnWriteArrayList<>();

  /** Whether this SOAR lists events.datatables (off by default: only the tests that need it). */
  volatile boolean datatablesOn;

  /** A change to a record of a table (no view): a datatable.record event; its id. */
  long record(String table, String change) {
    lock.lock();
    try {
      current += 3;
      ObjectNode e = Json.MAPPER.createObjectNode();
      e.put("id", current);
      e.put("type", "datatable.record");
      e.put("at", "2026-12-21T10:00:00Z");
      e.put("table", table);
      e.put("change", change);
      ObjectNode m = e.putArray("matched").addObject();
      m.put("table", table);
      m.putNull("view");
      m.put("change", change);
      e.put("record", current);
      e.put("version", 1);
      e.put("by", "anna");
      e.putObject("after").put("title", "r-" + current);
      e.putNull("before");
      e.put("viaIntegration", false);
      events.add(e);
      more.signalAll();
      return current;
    } finally {
      lock.unlock();
    }
  }

  /** An address registered by a SOAR admin for this integration. */
  void adminAddress(String name, boolean active) {
    ObjectNode a = Json.MAPPER.createObjectNode();
    a.put("name", name);
    a.putNull("description");
    a.put("active", active);
    a.put("createdBy", "anna");
    addresses.put(name, a);
  }

  /** A bot sends a message to an address: a bot.outbound event; its id. */
  long botSend(String address, String bot, String text) {
    lock.lock();
    try {
      current += 3;
      ObjectNode e = Json.MAPPER.createObjectNode();
      e.put("id", current);
      e.put("type", "bot.outbound");
      e.put("at", "2026-12-21T10:00:00Z");
      e.put("name", address);
      e.put("bot", bot);
      e.put("messageId", "m-" + current);
      e.put("seq", ++seq);
      e.put("text", text);
      e.putArray("attachments");
      events.add(e);
      more.signalAll();
      return current;
    } finally {
      lock.unlock();
    }
  }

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

  /** The one key the stand-in takes. */
  volatile String key = KEY;

  /** The keys sent with each poll of the events, in order. */
  final java.util.List<String> keysSent = new java.util.concurrent.CopyOnWriteArrayList<>();

  SoarIntegrationService service(String with) {
    return new SoarIntegrationService(base(), with);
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

  /** SOAR no longer has the group: a poll that names it gets the 404, a held one is answered. */
  void withoutGroup(String id) {
    groups.remove(id);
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
      if (ex.getRequestURI().getPath().endsWith("/events")) {
        keysSent.add(String.valueOf(ex.getRequestHeaders().getFirst("Authorization")).replace("Bearer ", ""));
      }
      if (!("Bearer " + key).equals(ex.getRequestHeaders().getFirst("Authorization"))) {
        send(ex, 401, "{\"ok\":false,\"error\":\"invalid integration key\"}");
        return;
      }
      Map<String, String> q = query(ex.getRequestURI().getRawQuery());
      for (var e : instead.entrySet()) {
        if (path.startsWith(API + e.getKey())) {
          insteadGiven.incrementAndGet();
          if (e.getKey().equals("/events")) {
            polls.add(q);
            pollTimes.add(System.nanoTime());
          }
          byte[] b = e.getValue().body().getBytes(StandardCharsets.UTF_8);
          ex.sendResponseHeaders(e.getValue().status(), b.length == 0 ? -1 : b.length);
          if (b.length > 0) {
            ex.getResponseBody().write(b);
          }
          return;
        }
      }
      switch (path) {
        case API + "/capabilities" ->
            send(ex, capabilitiesFail ? 500 : 200, capabilitiesFail ? "{\"ok\":false}" : capabilities());
        case API + "/groups" -> {
          ObjectNode o = Json.MAPPER.createObjectNode();
          o.put("ok", true);
          ArrayNode a = o.putArray("groups");
          groups.values().forEach(a::add);
          send(ex, 200, o.toString());
        }
        case API + "/events" -> events(ex, q);
        default -> {
          if (path.equals(API + "/addresses") || path.startsWith(API + "/addresses/")) {
            addressCall(ex, path.substring((API + "/addresses").length()));
          } else {
            send(ex, 404, "{\"ok\":false,\"error\":\"no route\"}");
          }
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      ex.close();
    }
  }

  private static final String MANAGE_OFF =
      "{\"ok\":false,\"error\":\"the capability 'addresses.manage' is disabled for this"
          + " integration (an admin can enable it in Settings → Modcron)\",\"capability\":\"addresses.manage\"}";

  /** /addresses as SOAR 1.4.14 answers it (own addresses only). */
  private void addressCall(HttpExchange ex, String rest) throws IOException {
    String method = ex.getRequestMethod();
    String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
    addressCalls.add(method + " /addresses" + rest + (body.isEmpty() ? "" : " " + body));
    if (!manageOn && !(method.equals("GET") && outboundOn && readUnderEvents)) {
      send(ex, 403, MANAGE_OFF);
      return;
    }
    if (method.equals("GET") && rest.isEmpty()) {
      ObjectNode o = Json.MAPPER.createObjectNode();
      o.put("ok", true);
      ArrayNode a = o.putArray("addresses");
      addresses.values().forEach(a::add);
      send(ex, 200, o.toString());
      return;
    }
    if (method.equals("POST") && rest.isEmpty()) {
      JsonNode b = Json.MAPPER.readTree(body);
      String name = b.path("name").asString("");
      if (taken.contains(name)) {
        send(ex, 409, "{\"ok\":false,\"error\":\"the name '" + name + "' is already taken (names are never reused)\"}");
        return;
      }
      ObjectNode a = addresses.get(name);
      int status = a == null ? 201 : 200;
      if (a == null) {
        a = Json.MAPPER.createObjectNode();
        a.put("name", name);
        a.set("description", b.path("description").isString() ? b.get("description") : Json.MAPPER.nullNode());
        a.put("createdBy", "integration:modcron");
        addresses.put(name, a);
      }
      a.put("active", true);
      send(ex, status, Json.MAPPER.createObjectNode().put("ok", true).set("address", a).toString());
      return;
    }
    if (method.equals("PATCH")) {
      ObjectNode a = addresses.get(rest.substring(1));
      if (a == null) {
        send(ex, 404, "{\"ok\":false,\"error\":\"no address\"}");
        return;
      }
      JsonNode b = Json.MAPPER.readTree(body);
      if (b.has("description")) {
        a.set("description", b.get("description"));
      }
      if (b.has("active")) {
        a.put("active", b.path("active").asBoolean());
      }
      send(ex, 200, Json.MAPPER.createObjectNode().put("ok", true).set("address", a).toString());
      return;
    }
    if (method.equals("DELETE")) {
      ObjectNode a = addresses.get(rest.substring(1));
      if (a != null) {
        a.put("active", false);
      }
      send(ex, 200, "{\"ok\":true}");
      return;
    }
    send(ex, 400, "{\"ok\":false,\"error\":\"bad request\"}");
  }

  /** Whether GET /addresses is also allowed under events.bot-outbound (SOAR 1.4.15). */
  volatile boolean readUnderEvents;

  private String capabilities() {
    ObjectNode o = Json.MAPPER.createObjectNode();
    o.put("ok", true);
    o.put("serverVersion", version);
    ArrayNode a = o.putArray("capabilities");
    a.addObject().put("id", "instance.list-groups");
    if (capabilityOn && knowsEvents) {
      a.addObject().put("id", "events.group-messages");
    }
    if (datatablesOn) {
      a.addObject().put("id", "events.datatables");
    }
    if (knowsAddresses && outboundOn) {
      ObjectNode c = a.addObject().put("id", "events.bot-outbound");
      if (readUnderEvents) {
        c.putArray("endpoints").addObject().put("method", "GET").put("path", "/addresses");
        c.putArray("features").add("list-addresses");
      }
    }
    if (knowsAddresses && manageOn) {
      a.addObject().put("id", "addresses.manage");
    }
    if (saysDisabled) {
      ArrayNode d = o.putArray("disabled");
      if (!capabilityOn && knowsEvents) {
        d.add("events.group-messages");
      }
      if (knowsAddresses && !outboundOn) {
        d.add("events.bot-outbound");
      }
      if (knowsAddresses && !manageOn) {
        d.add("addresses.manage");
      }
    }
    return o.toString();
  }

  private void events(HttpExchange ex, Map<String, String> q)
      throws IOException, InterruptedException {
    polls.add(q);
    pollTimes.add(System.nanoTime());
    int now = open.incrementAndGet();
    mostOpen.accumulateAndGet(now, Math::max);
    try {
      if (now > OPEN_POLLS) {
        tooMany.incrementAndGet();
        ex.getResponseHeaders().add("Retry-After", "1");
        send(ex, 429, "{\"ok\":false,\"error\":\"too many open event polls\",\"limit\":16}");
        return;
      }
      Integer next = nextStatuses.poll();
      if (next != null) {
        send(ex, next, "{\"ok\":false}");
        return;
      }
      if (atOnceStatus != 0 && "0".equals(q.get("wait"))) {
        send(ex, atOnceStatus, "{\"ok\":false}");
        return;
      }
      Set<String> types =
          q.containsKey("types") ? new TreeSet<>(List.of(q.get("types").split(","))) : null;
      if (!outboundOn && types != null && types.contains("bot.outbound")) {
        send(
            ex,
            403,
            "{\"ok\":false,\"error\":\"the capability 'events.bot-outbound' is disabled for this"
                + " integration (an admin can enable it in Settings → Modcron)\","
                + "\"capability\":\"events.bot-outbound\"}");
        return;
      }
      Set<String> names = null;
      if (q.containsKey("names")) {
        names = new TreeSet<>(List.of(q.get("names").split(",")));
        List<String> unknown = new ArrayList<>();
        for (String n : names) {
          if (!addresses.containsKey(n)) {
            unknown.add(n);
          }
        }
        if (!unknown.isEmpty()) {
          ObjectNode o = Json.MAPPER.createObjectNode();
          o.put("ok", false);
          o.put("error", "no address '" + unknown.getFirst() + "'");
          ArrayNode u = o.putArray("unknown");
          unknown.forEach(u::add);
          send(ex, 404, o.toString());
          return;
        }
      }
      if (!capabilityOn && (types == null || types.contains("group.message"))) {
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
        if (nextConflict) {
          nextConflict = false;
          oldest = current; // SOAR forgot everything up to now
          events.clear();
          after = -1;
        }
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
            String type = e.path("type").asString();
            boolean group = type.equals("group.message");
            if (e.path("id").asLong() > from
                && (types == null || types.contains(type))
                && (!group || wanted == null || wanted.contains(e.path("groupId").asString()))
                && (group
                    || names == null
                    || names.contains(e.path("name").asString()))) {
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
