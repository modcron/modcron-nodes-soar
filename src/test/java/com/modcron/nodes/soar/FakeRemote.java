package com.modcron.nodes.soar;

import com.modcron.nodes.soar.FakeSoar.Reply;
import com.modcron.nodes.soar.FakeSoar.Seen;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * SOAR's remote caller API ({@code /api/remote/v1}) on a {@link FakeSoar}: one conversation of one
 * caller with one bot, as SOAR's documentation describes it.
 * Seqs are global in SOAR, so they rise with gaps here too. The bot's behaviour is scripted.
 */
final class FakeRemote {
  static final String KEY = "rck_" + "5e".repeat(32);
  static final String API = "/api/remote/v1";

  final FakeSoar soar;
  final List<ObjectNode> messages = new ArrayList<>();
  long nextSeq = 4700;

  /** What SOAR reports for the bot: running, stopped, crashed, host_offline, ... */
  volatile String botState = "running";

  /** 409: terminated or direct_mode; null for none. */
  volatile String conflict;

  /** The bot's replies, added as soon as a message is posted. */
  volatile List<String> answers = List.of("Hello!");

  /** Files attached to the first answer: name to bytes. */
  volatile Map<String, byte[]> answerFiles = Map.of();

  /** An address for answer files instead of SOAR's own (to test the origin check). */
  volatile String fileUrlOverride;

  /** Replies added once {@link #laterAfterPolls} polls have been answered after a post. */
  volatile List<String> later = List.of();

  volatile int laterAfterPolls = 1;

  /** A waiting POST answers timedOut with what was said so far, as when the turn takes long. */
  volatile boolean timesOut;

  /**
   * SOAR 0.10.1 and later (the default): polls carry botState, botBusy and turnEnded, and a poll
   * with wait long-polls (here: answers at once with the state the wait would have ended in).
   * False: an older SOAR, whose polls have none of these and ignore wait.
   */
  volatile boolean reportsTurns = true;

  /** How many polls after a post the bot stays busy (its turn has not ended), with reportsTurns. */
  volatile int busyPolls = 0;

  /**
   * Faults for the next POSTs, one per POST: "429" (not stored, Retry-After 7), "500" and "drop"
   * (stored, then a 500 or a dropped connection), "500-unstored" and "drop-unstored" (not stored).
   */
  final Deque<String> faults = new ArrayDeque<>();

  private int pollsSincePost;
  private final Map<String, byte[]> files = new LinkedHashMap<>();

  FakeRemote(FakeSoar soar) {
    this.soar = soar;
    soar.on("GET", API, this::whoami);
    soar.on("POST", API + "/messages", this::post);
    soar.on("GET", API + "/messages", this::poll);
    soar.on("GET", API + "/files/[^/]+", this::file);
  }

  private static boolean authorised(Seen s) {
    return ("Bearer " + KEY).equals(s.headers().get("authorization"));
  }

  private static Reply unauthorised() {
    return Reply.json(
        401, "{\"ok\":false,\"error\":\"invalid key (wrong, rotated, disabled or deleted)\"}");
  }

  private synchronized Reply whoami(Seen s) {
    if (!authorised(s)) {
      return unauthorised();
    }
    return Reply.ok("{\"ok\":true,\"bot\":\"demo-support\",\"caller\":\"demo-support-caller\"}");
  }

  /** The POSTs seen. */
  List<Seen> posts() {
    return soar.requests("POST", API + "/messages");
  }

  /** The polls seen. */
  List<Seen> polls() {
    return soar.requests("GET", API + "/messages");
  }

  synchronized List<ObjectNode> toBot() {
    return messages.stream().filter(m -> m.path("direction").asString().equals("to-bot")).toList();
  }

  private synchronized ObjectNode add(String direction, String text, List<String> names) {
    nextSeq += 3; // global seqs: other conversations take the ones between
    ObjectNode m = FakeSoar.J.createObjectNode();
    m.put("seq", nextSeq);
    m.put("messageId", "m" + nextSeq);
    m.put("direction", direction);
    m.put("from", direction.equals("to-bot") ? "demo-support-caller" : "demo-support");
    m.put("text", text);
    m.put("sentAt", "2026-12-02T17:50:13Z");
    ArrayNode a = m.putArray("attachments");
    for (String n : names) {
      a.addObject().put("name", n).put("mimeType", "text/plain").put("size", 1);
    }
    messages.add(m);
    return m;
  }

  private synchronized Reply post(Seen s) {
    if (!authorised(s)) {
      return unauthorised();
    }
    if (conflict != null) {
      return Reply.json(
          409,
          "{\"ok\":false,\"error\":\"the bot is "
              + conflict.replace('_', ' ')
              + "\",\"botState\":\""
              + conflict
              + "\"}");
    }
    String fault = faults.poll();
    if ("429".equals(fault)) {
      return new Reply(
          429,
          "{\"ok\":false,\"error\":\"rate limit\"}".getBytes(StandardCharsets.UTF_8),
          Map.of("Content-Type", "application/json", "Retry-After", "7"));
    }
    if ("500-unstored".equals(fault)) {
      return Reply.json(500, "{\"ok\":false,\"error\":\"boom\"}");
    }
    if ("drop-unstored".equals(fault)) {
      return Reply.drop();
    }
    String type = s.headers().getOrDefault("content-type", "");
    String text;
    List<String> names = new ArrayList<>();
    if (type.startsWith("multipart/form-data")) {
      String body = new String(s.bodyBytes(), StandardCharsets.UTF_8);
      Matcher t =
          Pattern.compile("name=\"text\"\r\n[^\r]*\r\n\r\n(.*?)\r\n--", Pattern.DOTALL)
              .matcher(body);
      text = t.find() ? t.group(1) : "";
      Matcher f = Pattern.compile("name=\"files\"; filename=\"([^\"]*)\"").matcher(body);
      while (f.find()) {
        names.add(f.group(1));
      }
    } else {
      JsonNode body = s.body();
      text = body == null ? "" : body.path("text").asString("");
    }
    if (text.isBlank() && names.isEmpty()) {
      return Reply.json(400, "{\"ok\":false,\"error\":\"'text' is empty and there are no files\"}");
    }
    ObjectNode mine = add("to-bot", text, names);
    pollsSincePost = 0;
    String wait = s.params().get("wait");
    boolean running = botState.equals("running") || botState.equals("starting");
    ObjectNode out = FakeSoar.J.createObjectNode();
    out.put("ok", true)
        .put("messageId", mine.path("messageId").asString())
        .put("seq", mine.path("seq").asLong());
    List<ObjectNode> said = new ArrayList<>();
    if (running) {
      for (String a : answers) {
        ObjectNode r = add("from-bot", a, List.of());
        if (said.isEmpty()) {
          ArrayNode files = r.putArray("attachments");
          answerFiles.forEach((name, bytes) -> {
            String id = "f" + (this.files.size() + 1);
            this.files.put(id, bytes);
            files
                .addObject()
                .put("name", name)
                .put("mimeType", "application/pdf")
                .put("size", bytes.length)
                .put(
                    "url",
                    (fileUrlOverride != null ? fileUrlOverride : soar.base() + API)
                        + "/files/"
                        + id);
          });
        }
        said.add(r);
      }
    }
    if ("drop".equals(fault)) {
      return Reply.drop();
    }
    if ("500".equals(fault)) {
      return Reply.json(500, "{\"ok\":false,\"error\":\"waiting failed\"}");
    }
    if (wait != null && !wait.equals("0")) {
      out.put("botState", botState);
      if (!running) {
        out.put("timedOut", false);
        out.putArray("replies");
        out.put(
            "note",
            "the bot is "
                + botState.replace('_', ' ')
                + ": your message is queued and not waited for; poll GET /messages later");
      } else {
        boolean first = "first".equals(s.params().get("until"));
        ArrayNode replies = out.putArray("replies");
        List<ObjectNode> given = first && !said.isEmpty() ? said.subList(0, 1) : said;
        given.forEach(replies::add);
        out.put("timedOut", timesOut || said.isEmpty());
      }
    }
    return Reply.ok(out.toString());
  }

  private synchronized Reply poll(Seen s) {
    if (!authorised(s)) {
      return unauthorised();
    }
    // With turns reported, the node polls for the state with wait and reads without: only the
    // waiting polls count, as the time that passes; an older SOAR is read without wait.
    if (!reportsTurns || s.params().containsKey("wait")) {
      pollsSincePost++;
    }
    if (!later.isEmpty() && pollsSincePost >= laterAfterPolls && !toBot().isEmpty()) {
      for (String t : later) {
        add("from-bot", t, List.of());
      }
      later = List.of();
    }
    long after = Long.parseLong(s.params().getOrDefault("after", "0"));
    int limit = Integer.parseInt(s.params().getOrDefault("limit", "100"));
    ObjectNode out = FakeSoar.J.createObjectNode();
    out.put("ok", true).put("bot", "demo-support").put("caller", "demo-support-caller");
    ArrayNode list = out.putArray("messages");
    for (ObjectNode m : messages) {
      if (m.path("seq").asLong() > after && list.size() < limit) {
        list.add(m);
      }
    }
    // As SOAR: the last of this page, or `after` itself when the page is empty.
    out.put("lastSeq", list.isEmpty() ? after : list.get(list.size() - 1).path("seq").asLong());
    if (reportsTurns) {
      boolean running = botState.equals("running") || botState.equals("starting");
      boolean busy = running && (pollsSincePost <= busyPolls || !later.isEmpty());
      boolean replied =
          messages.stream()
              .anyMatch(m ->
                  m.path("seq").asLong() > after
                      && m.path("direction").asString().equals("from-bot"));
      boolean ended = replied && !busy;
      out.put("botState", botState);
      out.put("botBusy", busy);
      out.put("turnEnded", ended);
      if (s.params().containsKey("wait")) {
        boolean first = "first".equals(s.params().get("until"));
        out.put("timedOut", running && !(first ? replied : ended));
      }
    }
    return Reply.ok(out.toString());
  }

  private synchronized Reply file(Seen s) {
    if (!authorised(s)) {
      return unauthorised();
    }
    byte[] b = files.get(s.path().substring(s.path().lastIndexOf('/') + 1));
    if (b == null) {
      return Reply.json(404, "{\"ok\":false,\"error\":\"no such file in your conversation\"}");
    }
    return new Reply(200, b, Map.of("Content-Type", "application/pdf"));
  }
}
