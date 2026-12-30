package com.modcron.nodes.soar;

import com.modcron.kit.Why;
import com.modcron.node.Attachment;
import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Overloaded;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "soar-bot",
    name = "SOAR Bot",
    category = "soar-earlier",
    icon = "robot",
    simulateSafe = false,
    description =
        "Talks to one SOAR bot as a remote caller (SOAR: Edit bot → Remote callers), with the"
            + " caller key read from the secret you name. Operations: ask sends the text (and any"
            + " attachments you name) and waits for the bot's answer; send sends without waiting;"
            + " poll reads the conversation after a seq; whoami checks the key. Ask writes {seq,"
            + " messageId, botState, timedOut, replies: [{seq, from, text, sentAt, attachments}],"
            + " text, lastSeq} to the result path, where text is the replies joined by blank lines."
            + " It waits until the bot's turn has ended (or only for its first reply), as SOAR"
            + " reports it (v0.10.1 and later; with an older SOAR, until the bot has been quiet for"
            + " the quiet time), at most the time limit: when the limit is reached the message goes"
            + " to out with timedOut true and what the bot has said so far, not to the error"
            + " output; poll from lastSeq for the rest. A bot whose state (botState) is stopped,"
            + " crashed or host_offline is not waited for: out at once with what it has said and"
            + " SOAR's note if any (the message is queued). Send writes {seq, messageId}; poll and"
            + " whoami write SOAR's answer. SOAR's error answers go to the error output as 'SOAR"
            + " answered <status>: <error>': 400 (empty or malformed message, text over 64 KB,"
            + " attachment too large), 401 (wrong, rotated, disabled or deleted key), 404 (no such"
            + " bot or file), 409 (the bot is terminated or in direct mode; the botState is named),"
            + " and 429 once its waits run out. So do an empty text with no attachment, an"
            + " attachment name the message does not have, and a missing secret. A message is never"
            + " sent twice: a 429 is waited out and a refused connection tried again, but after a"
            + " 5xx or a dropped connection the node first looks in the conversation whether SOAR"
            + " stored the message, and sends it again only if not. The key is never written to a"
            + " message, an error or the log. If the node's context is full, so that the place read"
            + " up to in the conversation cannot be saved, the message is handled all the same (it"
            + " has been sent) and the node's alarm and log say so; the next send reads the"
            + " conversation further back. The message really is sent even in a preview, so this"
            + " node is not safe to simulate."
            + Help.OLDER_API)
public class SoarBot implements ProcessNode<SoarBot.Config> {

  static final List<String> OPERATIONS = List.of("ask", "send", "poll", "whoami");

  /** The remote caller API, under the server address. */
  static final String API = "/api/remote/v1";

  /** SOAR's limit for the text of a message. */
  static final int MAX_TEXT = 64 * 1024;

  /** The longest wait asked of SOAR in one request: proxies may cut longer ones. */
  static final int SOAR_WAIT_SECONDS = 50;

  static final int DEFAULT_TIME_LIMIT = 120;
  static final int MAX_TIME_LIMIT = 600;
  static final int DEFAULT_QUIET = 30;

  /** How often the conversation is read once SOAR's own wait has run out. */
  static final Duration POLL_EVERY = Duration.ofSeconds(2);

  /** SOAR's largest page. */
  static final int PAGE = 500;

  /**
   * How many messages the node reads at a time when it looks through a conversation (catching up
   * before a send, looking for its own message, waiting for replies). A page of {@link #PAGE}
   * messages can pass the client's 10 MB answer cap as soon as they average 21 KB, and the node could then
   * never send in that conversation; 50 messages of the longest text SOAR takes (64 KB) are 3 MB.
   */
  static final int READ_PAGE = 50;

  /** The node context key prefix of the last seq this node knows in a conversation. */
  static final String CURSOR = "lastSeq:";

  static final String KEY_HELP =
      "The name of the secret that holds the caller key (rck_...). A human creates the remote"
          + " caller in SOAR (Edit bot → Remote callers); the key is shown once, so put it into a"
          + " Modcron secret then. The key decides the bot and the conversation.";

  public record Config(
      @Field(
              label = "Service",
              kind = FieldKind.SERVICE,
              serviceType = "soar",
              required = true,
              help = Help.SERVICE)
          String service,
      @Field(label = "Caller key", kind = FieldKind.SECRET, required = true, help = KEY_HELP)
          String callerKey,
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              required = true,
              options = {"ask", "send", "poll", "whoami"},
              defaultValue = "\"ask\"",
              help =
                  "ask: send and wait for the answer. send: send without waiting. poll: read the"
                      + " conversation after a seq. whoami: check the key (the bot and caller"
                      + " names).")
          String operation,
      @Field(
              label = "Text",
              kind = FieldKind.MULTILINE,
              defaultValue = "\"{{payload.text}}\"",
              showWhen = "operation=ask|send",
              help =
                  "The message to the bot (Markdown, up to 64 KB). May be empty if attachments"
                      + " are sent. May use {{path}}.",
              templates = true)
          String text,
      @Field(
              label = "Attachments",
              kind = FieldKind.LIST,
              showWhen = "operation=ask|send",
              help =
                  "Names of the message's attachments to send along (as a multipart upload); *"
                      + " sends all of them. Empty sends none. SOAR's file limit applies (20 MB by"
                      + " default).")
          List<String> attachments,
      @Field(
              label = "Wait for",
              kind = FieldKind.SELECT,
              options = {"turn", "first"},
              defaultValue = "\"turn\"",
              showWhen = "operation=ask",
              help =
                  "turn: every message of the bot until its turn has ended (bots often say 'on"
                      + " it...' first). first: only until its first reply.")
          String waitFor,
      @Field(
              label = "Time limit",
              kind = FieldKind.NUMBER,
              defaultValue = "120",
              showWhen = "operation=ask",
              help =
                  "The most seconds to wait for the answer, 1 to 600. When it is reached the"
                      + " message goes to out with timedOut true and what the bot said so far.")
          Integer timeLimit,
      @Field(
              label = "Quiet time",
              kind = FieldKind.NUMBER,
              defaultValue = "30",
              showWhen = "operation=ask",
              help =
                  "Used only with a SOAR before v0.10.1, for wait for turn, after SOAR's own wait"
                      + " (50 seconds) has run out: that SOAR cannot say when a turn ends, so the"
                      + " turn counts as ended once the bot has replied and then said nothing for"
                      + " this many seconds (0 waits until the time limit). From v0.10.1 SOAR says"
                      + " when the turn has ended, and this is not used.")
          Integer quietSeconds,
      @Field(
              label = "Download attachments",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "operation=ask",
              help =
                  "Fetch the files the bot attached to its replies and add them to the message as"
                      + " attachments (up to 50 MB each); each reply attachment then names its"
                      + " Modcron attachment in 'attachment'. Off: only their names and addresses"
                      + " are in the result.")
          Boolean downloadAttachments,
      @Field(
              label = "After seq",
              kind = FieldKind.TEXT,
              defaultValue = "\"{{payload.lastSeq}}\"",
              showWhen = "operation=poll",
              help =
                  "poll: messages with a seq greater than this. Empty (or a missing path) reads"
                      + " from the start. SOAR's answer has lastSeq, ask's result too: pass it"
                      + " here next time. May use {{path}}.",
              templates = true)
          String after,
      @Field(
              label = "Limit",
              kind = FieldKind.NUMBER,
              defaultValue = "100",
              showWhen = "operation=poll",
              help = "poll: the most messages to read, 1 to 500.")
          Integer limit,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = Help.RESULT_PATH)
          String resultPath) {}

  /** What is sent: the request body and how to recognise it in the conversation. */
  record Outgoing(byte[] body, String contentType, String text, List<String> names) {}

  /** A POST's outcome: SOAR's answer, or the stored message found after the answer was lost. */
  record Posted(JsonNode answer, JsonNode found) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    SentMessage sent = SentMessage.of(host, in); // whatever the node's settings are now, that has been sent
    try {
      Outputs out = handle(in, host, sent);
      SentMessage.forget(host, in);
      return out;
    } catch (NodeError | Overloaded e) {
      SentMessage.forget(host, in); // the message leaves by the error output
      if (sent != null) {
        throw sent.waitingFailed("the bot", e);
      }
      throw e;
    }
    // anything else thrown (the engine ending a wait, a crash it may retry) keeps what was sent
  }

  private Outputs handle(Message in, NodeHost<Config> host, SentMessage sent) throws NodeError {
    Config c = host.config();
    String op = Support.blank(c.operation()) ? "ask" : c.operation();
    if (sent != null && sent.stored()) {
      op = "ask"; // only that operation waits for a reply
    }
    if (!OPERATIONS.contains(op)) {
      throw new NodeError("Unknown operation: " + op);
    }
    String key = SoarClients.secret(host, c.callerKey(), "caller key");
    try {
      SoarClient s = SoarClients.of(host, c.service(), Duration.ofSeconds(SOAR_WAIT_SECONDS + 20));
      String cursorKey = CURSOR + c.service().strip() + ":" + c.callerKey().strip();
      if (sent != null) {
        sent.stillIn(cursorKey);
      }
      return switch (op) {
        case "whoami" ->
            Outputs.to(
                "out", Support.write(in, c.resultPath(), s.call("GET", API, null, null, key)));
        case "poll" -> {
          long after = seq(Support.text(c.after(), in));
          int limit = Support.top(c.limit(), 100, PAGE);
          JsonNode answer =
              s.call(
                  "GET",
                  API + "/messages",
                  Map.of("after", Long.toString(after), "limit", Integer.toString(limit)),
                  null,
                  key);
          // Only a message that was really read moves the cursor: SOAR answers an empty page with
          // the caller's own after as lastSeq, and one from the future would blind every look.
          long read = 0;
          for (JsonNode m : answer.path("messages")) {
            read = Math.max(read, m.path("seq").asLong());
          }
          if (read > 0) {
            remember(host, cursorKey, read);
          }
          yield Outputs.to("out", Support.write(in, c.resultPath(), answer));
        }
        case "send" -> {
          Outgoing o = outgoing(c, in);
          Posted p = sendOnce(host, in, s, key, cursorKey, o, 0, false, sent);
          JsonNode m = p.answer() != null ? p.answer() : p.found();
          ObjectNode result = Support.F.objectNode();
          result.put("seq", m.path("seq").asLong());
          result.put("messageId", m.path("messageId").asString(""));
          remember(host, cursorKey, m.path("seq").asLong());
          yield Outputs.to("out", Support.write(in, c.resultPath(), result));
        }
        default -> ask(c, in, host, s, key, cursorKey, sent);
      };
    } catch (SoarException e) {
      throw scrub(Support.fail(e), key);
    } catch (NodeError e) {
      throw scrub(e, key);
    }
  }

  private Outputs ask(
      Config c,
      Message in,
      NodeHost<Config> host,
      SoarClient s,
      String key,
      String cursorKey,
      SentMessage sent)
      throws NodeError, SoarException {
    boolean first = "first".equals(c.waitFor());
    int limit =
        c.timeLimit() == null
            ? DEFAULT_TIME_LIMIT
            : Math.max(1, Math.min(MAX_TIME_LIMIT, c.timeLimit()));
    int quiet = c.quietSeconds() == null ? DEFAULT_QUIET : Math.max(0, c.quietSeconds());
    TreeMap<Long, JsonNode> replies = new TreeMap<>();
    boolean timedOut = true; // without SOAR's answer the replies are read from the conversation
    SentMessage mine = sent;
    if (mine == null || !mine.stored()) {
      Instant began = host.now();
      Posted p =
          sendOnce(
              host, in, s, key, cursorKey, outgoing(c, in), Math.min(limit, SOAR_WAIT_SECONDS), first, sent);
      ObjectNode answer = Support.F.objectNode();
      JsonNode a = p.answer() != null ? p.answer() : p.found();
      answer.put("messageId", a.path("messageId").asString(""));
      if (p.answer() != null) {
        for (String name : List.of("botState", "note")) {
          if (a.path(name).isString()) {
            answer.set(name, a.get(name));
          }
        }
        for (JsonNode r : a.path("replies")) {
          replies.put(r.path("seq").asLong(), r);
        }
        timedOut = a.path("timedOut").asBoolean(false);
      }
      mine = new SentMessage(cursorKey, a.path("seq").asLong(), 0, answer, began).keep(host, in);
    }
    try {
      return replied(c, in, host, s, key, cursorKey, mine, replies, timedOut, first, quiet, limit);
    } catch (SoarException e) {
      throw mine.waitingFailed("the bot", Support.fail(e));
    } catch (NodeError | Overloaded e) {
      throw mine.waitingFailed("the bot", e);
    }
  }

  /**
   * Sends the message, unless a stop cut the look for one whose answer was lost: that look is then
   * made again first, from where the conversation ended before it was sent.
   */
  private static Posted sendOnce(
      NodeHost<?> host,
      Message in,
      SoarClient s,
      String key,
      String cursorKey,
      Outgoing o,
      int wait,
      boolean first,
      SentMessage sent)
      throws NodeError, SoarException {
    if (sent != null) {
      JsonNode found = look(s, key, o, sent.before(), "the node was stopped before it was read");
      if (found != null) {
        return new Posted(null, found);
      }
    }
    long before = sent != null ? sent.before() : catchUp(host, s, key, cursorKey);
    Runnable answerLost =
        () -> new SentMessage(cursorKey, 0, before, Support.F.objectNode(), host.now()).keep(host, in);
    return post(s, key, o, wait, first, before, answerLost);
  }

  /** Waits for the replies where they are not there yet, and writes the result. */
  private static Outputs replied(
      Config c,
      Message in,
      NodeHost<Config> host,
      SoarClient s,
      String key,
      String cursorKey,
      SentMessage mine,
      TreeMap<Long, JsonNode> replies,
      boolean timedOut,
      boolean first,
      int quiet,
      int limit)
      throws NodeError, SoarException {
    long seq = mine.seq();
    Instant deadline = mine.at().plusSeconds(limit);
    JsonNode said = mine.answer();
    String messageId = said.path("messageId").asString("");
    String botState = said.path("botState").isString() ? said.path("botState").asString() : null;
    String note = said.path("note").isString() ? said.path("note").asString() : null;
    long last = Math.max(seq, replies.isEmpty() ? seq : replies.lastKey());
    if (timedOut) {
      long[] cursor = {last};
      timedOut = awaitTurn(host, s, key, seq, cursor, replies, first, quiet, deadline, limit);
      last = cursor[0];
    }
    remember(host, cursorKey, last);

    Message out = in;
    ObjectNode result = Support.F.objectNode();
    result.put("seq", seq);
    result.put("messageId", messageId);
    if (botState == null) {
      result.putNull("botState");
    } else {
      result.put("botState", botState);
    }
    result.put("timedOut", timedOut);
    ArrayNode list = result.putArray("replies");
    List<String> texts = new ArrayList<>();
    Set<String> taken = new HashSet<>(in.attachments().keySet());
    // Each reply file is read into room reserved for it first; working memory bounds them all.
    try (Downloads downloads =
        new Downloads(host.memory(), host.simulating())) {
      for (JsonNode r : replies.values()) {
        ObjectNode reply = list.addObject();
        reply.put("seq", r.path("seq").asLong());
        reply.put("from", r.path("from").asString(""));
        reply.put("text", r.path("text").asString(""));
        reply.set(
            "sentAt", r.path("sentAt").isMissingNode() ? Support.F.nullNode() : r.get("sentAt"));
        ArrayNode files = reply.putArray("attachments");
        for (JsonNode a : r.path("attachments")) {
          ObjectNode f = a.isObject() ? ((ObjectNode) a).deepCopy() : Support.F.objectNode();
          if (Boolean.TRUE.equals(c.downloadAttachments()) && f.path("url").isString()) {
            String name = unique(f.path("name").asString("file"), taken);
            SoarClient.Raw raw = s.download(s.pathOf(f.path("url").asString()), key, downloads);
            String type =
                f.path("mimeType").isString()
                    ? f.path("mimeType").asString()
                    : raw.headers().getOrDefault("content-type", "application/octet-stream");
            out = downloads.attach(out, name, type, raw.body());
            f.put("attachment", name);
          }
          files.add(f);
        }
        if (!reply.path("text").asString().isEmpty()) {
          texts.add(reply.path("text").asString());
        }
      }
    }
    result.put("text", String.join("\n\n", texts));
    result.put("lastSeq", last);
    if (note != null) {
      result.put("note", note);
    }
    return Outputs.to("out", Support.write(out, c.resultPath(), result));
  }

  /**
   * After SOAR's own wait ran out (or its answer was lost), until the turn has ended (or the first
   * reply came, for wait for first) or the deadline (SOAR 0.10.1 and later):
   *
   * <ul>
   *   <li>A <b>waiting poll</b> asks for the state only: {@code GET /messages?after=<our
   *       seq>&limit=1&wait=<s>}. SOAR's rule (at least one reply after {@code after}, and the turn
   *       ended since) is relative to {@code after}, so it stays on our message; moving it past the
   *       bot's replies would wait for a further reply that may never come.
   *   <li>A <b>read</b> then takes what is new from a cursor at the last message read, page by
   *       page, without waiting, so nothing is read twice.
   * </ul>
   *
   * <p>The loop ends at the deadline, however early SOAR or a proxy answers. A poll that comes back
   * at once without progress is followed by a short pause; a run of such polls also ends it (in a
   * preview the clock does not move). A SOAR before 0.10.1 has no {@code turnEnded} in its answer:
   * then the quiet-time rule is used ({@link #pollReplies}). Returns whether it timed out.
   */
  private static boolean awaitTurn(
      NodeHost<?> host,
      SoarClient s,
      String key,
      long seq,
      long[] cursor,
      TreeMap<Long, JsonNode> replies,
      boolean first,
      int quiet,
      Instant deadline,
      int limit)
      throws NodeError, SoarException {
    int quickInARow = 0;
    while (true) {
      long left = Duration.between(host.now(), deadline).toSeconds();
      int wait = (int) Math.max(1, Math.min(SOAR_WAIT_SECONDS, left));
      Map<String, String> query = new LinkedHashMap<>();
      query.put("after", Long.toString(seq));
      query.put("limit", "1");
      query.put("wait", Integer.toString(wait));
      if (first) {
        query.put("until", "first");
      }
      long began = System.nanoTime();
      JsonNode a = s.call("GET", API + "/messages", query, null, key);
      if (!a.has("turnEnded")) {
        // SOAR before 0.10.1: no long poll and no end of turn: the quiet-time rule.
        return pollReplies(host, s, key, seq, cursor, replies, first, quiet, deadline, limit);
      }
      int before = replies.size();
      List<JsonNode> fresh = new ArrayList<>();
      walk(s, key, cursor, fresh);
      take(fresh, seq, cursor, replies);
      if (first ? !replies.isEmpty() : a.path("turnEnded").asBoolean(false)) {
        return false;
      }
      String state = a.path("botState").asString("");
      if (state.equals("stopped") || state.equals("crashed") || state.equals("host_offline")) {
        return true; // nobody will answer soon; SOAR does not wait for it either
      }
      if (!host.now().isBefore(deadline)) {
        return true;
      }
      boolean quick = System.nanoTime() - began < 1_000_000_000L && replies.size() == before;
      quickInARow = quick ? quickInARow + 1 : 0;
      if (quickInARow >= MAX_QUICK_POLLS) {
        return true;
      }
      if (quick) {
        host.sleep(POLL_EVERY); // not to hammer SOAR when something answers at once
      }
    }
  }

  /** Waiting polls in a row that come back at once with nothing new before the node gives up. */
  static final int MAX_QUICK_POLLS = 30;

  /** Keeps the bot's messages after {@code seq}; moves the cursor. Returns how many were read. */
  private static int take(
      Iterable<JsonNode> messages, long seq, long[] cursor, TreeMap<Long, JsonNode> replies) {
    int n = 0;
    for (JsonNode m : messages) {
      n++;
      long at = m.path("seq").asLong();
      cursor[0] = Math.max(cursor[0], at);
      if ("from-bot".equals(m.path("direction").asString("")) && at > seq) {
        replies.putIfAbsent(at, m);
      }
    }
    return n;
  }

  /**
   * For a SOAR before 0.10.1: reads the conversation until the bot has replied (wait for first) or
   * has been quiet for the quiet time after replying (wait for turn: that SOAR does not show when a
   * turn ends), or until the deadline. Always reads at least once, so what arrived until the
   * deadline is in. Returns whether it timed out.
   */
  private static boolean pollReplies(
      NodeHost<?> host,
      SoarClient s,
      String key,
      long seq,
      long[] cursor,
      TreeMap<Long, JsonNode> replies,
      boolean first,
      int quiet,
      Instant deadline,
      int limit)
      throws NodeError, SoarException {
    Instant lastNew = host.now();
    // A bound on the reads besides the deadline: in a preview sleep returns at once.
    int maxPolls = (int) (limit / POLL_EVERY.toSeconds()) + 2;
    for (int polls = 0; ; polls++) {
      for (JsonNode m : page(s, key, cursor)) {
        if ("from-bot".equals(m.path("direction").asString(""))
            && m.path("seq").asLong() > seq
            && replies.putIfAbsent(m.path("seq").asLong(), m) == null) {
          lastNew = host.now();
        }
      }
      if (!replies.isEmpty()) {
        if (first) {
          return false;
        }
        if (quiet > 0 && !host.now().isBefore(lastNew.plusSeconds(quiet))) {
          return false;
        }
      }
      if (!host.now().isBefore(deadline) || polls >= maxPolls) {
        return true;
      }
      host.sleep(POLL_EVERY);
    }
  }

  /** Every message after {@code cursor[0]}, page by page; moves the cursor to the last one. */
  private static List<JsonNode> page(SoarClient s, String key, long[] cursor)
      throws NodeError, SoarException {
    List<JsonNode> all = new ArrayList<>();
    walk(s, key, cursor, all);
    return all;
  }

  /**
   * Reads the conversation after {@code cursor[0]} in pages of {@link #READ_PAGE}, moves the cursor
   * to the last message and hands each message to {@code sink} (null to keep none of them).
   */
  private static void walk(SoarClient s, String key, long[] cursor, List<JsonNode> sink)
      throws NodeError, SoarException {
    while (true) {
      JsonNode a =
          s.call(
              "GET",
              API + "/messages",
              Map.of("after", Long.toString(cursor[0]), "limit", Integer.toString(READ_PAGE)),
              null,
              key);
      int n = 0;
      for (JsonNode m : a.path("messages")) {
        if (sink != null) {
          sink.add(m);
        }
        cursor[0] = Math.max(cursor[0], m.path("seq").asLong());
        n++;
      }
      if (n < READ_PAGE) {
        return;
      }
    }
  }

  /**
   * The last seq of the conversation before sending, for the look-before-resend check. SOAR has no
   * cheap call for it: {@code lastSeq} of a poll is the last message of that page, or {@code after}
   * itself when the page is empty. So the node keeps the last seq it saw in its node context and
   * reads on from there (one short request normally; from the start once, on first use).
   */
  private static long catchUp(NodeHost<?> host, SoarClient s, String key, String cursorKey)
      throws NodeError, SoarException {
    JsonNode saved = host.context(Context.Level.NODE).get(cursorKey);
    long[] cursor = {saved == null ? 0 : saved.asLong(0)};
    walk(s, key, cursor, null); // only where it ends matters, so no message is kept
    remember(host, cursorKey, cursor[0]);
    return cursor[0];
  }

  /**
   * Keeps the highest seq seen in the node context. The cursor only shortens the next look before a
   * send, so a refusal (the context is full) never fails the operation, which has been done by then
   * and must not be sent again: a warn line and the node's alarm say so, and the next look reads
   * further back.
   */
  private static void remember(NodeHost<?> host, String cursorKey, long seq) {
    try {
      host.context(Context.Level.NODE)
          .update(
              cursorKey,
              old -> Support.F.numberNode(Math.max(seq, old == null ? 0 : old.asLong(0))));
      host.clearAlarm(); // this node raises no other alarm: a write that works ends the full one
    } catch (ContextFull e) {
      String text =
          "Context is full: the place read up to in the conversation could not be saved. The"
              + " message is handled all the same; the next send reads the conversation further"
              + " back first. Free room in the context or raise modcron.context.memory. "
              + Why.of(e);
      host.log().warn(text);
      host.alarm(text);
    }
  }

  /**
   * Sends the message, never twice. A 429 is waited out (Retry-After) and a connection that was
   * refused before anything was sent is tried again. After a 5xx or a lost answer SOAR may have
   * stored it (it stores before it waits), so the conversation after {@code before} is read first:
   * if our message is there it is not sent again; if not, it is.
   */
  private static Posted post(
      SoarClient s,
      String key,
      Outgoing o,
      int wait,
      boolean first,
      long before,
      Runnable answerLost)
      throws NodeError, SoarException {
    Map<String, String> query =
        wait > 0
            ? first
                ? Map.of("wait", Integer.toString(wait), "until", "first")
                : Map.of("wait", Integer.toString(wait))
            : null;
    for (int attempt = 1; ; attempt++) {
      boolean last = attempt >= s.maxTries();
      SoarClient.Raw r;
      try {
        r =
            s.once(
                "POST",
                API + "/messages",
                query,
                o.body(),
                o.contentType(),
                key,
                SoarClient.MAX_ANSWER_BYTES);
      } catch (SoarClient.Unsent e) {
        if (last) {
          throw new NodeError(Why.of(e) + "; the message was not sent");
        }
        s.pause(SoarClient.waitMillis(null, attempt));
        continue;
      } catch (SoarClient.Lost e) {
        answerLost.run(); // the look may pause, and a stop there has the message handled again
        JsonNode found = look(s, key, o, before, e.getMessage());
        if (found != null) {
          return new Posted(null, found);
        }
        if (last) {
          throw new NodeError(Why.of(e) + "; SOAR did not store the message");
        }
        s.pause(SoarClient.waitMillis(null, attempt));
        continue;
      }
      int status = r.status();
      if (status >= 200 && status < 300) {
        try {
          return new Posted(r.json(), null);
        } catch (RuntimeException e) {
          throw SoarClient.notJson(e);
        }
      }
      if (status == 429 && !last) {
        s.pause(SoarClient.waitMillis(r.headers().get("retry-after"), attempt));
        continue;
      }
      if (status >= 500) {
        SoarException error = SoarClient.error(status, r.body());
        answerLost.run();
        JsonNode found = look(s, key, o, before, error.describe());
        if (found != null) {
          return new Posted(null, found);
        }
        if (!last) {
          s.pause(SoarClient.waitMillis(r.headers().get("retry-after"), attempt));
          continue;
        }
        throw error;
      }
      throw SoarClient.error(status, r.body());
    }
  }

  /**
   * Our message in the conversation after {@code before}: the first message to the bot with the
   * same text and attachment names, or null if SOAR did not store it.
   */
  private static JsonNode look(SoarClient s, String key, Outgoing o, long before, String why)
      throws NodeError {
    List<JsonNode> after;
    try {
      after = page(s, key, new long[] {before});
    } catch (SoarException | NodeError e) {
      String what = e instanceof SoarException se ? se.describe() : Why.of(e);
      throw new NodeError(
          "The answer to sending was lost ("
              + why
              + ") and reading the conversation to see whether SOAR stored the message failed ("
              + what
              + "): not sent again, so it is not sent twice");
    }
    for (JsonNode m : after) {
      if (!"to-bot".equals(m.path("direction").asString(""))) {
        continue;
      }
      List<String> names = new ArrayList<>();
      for (JsonNode a : m.path("attachments")) {
        names.add(a.path("name").asString(""));
      }
      if (m.path("text").asString("").strip().equals(o.text().strip()) && names.equals(o.names())) {
        return m;
      }
    }
    return null;
  }

  /** The request body: JSON for text alone, multipart with attachments. */
  static Outgoing outgoing(Config c, Message in) throws NodeError {
    String text = Support.render(c.text(), in);
    List<Attachment> files = chosen(c.attachments(), in);
    if (text.isBlank() && files.isEmpty()) {
      throw new NodeError("There is no text and no attachment to send");
    }
    if (text.getBytes(StandardCharsets.UTF_8).length > MAX_TEXT) {
      throw new NodeError("The text is longer than SOAR's limit of 64 KB");
    }
    List<String> names = files.stream().map(Attachment::name).toList();
    if (files.isEmpty()) {
      ObjectNode body = SoarClient.object().put("text", text);
      return new Outgoing(SoarClient.JSON.writeValueAsBytes(body), "application/json", text, names);
    }
    String boundary = "modcron-" + UUID.randomUUID();
    ByteArrayOutputStream b = new ByteArrayOutputStream();
    if (!text.isEmpty()) {
      part(
          b,
          boundary,
          "Content-Disposition: form-data; name=\"text\"",
          "text/plain; charset=UTF-8",
          text.getBytes(StandardCharsets.UTF_8));
    }
    for (Attachment a : files) {
      part(
          b,
          boundary,
          "Content-Disposition: form-data; name=\"files\"; filename=\"" + quoted(a.name()) + "\"",
          a.contentType() == null
              ? "application/octet-stream"
              : a.contentType().replaceAll("[\r\n]", ""),
          a.copyBytes());
    }
    b.writeBytes(("--" + boundary + "--\r\n").getBytes(StandardCharsets.UTF_8));
    return new Outgoing(b.toByteArray(), "multipart/form-data; boundary=" + boundary, text, names);
  }

  private static void part(
      ByteArrayOutputStream b, String boundary, String disposition, String type, byte[] data) {
    String head = "--" + boundary + "\r\n" + disposition + "\r\nContent-Type: " + type + "\r\n\r\n";
    b.writeBytes(head.getBytes(StandardCharsets.UTF_8));
    b.writeBytes(data);
    b.writeBytes("\r\n".getBytes(StandardCharsets.UTF_8));
  }

  /** A file name for a quoted header value: no quote, backslash or line break. */
  static String quoted(String name) {
    return name.replace("\\", "_").replace("\"", "_").replace("\r", "").replace("\n", "");
  }

  /** The message's attachments the field names ({@code *} = all), in order, each once. */
  static List<Attachment> chosen(List<String> names, Message in) throws NodeError {
    List<Attachment> out = new ArrayList<>();
    for (String name : Support.texts(names, in)) {
      if (name.equals("*")) {
        in.attachments().values().stream().filter(a -> !out.contains(a)).forEach(out::add);
        continue;
      }
      Attachment a = in.attachments().get(name);
      if (a == null) {
        throw new NodeError("The message has no attachment named " + name);
      }
      if (!out.contains(a)) {
        out.add(a);
      }
    }
    return out;
  }

  /** The name, or the name with (2), (3) ... if the message already has one by that name. */
  static String unique(String name, Set<String> taken) {
    String base = name.isBlank() ? "file" : name;
    String n = base;
    for (int i = 2; taken.contains(n); i++) {
      int dot = base.lastIndexOf('.');
      n =
          dot > 0
              ? base.substring(0, dot) + " (" + i + ")" + base.substring(dot)
              : base + " (" + i + ")";
    }
    taken.add(n);
    return n;
  }

  /** A seq from a field: empty is 0 (from the start). */
  static long seq(String text) throws NodeError {
    if (text.isEmpty() || text.equals("null")) {
      return 0;
    }
    try {
      return Math.max(0, Long.parseLong(text));
    } catch (NumberFormatException e) {
      throw new NodeError("After seq is not a number: " + text);
    }
  }

  /** The same error with the key blanked, should it ever be in the text. */
  static NodeError scrub(NodeError e, String key) {
    String m = e.getMessage();
    if (m == null || key.isEmpty() || !m.contains(key)) {
      return e;
    }
    return new NodeError(m.replace(key, "***"));
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    Support.checkService(c.service(), draft, problems);
    String op = c.operation();
    if (Support.blank(op) || !OPERATIONS.contains(op)) {
      problems.add(Problem.error("operation", "Choose an operation."));
      return problems;
    }
    if (Support.blank(c.callerKey())) {
      problems.add(Problem.error("callerKey", "Name the secret that holds the caller key."));
    } else if (!draft.secretExists(c.callerKey().strip())) {
      problems.add(Problem.warning("callerKey", "There is no secret with this name yet."));
    }
    if (op.equals("ask") || op.equals("send")) {
      Support.checkTemplate("text", c.text(), problems);
      boolean noFiles =
          c.attachments() == null || c.attachments().stream().allMatch(Support::blank);
      if (Support.blank(c.text()) && noFiles) {
        problems.add(Problem.error("text", "There is no text and no attachment to send."));
      }
    }
    if (op.equals("ask")) {
      if (c.timeLimit() != null && (c.timeLimit() < 1 || c.timeLimit() > MAX_TIME_LIMIT)) {
        problems.add(Problem.error("timeLimit", "The time limit is 1 to 600 seconds."));
      }
      if (c.quietSeconds() != null && c.quietSeconds() < 0) {
        problems.add(Problem.error("quietSeconds", "The quiet time cannot be negative."));
      }
    }
    if (op.equals("poll")) {
      Support.checkTemplate("after", c.after(), problems);
      if (c.limit() != null && (c.limit() < 1 || c.limit() > PAGE)) {
        problems.add(Problem.error("limit", "The limit is 1 to 500."));
      }
    }
    Support.checkResultPath(c.resultPath(), problems);
    return problems;
  }
}
