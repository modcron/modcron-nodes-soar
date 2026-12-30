package com.modcron.nodes.soar;

import com.modcron.kit.Why;
import com.modcron.kit.KitAnswer;
import com.modcron.kit.KitHttp;
import com.modcron.kit.KitRequest;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "soar-integration-bot",
    name = "SOAR Bot (integration)",
    category = "soar",
    icon = "robot",
    simulateSafe = false,
    description =
        "Sends a message to a SOAR bot through SOAR's integration API (service type"
            + " soar-integration) as the sender you name, and can wait for the bot's reply. A"
            + " human or bot name as sender sends as them, in their own conversation with the bot;"
            + " any other name is an outside sender the bot can reply to. Writes {messageId, seq,"
            + " botState, botBusy, turnEnded, timedOut, replies: [{seq, from, text, sentAt,"
            + " attachments}]} to the result path, and with Reply text at also the replies' text"
            + " joined by blank lines. The files sent are listed in sentAttachments and, unless Keep"
            + " sent files on the result is on, no longer carried by the Modcron message. Waiting"
            + " (up to 600 s) lasts until the end of the bot's turn or its first reply: up to 120 s in the sending call itself, beyond that by reading"
            + " the conversation until the time is up. If the time runs out first the result has"
            + " timedOut true and what the bot said so far, and goes to out (or to the error"
            + " output, with Timeout is an error). A bot that is stopped, crashed or on an offline"
            + " host is not waited for: the result says so in note, with timedOut false. A"
            + " message is never sent twice: once the call may have reached SOAR it is not repeated, and its error says it may or may not have"
            + " been sent. Errors go to the error output in words: a refused integration key"
            + " (401), a capability SOAR has switched off (403, named), a sender SOAR will not let send"
            + " to the bot (403, with SOAR's words), SOAR's own words for the rest (400, 404, 409,"
            + " 429 after its waits), and SOAR out of reach. The key never"
            + " appears in a message, an error or the log. When the node starts it reads SOAR's"
            + " capabilities: the log names SOAR's version and how many are enabled, and its alarm"
            + " says if this node's are switched off or SOAR cannot be reached. Simulated, it sends"
            + " nothing and shows the request it would make.")
public class SoarIntegrationBot implements ProcessNode<SoarIntegrationBot.Config> {

  /** The longest wait SOAR holds one request for. */
  static final int SOAR_WAIT = 120;

  /** The longest wait for the reply. */
  static final int MAX_WAIT = 600;

  /** Messages read at a time when a page of the conversation is read without waiting. */
  static final int READ_PAGE = 50;

  /** Waiting reads in a row that come back at once with nothing new before the node gives up. */
  static final int MAX_QUICK_READS = 30;

  /** The pause after a waiting read that came back at once with nothing new. */
  static final Duration QUICK_PAUSE = Duration.ofSeconds(2);

  /** How much longer than SOAR's hold the node waits for SOAR's answer. */
  static final Duration MARGIN = Duration.ofSeconds(30);

  static final String TURN = "the end of its turn";
  static final String FIRST = "its first reply";

  public record Config(
      @Field(
              label = "Service",
              kind = FieldKind.SERVICE,
              serviceType = "soar-integration",
              required = true,
              help = Integration.SERVICE_HELP)
          String service,
      @Field(
              label = "Bot",
              kind = FieldKind.SELECT,
              required = true,
              optionsFrom = LiveLists.BOTS,
              optionsDependOn = {"service"},
              help =
                  "The bot, chosen from the SOAR the service names (its team and state shown), or"
                      + " typed as SOAR shows it. May use {{path}}.",
              templates = true)
          String bot,
      @Field(label = "Sender", help = Integration.SENDER_HELP, templates = true)
          String sender,
      @Field(
              label = "Answer as",
              help =
                  "Optional: one of this integration's addresses in SOAR (such as one a SOAR Bot"
                      + " In (integration) node registered, {{payload.address}} in a flow it"
                      + " starts). Set, the message is sent under the address, in the bot's"
                      + " conversation with it, and Sender is not used. The address must be this"
                      + " integration's and active, else nothing is sent and the error says why."
                      + " Empty: sent as the Sender. May use {{path}}.",
              templates = true)
          String answerAs,
      @Field(
              label = "Text",
              kind = FieldKind.MULTILINE,
              defaultValue = "\"{{payload}}\"",
              help =
                  "The message to the bot (Markdown, up to 65,536 characters). May be empty if"
                      + " attachments are sent. May use {{path}}.",
              templates = true)
          String text,
      @Field(
              label = "Attachments",
              kind = FieldKind.LIST,
              help = Integration.ATTACHMENTS_HELP,
              templates = true)
          List<String> attachments,
      @Field(
              label = "Wait for the reply",
              kind = FieldKind.NUMBER,
              defaultValue = "0",
              help =
                  "Seconds to wait for the bot's reply, up to 600; 0 sends without waiting. Up to"
                      + " 120 s SOAR holds the sending call; beyond that the node reads the"
                      + " conversation until the time is up.")
          Integer waitSeconds,
      @Field(
              label = "Until",
              kind = FieldKind.SELECT,
              options = {TURN, FIRST},
              defaultValue = "\"" + TURN + "\"",
              help =
                  "What the wait is for: the end of the bot's turn (bots often say 'on it…'"
                      + " first, then work), or only its first reply.")
          String until,
      @Field(
              label = "Timeout is an error",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "Off: when the wait runs out the result goes to out with timedOut true and what"
                      + " the bot said so far. On: it goes to the error output, with the result.")
          Boolean timeoutIsError,
      @Field(
              label = "Keep sent files on the result",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help = Integration.KEEP_FILES_HELP)
          Boolean keepSentFiles,
      @Field(
              label = "Reply text at",
              kind = FieldKind.PATH,
              help =
                  "Optional: a path under payload where the replies' text, joined by blank lines,"
                      + " is also written, for simple flows.")
          String replyTextAt,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = Help.RESULT_PATH)
          String resultPath) {}

  @Override
  public List<com.modcron.node.Choice> options(
      String source, Config c, com.modcron.node.FormView form) throws NodeError {
    return LiveLists.bots(form, c.service());
  }

  @Override
  public void start(NodeHost<Config> host) {
    Config c = host.config();
    Set<String> needs = new LinkedHashSet<>(List.of("bot.message"));
    if (waitOf(c) > SOAR_WAIT) {
      needs.add("bot.messages");
    }
    Integration.check(host, c.service(), needs);
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    SentMessage sent = SentMessage.of(host, in); // whatever the node's settings are now, that has been sent
    try {
      Outputs out = handle(in, host, sent);
      SentMessage.forget(host, in);
      return out;
    } catch (NodeError | com.modcron.node.Overloaded e) {
      SentMessage.forget(host, in); // the message leaves by the error output
      if (sent != null) {
        throw sent.waitingFailed(sent.answer().path("bot").asString("the bot"), e);
      }
      throw e;
    }
    // anything else thrown (the engine ending a wait, a crash it may retry) keeps what was sent
  }

  private Outputs handle(Message in, NodeHost<Config> host, SentMessage sent) throws NodeError {
    Config c = host.config();
    // a wait that was cut goes on in the conversation the message was sent to
    String bot =
        sent != null ? sent.answer().path("bot").asString("") : Support.required(c.bot(), in, "bot");
    String address = Support.blank(c.answerAs()) ? "" : Support.text(c.answerAs(), in).strip();
    String sender =
        sent != null
            ? sent.answer().path("sender").asString("")
            : address.isEmpty() ? Support.text(c.sender(), in) : address;
    String conversation = c.service() == null ? "" : c.service().strip();
    if (sent != null) {
      sent.stillIn(conversation);
    }
    String text = Support.render(c.text(), in);
    int wait = waitOf(c);
    boolean first = FIRST.equals(c.until());
    int hold = Math.min(wait, SOAR_WAIT);
    String path = "/bots/" + Integration.segment(bot) + "/messages";
    Map<String, String> query = new LinkedHashMap<>();
    if (hold > 0) {
      query.put("wait", Integer.toString(hold));
      if (first) {
        query.put("until", "first");
      }
    }
    SoarIntegrationService s = Integration.service(host, c.service());
    try {
      Integration.Body body =
          Integration.body(text, sender, Integration.attachments(c.attachments(), in));
      if (host.simulating()) {
        return Outputs.to("out", Support.write(in, c.resultPath(), preview(path, query, body, wait)));
      }
      if (sent == null && !address.isEmpty()) {
        checkAddress(host, s, address);
      }
      Instant began = sent != null ? sent.at() : host.now();
      Instant deadline = began.plusSeconds(wait);
      try (KitHttp http = Integration.client(host, s, Duration.ofSeconds(hold).plus(MARGIN), 5)) {
        KitRequest post = KitRequest.post(path).body(body::open, body.length(), "application/json");
        query.forEach(post::query);
        JsonNode a;
        if (sent != null) {
          a = sent.answer();
        } else {
          try (Integration.Prepaid answer =
                  Integration.prepay(
                      host, hold > 0 ? Integration.WAIT_ANSWER_CAP : Integration.SEND_ANSWER_CAP);
              KitHttp poster =
                  Integration.client(host, s, Duration.ofSeconds(hold).plus(MARGIN), 5, answer)) {
            a = Integration.post(poster, post);
          }
        }
        ObjectNode result = Support.F.objectNode();
        if (!a.path("seq").isNumber()) {
          // SOAR always numbers a bot's message. Without it there is nothing to read on from: never
          // from the start of the conversation, which would report earlier replies as new.
          throw new NodeError(
              "SOAR's answer to the send to "
                  + bot
                  + " had no seq. The message may have been sent; it was not sent again, and no"
                  + " reply was read");
        }
        long seq = a.path("seq").asLong();
        result.put("messageId", a.path("messageId").asString(""));
        result.put("seq", seq);
        result.set("botState", a.path("botState").isString() ? a.get("botState") : Support.F.nullNode());
        result.set("botBusy", bool(a.path("botBusy")));
        TreeMap<Long, JsonNode> replies = new TreeMap<>();
        for (JsonNode r : a.path("replies")) {
          replies.put(r.path("seq").asLong(), r);
        }
        boolean turnEnded = a.path("turnEnded").asBoolean(false);
        boolean timedOut = sent != null || wait > 0 && a.path("timedOut").asBoolean(false);
        String note = a.path("note").isString() ? a.path("note").asString() : null;
        if (sent != null || timedOut && wait > SOAR_WAIT && !stoppedBot(a)) {
          if (sent == null) {
            ObjectNode kept = Support.F.objectNode().put("bot", bot).put("sender", sender);
            for (String name : List.of("seq", "messageId", "botState", "botBusy", "note")) {
              if (a.has(name)) {
                kept.set(name, a.get(name));
              }
            }
            new SentMessage(conversation, seq, 0, kept, began).keep(host, in);
          }
          Waited w;
          try {
            w = keepWaiting(host, http, bot, sender, seq, first, deadline, sent != null, replies, result);
          } catch (NodeError | com.modcron.node.Overloaded e) {
            // The message is with SOAR: say so, so that nobody sends it again.
            throw new NodeError(
                "The message was sent to "
                    + bot
                    + " (seq "
                    + seq
                    + "), but waiting for its reply failed: "
                    + Why.of(e));
          }
          timedOut = w.timedOut();
          turnEnded = w.turnEnded();
        }
        if (wait > 0) {
          result.put("turnEnded", turnEnded);
          result.put("timedOut", timedOut);
        } else {
          result.putNull("turnEnded");
          result.put("timedOut", false);
        }
        ArrayNode list = result.putArray("replies");
        List<String> texts = new ArrayList<>();
        for (JsonNode r : replies.values()) {
          ObjectNode reply = list.addObject();
          reply.put("seq", r.path("seq").asLong());
          reply.put("from", r.path("from").asString(""));
          reply.put("text", r.path("text").asString(""));
          reply.set("sentAt", r.path("sentAt").isString() ? r.get("sentAt") : Support.F.nullNode());
          reply.set(
              "attachments",
              r.path("attachments").isArray() ? r.get("attachments") : Support.F.arrayNode());
          if (!r.path("text").asString("").isEmpty()) {
            texts.add(r.path("text").asString());
          }
        }
        if (note == null && stoppedBot(a)) {
          note =
              "The bot is "
                  + a.path("botState").asString().replace('_', ' ')
                  + ": the message is queued and was not waited for";
        }
        if (note != null) {
          result.put("note", note);
        }
        host.clearAlarm();
        Message out =
            Integration.afterSend(
                in, c.resultPath(), result, body, Boolean.TRUE.equals(c.keepSentFiles()));
        if (!Support.blank(c.replyTextAt())) {
          out =
              Support.write(out, c.replyTextAt(), Support.F.stringNode(String.join("\n\n", texts)));
        }
        if (timedOut && Boolean.TRUE.equals(c.timeoutIsError())) {
          return Outputs.error(
              out,
              (first ? "The bot had not replied" : "The bot's turn had not ended")
                  + " after "
                  + wait
                  + " s (the result holds what it said so far)");
        }
        return Outputs.to("out", out);
      }
    } catch (NodeError e) {
      Integration.alarmFor(host, e);
      throw scrub(Integration.notAllowed(e, "'" + sender + "' send to '" + bot + "'"), s.key());
    }
  }

  /**
   * Before a message is sent under an address: SOAR lists it as this integration's and active
   * (SOAR's list, kept a minute for every node of the service, asked again once before a refusal).
   * Else the words, and nothing is sent. Where SOAR's list cannot be read (Manage its addresses
   * switched off, and Messages to its addresses without the feature list-addresses) a poll of
   * the stream for the address tells whether it is the integration's; a deactivated one is refused by SOAR itself (409), and nothing is sent.
   */
  static void checkAddress(NodeHost<?> host, SoarIntegrationService s, String address)
      throws NodeError {
    if (!Addresses.valid(address)) {
      throw new NodeError(
          "Not sent: '"
              + address
              + "' (Answer as) is not an address: lowercase words separated by hyphens, at most "
              + Addresses.MAX_NAME
              + " characters");
    }
    JsonNode found;
    try {
      if (!Addresses.listReadable(Integration.Shared.capabilities(host, s))) {
        // SOAR's list cannot be read: a poll of the stream for the address tells whether it is
        // the integration's; whether it is active, SOAR's answer to the send says (409).
        if (Addresses.probe(host, s, address)) {
          return;
        }
        found = null;
      } else {
        found = Addresses.find(Addresses.list(host, s), address);
        if (found == null || !found.path("active").asBoolean(false)) {
          Addresses.stale(s);
          found = Addresses.find(Addresses.list(host, s), address);
        }
      }
    } catch (NodeError | com.modcron.node.Overloaded e) {
      // SOAR out of reach or short of memory: the send says what is wrong.
      return;
    }
    if (found == null) {
      throw new NodeError(
          "Not sent: '"
              + address
              + "' (Answer as) is not one of this integration's addresses in SOAR. Register it"
              + " with a SOAR Bot In (integration) node, or ask a SOAR admin to add it for this"
              + " integration in Settings › Modcron in SOAR; or leave Answer as empty to send as"
              + " the Sender");
    }
    if (!found.path("active").asBoolean(false)) {
      throw new NodeError(
          "Not sent: the address '"
              + address
              + "' (Answer as) is deactivated in SOAR. A SOAR admin can switch it on again in"
              + " Settings › Modcron in SOAR; a SOAR Bot In (integration) node with this address"
              + " switches it on when it starts");
    }
  }

  /** The outcome of the wait after SOAR's own hold ran out. */
  record Waited(boolean timedOut, boolean turnEnded) {}

  /**
   * After SOAR's hold of the sending call (120 s) ran out with the wait not over: reads the
   * conversation with {@code GET /bots/{bot}/messages?sender=&after=<our seq>&wait=N} until the
   * turn has ended (or the first reply came), the bot is stopped, crashed or its host offline, or
   * the deadline. {@code after} stays on our message, as SOAR's turn rule is relative to it; a full
   * page is read on without waiting. These reads are safe to repeat, so the kit tries them again
   * after an outage. A read that comes back at once with nothing new is followed by a short pause,
   * and a run of them ends the wait (in a preview the clock may not move).
   */
  private static Waited keepWaiting(
      NodeHost<?> host,
      KitHttp http,
      String bot,
      String sender,
      long seq,
      boolean first,
      Instant deadline,
      boolean goesOn,
      TreeMap<Long, JsonNode> replies,
      ObjectNode result)
      throws NodeError {
    String path = "/bots/" + Integration.segment(bot) + "/messages";
    int quick = 0;
    for (int reads = 0; ; reads++) {
      long left = Duration.between(host.now(), deadline).toSeconds();
      // after a stop past the deadline, what came meanwhile is still read once
      if (left < 1 && (reads > 0 || !goesOn)) {
        return new Waited(true, false);
      }
      int hold = (int) Math.max(1, Math.min(SOAR_WAIT, left));
      KitRequest get =
          KitRequest.get(path)
              .query("sender", sender)
              .query("after", Long.toString(seq))
              .query("limit", Integer.toString(READ_PAGE))
              .query("wait", Integer.toString(hold))
              .timeout(Duration.ofSeconds(hold).plus(MARGIN));
      if (first) {
        get.query("until", "first");
      }
      long began = System.nanoTime();
      int before = replies.size();
      JsonNode a;
      try (KitAnswer answer = http.send(get)) {
        a = Integration.json(answer);
      }
      take(a.path("messages"), seq, replies);
      if (a.path("messages").size() >= READ_PAGE) {
        readOn(http, path, sender, a.path("lastSeq").asLong(seq), seq, replies);
      }
      if (a.path("botState").isString()) {
        result.put("botState", a.path("botState").asString());
      }
      result.set("botBusy", bool(a.path("botBusy")));
      boolean ended = a.path("turnEnded").asBoolean(false);
      if (first ? !replies.isEmpty() : ended) {
        return new Waited(false, ended);
      }
      if (stoppedBot(a)) {
        return new Waited(true, ended);
      }
      boolean nothing = System.nanoTime() - began < 1_000_000_000L && replies.size() == before;
      quick = nothing ? quick + 1 : 0;
      if (quick >= MAX_QUICK_READS) {
        return new Waited(true, ended);
      }
      if (nothing) {
        host.sleep(QUICK_PAUSE);
      }
    }
  }

  /** Reads the rest of a full page's conversation, page by page, without waiting. */
  private static void readOn(
      KitHttp http,
      String path,
      String sender,
      long from,
      long seq,
      TreeMap<Long, JsonNode> replies)
      throws NodeError {
    long after = from;
    while (true) {
      JsonNode a;
      try (KitAnswer answer =
          http.send(
              KitRequest.get(path)
                  .query("sender", sender)
                  .query("after", Long.toString(after))
                  .query("limit", Integer.toString(READ_PAGE)))) {
        a = Integration.json(answer);
      }
      long last = after;
      for (JsonNode m : a.path("messages")) {
        last = Math.max(last, m.path("seq").asLong());
      }
      take(a.path("messages"), seq, replies);
      if (a.path("messages").size() < READ_PAGE || last <= after) {
        return;
      }
      after = last;
    }
  }

  /** Keeps the bot's messages after our own. */
  private static void take(JsonNode messages, long seq, TreeMap<Long, JsonNode> replies) {
    for (JsonNode m : messages) {
      long at = m.path("seq").asLong();
      if (at > seq && "from-bot".equals(m.path("direction").asString(""))) {
        replies.putIfAbsent(at, m);
      }
    }
  }

  /** A bot SOAR does not wait for: stopped, crashed or on an offline host. */
  private static boolean stoppedBot(JsonNode a) {
    String state = a.path("botState").asString("");
    return state.equals("stopped") || state.equals("crashed") || state.equals("host_offline");
  }

  private static JsonNode bool(JsonNode n) {
    return n.isBoolean() ? n : Support.F.nullNode();
  }

  /** What a simulated node shows instead of sending: the request it would make. */
  private static ObjectNode preview(
      String path, Map<String, String> query, Integration.Body body, int wait) {
    ObjectNode p = Support.F.objectNode();
    p.put("simulated", true);
    p.put("note", "Simulated: nothing was sent to SOAR.");
    ObjectNode r = p.putObject("request");
    r.put("method", "POST");
    r.put("path", Integration.shown(path, query));
    r.set("body", body.preview());
    if (wait > SOAR_WAIT) {
      p.put(
          "then",
          "GET "
              + Integration.API
              + path
              + "?sender=…&after=<seq>&wait=… until the turn has ended or "
              + wait
              + " s have passed");
    }
    return p;
  }

  static int waitOf(Config c) {
    return c.waitSeconds() == null ? 0 : Math.max(0, Math.min(MAX_WAIT, c.waitSeconds()));
  }

  /** The same error with the key blanked, should it ever be in the words. */
  static NodeError scrub(NodeError e, String key) {
    return SoarBot.scrub(e, key == null ? "" : key.strip());
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (Support.blank(c.service())) {
      problems.add(Problem.error("service", "Choose a SOAR integration service."));
    }
    if (Support.blank(c.bot())) {
      problems.add(Problem.error("bot", "Name the bot."));
    }
    Support.checkTemplate("bot", c.bot(), problems);
    if (Support.blank(c.sender()) && Support.blank(c.answerAs())) {
      problems.add(Problem.error("sender", "Name the sender, or set Answer as."));
    }
    Support.checkTemplate("sender", c.sender(), problems);
    Support.checkTemplate("answerAs", c.answerAs(), problems);
    String a = c.answerAs() == null ? "" : c.answerAs().strip();
    if (!a.isEmpty() && !a.contains("{{") && !Addresses.valid(a)) {
      problems.add(
          Problem.error(
              "answerAs",
              "An address is lowercase words separated by hyphens, at most "
                  + Addresses.MAX_NAME
                  + " characters, such as ticket-intake."));
    }
    Support.checkTemplate("text", c.text(), problems);
    boolean noFiles = c.attachments() == null || c.attachments().stream().allMatch(Support::blank);
    if (Support.blank(c.text()) && noFiles) {
      problems.add(Problem.error("text", "There is no text and no attachment to send."));
    }
    if (c.waitSeconds() != null && (c.waitSeconds() < 0 || c.waitSeconds() > MAX_WAIT)) {
      problems.add(Problem.error("waitSeconds", "The wait is 0 to 600 seconds."));
    }
    if (!Support.blank(c.until()) && !TURN.equals(c.until()) && !FIRST.equals(c.until())) {
      problems.add(Problem.error("until", "Choose " + TURN + " or " + FIRST + "."));
    }
    if (!Support.blank(c.replyTextAt())) {
      if (!com.modcron.node.Path.isValid(c.replyTextAt())) {
        problems.add(Problem.error("replyTextAt", "Not a valid path."));
      } else if (!com.modcron.node.Path.parse(c.replyTextAt()).root().equals("payload")) {
        problems.add(Problem.error("replyTextAt", "The text can only be written under payload."));
      }
    }
    Support.checkResultPath(c.resultPath(), problems);
    return problems;
  }
}
