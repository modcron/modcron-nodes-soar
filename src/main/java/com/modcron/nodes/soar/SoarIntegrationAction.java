package com.modcron.nodes.soar;

import com.modcron.kit.KitAnswer;
import com.modcron.kit.KitHttp;
import com.modcron.kit.KitRequest;
import com.modcron.kit.Why;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "soar-integration-action",
    name = "SOAR Action",
    category = "soar",
    icon = "player-play",
    simulateSafe = false,
    description =
        "Calls one of the capabilities SOAR offers this integration, through SOAR's integration"
            + " API (service type soar-integration): an action, which acts on SOAR immediately, or"
            + " a read, which only reads from it. It always calls a capability with the method and"
            + " address SOAR's own list of capabilities gives for it, read when the node starts;"
            + " never an address of its own making. The actions SOAR 1.1.0 offers: on a bot,"
            + " bot.start (Start a bot: starts the bot's process on its host), bot.stop (Stop a"
            + " bot: stops the bot's process; it stays stopped until started), bot.restart"
            + " (Restart a bot: stops and starts the bot's process), bot.abort (Abort the current"
            + " turn: interrupts the turn the bot is working on; the work of that turn is lost),"
            + " bot.compact (Compact the context: summarises the bot's conversation to free"
            + " context; the detail is lost), bot.reset (Reset the context: starts a new session:"
            + " the bot forgets the conversation (its memories and files stay)), bot.clear-queue"
            + " (Clear the Pi queue: drops the steering and follow-up messages queued inside the"
            + " bot's Pi); on the whole SOAR, instance.pause-all (Pause all: stops all deliveries"
            + " to bots (messages are still accepted and queued): the big Pause button) and"
            + " instance.resume-all (Resume all: resumes deliveries to bots after Pause all); and"
            + " the sends bot.message and group.message (SOAR Bot (integration) and SOAR Group do"
            + " these with more help). The reads: instance.list-bots (List bots: every bot with"
            + " its team, host, state and whether it is busy), instance.list-groups (List groups:"
            + " every group with its mode and members), bot.messages (Read a bot conversation:"
            + " the messages of a sender's conversation with a bot; with a wait SOAR holds it up to"
            + " 120 s, and the node waits 30 s longer) and instance.file (Download a"
            + " file: the file comes as an attachment of the message, up to SOAR's 20 MB; a larger"
            + " one is refused in words). A capability a later SOAR"
            + " adds can be typed in by its id; one that SOAR does not list for this integration"
            + " is refused, by name. Writes SOAR's answer, such as {ok, action, bot, state},"
            + " {ok, action, paused} or {ok, bots}, to the result path. A read may be asked again"
            + " after SOAR's answer was lost; an action is never sent twice: once it may have"
            + " reached SOAR it is not repeated, and its error says it may or may not have been"
            + " carried out. Errors go to the error output in words: a refused integration key"
            + " (401), a capability SOAR has switched off (403, named), SOAR's own words for the"
            + " rest (400, 404 no such bot, 409 the bot is not online), and SOAR out of reach. The"
            + " key never appears in a message, an error or the log. When the node starts it reads"
            + " SOAR's capabilities: the log names SOAR's version and how many are enabled, and its"
            + " alarm says if the chosen one is not offered or SOAR cannot be reached. Simulated,"
            + " it sends nothing and shows what it would call.")
public class SoarIntegrationAction implements ProcessNode<SoarIntegrationAction.Config> {

  /**
   * The capabilities SOAR 1.1.0 offers whose address names a bot ({bot}): the Bot field is shown
   * for them. Only for the form: which call needs a bot is read from SOAR's path at run time.
   */
  static final String BOT_ACTIONS =
      "bot.message|bot.messages|bot.start|bot.stop|bot.restart|bot.abort|bot.compact|bot.reset"
          + "|bot.clear-queue";

  /** Legacy text parameters: a value params never has, so their field is never shown. */
  static final String LEGACY_HIDDEN = "(earlier text form)";

  /**
   * The most bytes of SOAR's JSON answer to a read: 2 MB, so that the smallest server (a 128 MB
   * heap) can read and parse an answer at the cap; it is charged 13 times its length, and a 4 MB
   * answer was more than such a server gives one node.
   */
  static final long READ_ANSWER_CAP = 2L * 1024 * 1024;

  /** The methods a capability may have; any other is refused in words. */
  static final Set<String> METHODS = Set.of("GET", "POST", "PUT", "PATCH", "DELETE");

  /** How long SOAR may hold a call that waits (its {@code wait} parameter): at most 120 s. */
  static final int SOAR_WAIT = 120;

  public record Config(
      @Field(
              label = "Service",
              kind = FieldKind.SERVICE,
              serviceType = "soar-integration",
              required = true,
              help = Integration.SERVICE_HELP)
          String service,
      @Field(
              label = "Action",
              kind = FieldKind.SELECT,
              required = true,
              optionsFrom = LiveLists.ACTIONS,
              optionsDependOn = {"service"},
              options = {
                "bot.start",
                "bot.stop",
                "bot.restart",
                "bot.abort",
                "bot.compact",
                "bot.reset",
                "bot.clear-queue",
                "instance.pause-all",
                "instance.resume-all",
                "bot.message",
                "group.message",
                "instance.list-bots",
                "instance.list-groups",
                "bot.messages",
                "instance.file"
              },
              help =
                  "What to call in SOAR, by its id: the list comes from the SOAR the service names"
                      + " (only what is switched on for this integration), Actions first, then"
                      + " Reads. Actions act on SOAR immediately: bot.start, bot.stop,"
                      + " bot.restart, bot.abort (its work is lost), bot.compact, bot.reset (a new"
                      + " session), bot.clear-queue, instance.pause-all, instance.resume-all, and"
                      + " the sends bot.message and group.message. Reads only read:"
                      + " instance.list-bots, instance.list-groups, bot.messages, instance.file."
                      + " One a later SOAR adds can also be typed in by its id; if SOAR does not"
                      + " list it, it is refused by name.")
          String action,
      @Field(
              label = "Bot",
              kind = FieldKind.SELECT,
              optionsFrom = LiveLists.BOTS,
              optionsDependOn = {"service"},
              showWhen = "action=" + BOT_ACTIONS,
              help =
                  "For a bot's action or read: the bot, chosen from the SOAR the service names, or"
                      + " typed as SOAR shows it. May use {{path}}.",
              templates = true)
          String bot,
      @Field(
              label = "Parameters",
              kind = FieldKind.PARAMS,
              paramsFrom = LiveLists.ACTION,
              optionsDependOn = {"service", "action"},
              help =
                  "Its parameters, as SOAR describes them for the chosen action or read: each goes"
                      + " in the address, the query or the body, as SOAR says (a read has no body:"
                      + " in the query). Text values may use {{path}}. A wait (as in bot.messages"
                      + " and bot.message) lets SOAR hold the call up to 120 s for the bot: the"
                      + " node then waits SOAR's hold plus 30 s for the answer (else 30 s).",
              templates = true)
          JsonNode params,
      // Legacy text parameters, read beneath the form: the text field of the first integration
      // release, kept under its saved name so its flows still load and work (a PARAMS field
      // refuses text). Never shown (params is never LEGACY_HIDDEN). Remove it, with
      // LEGACY_HIDDEN and the earlier-text part of parameters(...), once such flows are gone.
      @Field(
              label = "Parameters (earlier text form)",
              kind = FieldKind.MULTILINE,
              showWhen = "params=" + LEGACY_HIDDEN,
              help =
                  "Only in flows saved before the parameter form: a JSON object as text. The"
                      + " Parameters form above takes its place; a value given there wins.",
              templates = true)
          String parameters,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = Help.RESULT_PATH)
          String resultPath) {}

  /** Whether the node has said that it leaves out legacy text parameters SOAR does not list. */
  private final java.util.concurrent.atomic.AtomicBoolean droppedLogged =
      new java.util.concurrent.atomic.AtomicBoolean();

  /** The chosen capability as SOAR described it (at start, or later once SOAR could be asked). */
  private volatile JsonNode capability;

  /** Whether SOAR's list of capabilities has been read: an id not in it is then not offered. */
  private volatile boolean listRead;

  @Override
  public List<com.modcron.node.Choice> options(
      String source, Config c, com.modcron.node.FormView form) throws NodeError {
    return source.equals(LiveLists.BOTS)
        ? LiveLists.bots(form, c.service())
        : LiveLists.actions(form, c.service());
  }

  @Override
  public List<com.modcron.node.Param> params(
      String source, Config c, com.modcron.node.FormView form) throws NodeError {
    return LiveLists.params(form, c.service(), c.action());
  }

  @Override
  public void start(NodeHost<Config> host) {
    String id = idOf(host.config());
    JsonNode answer = Integration.check(host, host.config().service(), Set.of());
    if (answer == null) {
      return; // the check's alarm says why; each message asks SOAR again, never guesses
    }
    listRead = true;
    capability = id.isEmpty() ? null : LiveLists.capability(answer, id);
    if (!id.isEmpty() && capability == null) {
      host.log().warn(notOffered(id));
      host.alarm(notOffered(id));
    }
  }

  private static String idOf(Config c) {
    return Support.blank(c.action()) ? "" : c.action().strip();
  }

  /** A capability by its title and id, as SOAR 1.1.0 names it, else by its id: 'List bots' (…). */
  static String named(String id) {
    String title = Capabilities.title(id);
    return title.equals(id) ? "'" + id + "'" : "'" + title + "' (" + id + ")";
  }

  /** What an id SOAR does not list for this integration says. */
  static String notOffered(String id) {
    return "SOAR does not offer "
        + named(id)
        + " to this integration: it is not in SOAR's list of capabilities (switched off in SOAR →"
        + " Settings → Modcron, or this SOAR has no such capability)";
  }

  /** What a message says when SOAR's list of capabilities could not be had. */
  static String notKnownYet(String id, String why) {
    return "Not sent: SOAR's list of capabilities is not known yet, so the method and address of "
        + named(id)
        + " are not known (they are never guessed); asking SOAR for the list failed: "
        + why;
  }

  /**
   * The chosen capability as SOAR lists it. When SOAR could not be asked at start, it is asked now
   * (the answer shared by every node of the service, as at start); an id not in SOAR's list, or a
   * list that still cannot be had, is refused in words and nothing is sent.
   */
  private JsonNode capabilityFor(String id, NodeHost<Config> host, SoarIntegrationService s)
      throws NodeError {
    JsonNode cap = capability;
    if (cap != null) {
      return cap;
    }
    if (!listRead) {
      JsonNode answer;
      try {
        answer = Integration.Shared.capabilities(host, s);
      } catch (NodeError e) {
        throw new NodeError(notKnownYet(id, SoarIntegrationBot.scrub(e, s.key()).getMessage()));
      } catch (com.modcron.node.Overloaded e) {
        throw new NodeError(
            notKnownYet(id, "the server is short of working memory now: " + Why.of(e)));
      }
      listRead = true;
      cap = LiveLists.capability(answer, id);
      capability = cap;
      if (cap != null) {
        host.clearAlarm();
        return cap;
      }
      host.alarm(notOffered(id));
    }
    throw new NodeError(notOffered(id) + ". Nothing was sent.");
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String id = idOf(c);
    if (id.isEmpty()) {
      throw new NodeError("No action or read is chosen");
    }
    SoarIntegrationService s = Integration.service(host, c.service());
    JsonNode cap = capabilityFor(id, host, s);
    Request req = request(id, cap, c, in, host);
    if (host.simulating()) {
      ObjectNode p = Support.F.objectNode();
      p.put("simulated", true);
      p.put(
          "note",
          "Simulated: nothing was sent to SOAR; a real run would "
              + cap.path("title").asString(id).toLowerCase(java.util.Locale.ROOT)
              + ".");
      ObjectNode r = p.putObject("request");
      r.put("method", req.method());
      r.put("path", Integration.shown(req.path(), req.query()));
      r.put("timeoutSeconds", req.timeout().toSeconds());
      if (req.body() != null) {
        r.set("body", req.body());
      }
      return Outputs.to("out", Support.write(in, c.resultPath(), p));
    }
    try {
      Outputs out =
          req.read() ? read(req, isFile(cap), cap, c, in, host, s) : act(req, c, in, host, s);
      host.clearAlarm();
      return out;
    } catch (NodeError e) {
      Integration.alarmFor(host, e);
      throw SoarIntegrationBot.scrub(e, s.key());
    }
  }

  /**
   * An action (POST, PUT, PATCH or DELETE): its answer's working memory reserved before it is
   * sent, never sent again once it may have reached SOAR.
   */
  private static Outputs act(
      Request req, Config c, Message in, NodeHost<Config> host, SoarIntegrationService s)
      throws NodeError {
    long cap = req.hold() > 0 ? Integration.WAIT_ANSWER_CAP : Integration.SEND_ANSWER_CAP;
    try (Integration.Prepaid answer = Integration.prepay(host, cap);
        KitHttp http = Integration.client(host, s, req.timeout(), 5, answer)) {
      KitRequest call = KitRequest.method(req.method(), req.path());
      req.query().forEach(call::query);
      if (req.body() != null) {
        call.json(req.body());
      }
      JsonNode a = Integration.post(http, call);
      return Outputs.to("out", Support.write(in, c.resultPath(), a));
    }
  }

  /**
   * A read (GET): asked again after an outage, as reading twice changes nothing. SOAR's JSON
   * answer is the result; a file (a capability whose answer SOAR describes as the body itself)
   * comes as an attachment of the message, and the result names it.
   */
  private static Outputs read(
      Request req,
      boolean file,
      JsonNode cap,
      Config c,
      Message in,
      NodeHost<Config> host,
      SoarIntegrationService s)
      throws NodeError {
    try (KitHttp http = Integration.reader(host, s, req.timeout(), READ_ANSWER_CAP)) {
      KitRequest get = KitRequest.get(req.path());
      req.query().forEach(get::query);
      if (file) {
        get.asAttachment();
      }
      try (KitAnswer a = send(http, get, file, cap)) {
        String type = a.contentType() == null ? "" : a.contentType();
        if (file && !type.toLowerCase(java.util.Locale.ROOT).contains("json")) {
          String name = fileName(a.header("Content-Disposition"), req.path());
          ObjectNode p = Support.F.objectNode();
          p.put("file", name);
          p.put("mimeType", type.isEmpty() ? null : type);
          p.put("size", a.size());
          // Over SOAR's 20 MB file limit the kit refuses it in words before keeping it.
          return Outputs.to("out", Support.write(a.attachTo(in, name), c.resultPath(), p));
        }
        JsonNode j = Integration.json(a);
        return Outputs.to(
            "out",
            Support.write(in, c.resultPath(), j.isMissingNode() ? Support.F.objectNode() : j));
      }
    }
  }

  /**
   * Sends a read; a JSON answer over {@link #READ_ANSWER_CAP} is refused in the kit's words and the
   * way out: a smaller page where SOAR offers one ({@code limit}), else that it offers none.
   */
  private static KitAnswer send(KitHttp http, KitRequest get, boolean file, JsonNode cap)
      throws NodeError {
    try {
      return http.send(get);
    } catch (com.modcron.kit.CallFailed f) {
      if (file || f.kind() != com.modcron.kit.CallFailed.Kind.TOO_LARGE) {
        throw f;
      }
      throw new NodeError(f.getMessage() + ". " + smallerPage(cap));
    }
  }

  /** How to get a read's answer under the cap: a smaller page, if SOAR offers one. */
  static String smallerPage(JsonNode cap) {
    for (JsonNode p : cap.path("params")) {
      if (p.path("name").asString("").equals("limit")
          && LiveLists.where(p, true).equals("query")) {
        // the field's label in the Parameters form is SOAR's own name for it
        return "Ask for fewer: set a smaller limit in Parameters.";
      }
    }
    return "SOAR offers no smaller page for this read.";
  }

  /** Whether SOAR describes a capability's answer as the body itself (a file), not JSON. */
  static boolean isFile(JsonNode cap) {
    return cap.path("response").has("(body)");
  }

  /** A file's name: the one SOAR gives (Content-Disposition), else the address's last part. */
  static String fileName(String disposition, String path) {
    if (disposition != null) {
      var m =
          java.util.regex.Pattern.compile("filename=\"?([^\";]+)\"?").matcher(disposition);
      if (m.find() && !m.group(1).isBlank()) {
        return clean(m.group(1));
      }
    }
    String last = path.substring(path.lastIndexOf('/') + 1);
    return clean(java.net.URLDecoder.decode(last, java.nio.charset.StandardCharsets.UTF_8));
  }

  private static String clean(String name) {
    String n = name.replaceAll("[/\\\\\\p{Cntrl}]", "_").strip();
    return n.isEmpty() || n.equals(".") || n.equals("..") ? "file" : n;
  }

  /**
   * What is sent: the method SOAR gives, the path under the integration API, the query, the body
   * (or null), and the seconds SOAR is asked to hold the call (its {@code wait}; 0 for none).
   */
  record Request(
      String method, String path, Map<String, String> query, ObjectNode body, int hold) {
    boolean read() {
      return method.equals("GET");
    }

    /** The time limit of one try: SOAR's hold plus 30 s, else the kit's. */
    java.time.Duration timeout() {
      return hold > 0
          ? java.time.Duration.ofSeconds(Math.min(hold, SOAR_WAIT) + 30L)
          : KitHttp.DEFAULT_TIMEOUT;
    }
  }

  /**
   * The request for a capability, exactly as SOAR's list of capabilities describes it: its method,
   * its path with {bot} from the Bot field and each other placeholder from its parameter (encoded as
   * one piece), and each parameter where SOAR says ({@code in}: path, query or body; a read has no
   * body, so in the query). Text values are rendered with {{path}}. Nothing is ever guessed: a
   * capability without a usable method or path is refused in words.
   */
  Request request(String id, JsonNode cap, Config c, Message in, NodeHost<?> host)
      throws NodeError {
    String method = cap.path("method").asString("").strip().toUpperCase(java.util.Locale.ROOT);
    if (!METHODS.contains(method)) {
      throw new NodeError(
          "Not sent: SOAR gives "
              + named(id)
              + (method.isEmpty() ? " no method" : " the method " + method)
              + ", which this node cannot call");
    }
    String path = cap.path("path").asString("").strip();
    if (!path.startsWith("/")) {
      throw new NodeError("Not sent: SOAR gives no address (path) for " + named(id));
    }
    boolean read = method.equals("GET");
    String what = (read ? "The read " : "The action ") + id;
    ObjectNode given = parameters(c.parameters(), c.params(), in);
    ObjectNode legacy = Support.jsonObject(c.parameters(), in, "Parameters");
    java.util.Set<String> fromLegacy = new java.util.HashSet<>();
    if (legacy != null) {
      for (var e : legacy.properties()) {
        if (c.params() == null || !c.params().has(e.getKey())) {
          fromLegacy.add(e.getKey());
        }
      }
    }
    if (path.contains("{bot}")) {
      String bot = Support.required(c.bot(), in, "bot for " + id);
      path = path.replace("{bot}", Integration.segment(bot));
    }
    Map<String, String> query = new java.util.LinkedHashMap<>();
    ObjectNode body = null;
    int wait = 0;
    java.util.Set<String> placed = new java.util.LinkedHashSet<>();
    for (JsonNode p : cap.path("params")) {
      String name = p.path("name").asString("");
      if (LiveLists.covered(p)) {
        continue;
      }
      JsonNode v = given.get(name);
      placed.add(name);
      if (v == null || v.isNull()) {
        if (p.path("required").asBoolean(false)) {
          throw new NodeError(what + " needs the parameter " + name);
        }
        continue;
      }
      switch (LiveLists.where(p, read)) {
        case "path" -> path = path.replace("{" + name + "}", Integration.segment(text(v)));
        case "query" -> {
          query.put(name, text(v));
          if (name.equals("wait")) {
            wait = seconds(v);
          }
        }
        default -> {
          if (body == null) {
            body = Support.F.objectNode();
          }
          body.set(name, v);
        }
      }
    }
    List<String> dropped = new ArrayList<>();
    for (var e : given.properties()) {
      if (!placed.contains(e.getKey()) && fromLegacy.contains(e.getKey())) {
        // Legacy text parameters can no longer be seen or cleared in the form, and SOAR ignored
        // fields it did not know when they were saved: such a key is left out, not refused.
        dropped.add(e.getKey());
      } else if (!placed.contains(e.getKey())) {
        throw new NodeError(
            what + " has no parameter " + e.getKey() + " (SOAR lists "
                + (placed.isEmpty() ? "none" : String.join(", ", placed)) + ")");
      }
    }
    if (path.contains("{")) {
      throw new NodeError(what + " is missing a value for its address: " + path);
    }
    if (!dropped.isEmpty() && droppedLogged.compareAndSet(false, true)) {
      host.log()
          .warn(
              "Left out of every call: "
                  + String.join(", ", dropped)
                  + " from the parameters saved as text before the parameter form, as SOAR lists"
                  + " no such parameter for "
                  + id
                  + ". Set the parameters in the form, and they replace the saved text.");
    }
    return new Request(method, path, query, body, wait);
  }

  /** A {@code wait} value in seconds (0 when it is not a number). */
  private static int seconds(JsonNode v) {
    try {
      return Math.max(0, (int) Math.min(Integer.MAX_VALUE, Double.parseDouble(text(v).strip())));
    } catch (NumberFormatException notANumber) {
      return 0;
    }
  }

  /** A parameter's value as text, for the address or the query. */
  private static String text(JsonNode v) {
    return v.isString() ? v.asString() : v.toString();
  }

  /**
   * The parameters given: the legacy text parameters, read beneath the form (a JSON object as
   * text; empty is none), then the form's, which win; {{path}} rendered in text values.
   */
  static ObjectNode parameters(String earlier, JsonNode form, Message in) throws NodeError {
    ObjectNode out = Support.F.objectNode();
    ObjectNode old = Support.jsonObject(earlier, in, "Parameters");
    if (old != null) {
      out.setAll(old);
    }
    if (form != null && !form.isNull() && !form.isMissingNode()) {
      if (!form.isObject()) {
        throw new NodeError("Parameters must be a JSON object");
      }
      for (var e : form.properties()) {
        JsonNode x = e.getValue();
        out.set(
            e.getKey(), x.isString() ? Support.F.stringNode(Support.render(x.asString(), in)) : x);
      }
    }
    return out;
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (Support.blank(c.service())) {
      problems.add(Problem.error("service", "Choose a SOAR integration service."));
    }
    String id = idOf(c);
    Capabilities.Capability known = Capabilities.of(id);
    if (id.isEmpty()) {
      problems.add(Problem.error("action", "Choose an action or a read."));
    } else if (known != null && known.path().contains("{bot}") && Support.blank(c.bot())) {
      problems.add(Problem.error("bot", "Name the bot for this one."));
    }
    Support.checkTemplate("bot", c.bot(), problems);
    Support.checkTemplate("parameters", c.parameters(), problems);
    Support.checkResultPath(c.resultPath(), problems);
    return problems;
  }
}
