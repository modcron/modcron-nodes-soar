package com.modcron.nodes.soar;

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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "soar-integration-action",
    name = "SOAR Action",
    category = "soar",
    icon = "player-play",
    simulateSafe = false,
    description =
        "Runs an action in SOAR through SOAR's integration API (service type soar-integration)."
            + " These act on SOAR immediately. The actions SOAR 1.1.0 offers: on a bot, bot.start"
            + " (Start a bot: starts the bot's process on its host), bot.stop (Stop a bot: stops"
            + " the bot's process; it stays stopped until started), bot.restart (Restart a bot:"
            + " stops and starts the bot's process), bot.abort (Abort the current turn: interrupts"
            + " the turn the bot is working on; the work of that turn is lost), bot.compact"
            + " (Compact the context: summarises the bot's conversation to free context; the"
            + " detail is lost), bot.reset (Reset the context: starts a new session: the bot"
            + " forgets the conversation (its memories and files stay)), bot.clear-queue (Clear"
            + " the Pi queue: drops the steering and follow-up messages queued inside the bot's"
            + " Pi); on the whole SOAR, instance.pause-all (Pause all: stops all deliveries to bots"
            + " (messages are still accepted and queued): the big Pause button) and"
            + " instance.resume-all (Resume all: resumes deliveries to bots after Pause all). An"
            + " action a later SOAR adds can be typed in by its id. Writes SOAR's answer, such as"
            + " {ok, action, bot, state} or {ok, action, paused}, to the result path. An action is"
            + " never sent twice: once the call may have reached SOAR it is not repeated, and its"
            + " error says it may or may not have been carried out. Errors go to the error output"
            + " in words: a refused integration key (401), an action SOAR has switched off (403,"
            + " named), SOAR's own words for the rest (400, 404 no such bot, 409 the bot is not"
            + " online), and SOAR out of reach. The key never appears in a message, an error or the"
            + " log. When the node starts it reads SOAR's capabilities: the log names SOAR's"
            + " version and how many are enabled, and its alarm says if this action is switched"
            + " off or SOAR cannot be reached. Simulated, it sends nothing and shows what it would"
            + " call.")
public class SoarIntegrationAction implements ProcessNode<SoarIntegrationAction.Config> {

  /** The bot actions SOAR 1.1.0 offers (POST /bots/{bot}/actions/...). */
  static final String BOT_ACTIONS =
      "bot.start|bot.stop|bot.restart|bot.abort|bot.compact|bot.reset|bot.clear-queue";

  /** Legacy text parameters: a value params never has, so their field is never shown. */
  static final String LEGACY_HIDDEN = "(earlier text form)";

  /** An action id: a bot or instance action, such as bot.restart or instance.pause-all. */
  static final Pattern ID = Pattern.compile("(bot|instance)\\.([a-z0-9][a-z0-9-]*)");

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
                "instance.resume-all"
              },
              help =
                  "The action, by its id in SOAR; it acts on SOAR immediately. bot.start: Start a"
                      + " bot. bot.stop: Stop a bot. bot.restart: Restart a bot. bot.abort: Abort"
                      + " the current turn (its work is lost). bot.compact: Compact the context."
                      + " bot.reset: Reset the context (a new session). bot.clear-queue: Clear the"
                      + " Pi queue. instance.pause-all: Pause all deliveries to bots."
                      + " instance.resume-all: Resume all. The list comes from the SOAR the service"
                      + " names (only the actions switched on for this integration); an action a"
                      + " later SOAR adds can also be typed in by its id.")
          String action,
      @Field(
              label = "Bot",
              kind = FieldKind.SELECT,
              optionsFrom = LiveLists.BOTS,
              optionsDependOn = {"service"},
              showWhen = "action=" + BOT_ACTIONS,
              help =
                  "For a bot action: the bot, chosen from the SOAR the service names, or typed as"
                      + " SOAR shows it. May use {{path}}.",
              templates = true)
          String bot,
      @Field(
              label = "Parameters",
              kind = FieldKind.PARAMS,
              paramsFrom = LiveLists.ACTION,
              optionsDependOn = {"service", "action"},
              help =
                  "The action's parameters, as SOAR describes them for the chosen action: each"
                      + " goes in the address, the query or the body, as SOAR says. SOAR's actions"
                      + " take none today. Text values may use {{path}}.",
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

  /** The chosen action's capability as SOAR described it at start, or null. */
  private volatile JsonNode capability;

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
    String action = host.config().action();
    boolean known = action != null && ID.matcher(action.strip()).matches();
    Set<String> needs = known ? Set.of(action.strip()) : Set.of();
    JsonNode answer = Integration.check(host, host.config().service(), needs);
    JsonNode c = answer == null || !known ? null : LiveLists.capability(answer, action.strip());
    capability = c != null && LiveLists.isAction(c) ? c : null;
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String action = Support.blank(c.action()) ? "" : c.action().strip();
    var m = ID.matcher(action);
    if (!m.matches()) {
      throw new NodeError(
          "Unknown action '" + action + "': an action is bot.<name> or instance.<name>");
    }
    Request req = request(action, m, c, in, host);
    SoarIntegrationService s = Integration.service(host, c.service());
    if (host.simulating()) {
      ObjectNode p = Support.F.objectNode();
      p.put("simulated", true);
      p.put("note", "Simulated: nothing was sent to SOAR; a real run would " + what(action) + ".");
      ObjectNode r = p.putObject("request");
      r.put("method", "POST");
      r.put("path", Integration.shown(req.path(), req.query()));
      if (req.body() != null) {
        r.set("body", req.body());
      }
      return Outputs.to("out", Support.write(in, c.resultPath(), p));
    }
    try (Integration.Prepaid answer = Integration.prepay(host, Integration.SEND_ANSWER_CAP);
        KitHttp http = Integration.client(host, s, KitHttp.DEFAULT_TIMEOUT, 5, answer)) {
      KitRequest post = KitRequest.post(req.path());
      req.query().forEach(post::query);
      if (req.body() != null) {
        post.json(req.body());
      }
      JsonNode a = Integration.post(http, post);
      host.clearAlarm();
      return Outputs.to(
          "out",
          Support.write(in, c.resultPath(), a.isMissingNode() ? Support.ok() : a));
    } catch (NodeError e) {
      Integration.alarmFor(host, e);
      throw SoarIntegrationBot.scrub(e, s.key());
    }
  }

  /** What is sent: the path under the integration API, the query and the body (or null). */
  record Request(String path, Map<String, String> query, ObjectNode body) {}

  /**
   * The request for an action. With the capability SOAR described at start, its path, each
   * parameter where SOAR says ({@code in}: path, query or body), and a body only if a parameter goes
   * there; without one (SOAR could not be asked), the path by SOAR's rule for actions ({@code
   * bot.<name>}: {@code /bots/{bot}/actions/<name>}, {@code instance.<name>}: {@code
   * /instance/actions/<name>}) and every parameter in the body. Text values are rendered with
   * {{path}}; a value in the address is encoded as one piece.
   */
  Request request(
      String action, java.util.regex.Matcher m, Config c, Message in, NodeHost<?> host)
      throws NodeError {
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
    boolean botAction = m.group(1).equals("bot");
    String bot = botAction ? Support.required(c.bot(), in, "bot for the action " + action) : null;
    JsonNode cap = capability;
    if (cap == null || !action.equals(cap.path("id").asString(""))) {
      String path =
          botAction
              ? "/bots/" + Integration.segment(bot) + "/actions/" + m.group(2)
              : "/instance/actions/" + m.group(2);
      return new Request(path, Map.of(), given.isEmpty() ? null : given);
    }
    String path = cap.path("path").asString();
    if (bot != null) {
      path = path.replace("{bot}", Integration.segment(bot));
    }
    Map<String, String> query = new java.util.LinkedHashMap<>();
    ObjectNode body = null;
    java.util.Set<String> placed = new java.util.HashSet<>();
    for (JsonNode p : cap.path("params")) {
      String name = p.path("name").asString("");
      if (LiveLists.covered(p)) {
        continue;
      }
      JsonNode v = given.get(name);
      placed.add(name);
      if (v == null || v.isNull()) {
        if (p.path("required").asBoolean(false)) {
          throw new NodeError("The action " + action + " needs the parameter " + name);
        }
        continue;
      }
      switch (p.path("in").asString("body")) {
        case "path" -> path = path.replace("{" + name + "}", Integration.segment(text(v)));
        case "query" -> query.put(name, text(v));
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
            "The action " + action + " has no parameter " + e.getKey() + " (SOAR lists "
                + (placed.isEmpty() ? "none" : String.join(", ", placed)) + ")");
      }
    }
    if (path.contains("{")) {
      throw new NodeError("The action " + action + " is missing a value for its address: " + path);
    }
    if (!dropped.isEmpty() && droppedLogged.compareAndSet(false, true)) {
      host.log()
          .warn(
              "Left out of every call: "
                  + String.join(", ", dropped)
                  + " from the parameters saved as text before the parameter form, as SOAR lists"
                  + " no such parameter for "
                  + action
                  + ". Set the parameters in the form, and they replace the saved text.");
    }
    return new Request(path, query, body);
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

  /** The action in words, for a preview: its title as SOAR names it, else its id. */
  private static String what(String action) {
    Capabilities.Capability c = Capabilities.of(action);
    return c == null ? "run " + action : c.title().toLowerCase(java.util.Locale.ROOT);
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (Support.blank(c.service())) {
      problems.add(Problem.error("service", "Choose a SOAR integration service."));
    }
    String action = Support.blank(c.action()) ? "" : c.action().strip();
    var m = ID.matcher(action);
    if (action.isEmpty()) {
      problems.add(Problem.error("action", "Choose an action."));
    } else if (!m.matches()) {
      problems.add(
          Problem.error("action", "An action is bot.<name> or instance.<name>, such as bot.restart."));
    } else if (m.group(1).equals("bot") && Support.blank(c.bot())) {
      problems.add(Problem.error("bot", "Name the bot for this action."));
    }
    Support.checkTemplate("bot", c.bot(), problems);
    Support.checkTemplate("parameters", c.parameters(), problems);
    Support.checkResultPath(c.resultPath(), problems);
    return problems;
  }
}
