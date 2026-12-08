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
              kind = FieldKind.TEXT,
              required = true,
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
                      + " instance.resume-all: Resume all. These are suggestions: an action a"
                      + " later SOAR adds can be typed in by its id.")
          String action,
      @Field(
              label = "Bot",
              showWhen = "action=" + BOT_ACTIONS,
              help =
                  "For a bot action: type the bot's name as SOAR shows it. May use {{path}}. (A list of the"
                      + " server's bots to choose from comes in a later version.)",
              templates = true)
          String bot,
      @Field(
              label = "Parameters",
              kind = FieldKind.MULTILINE,
              help =
                  "A JSON object of the action's parameters, sent as its body; empty sends none."
                      + " SOAR's actions take none today. May use {{path}}.",
              templates = true)
          String parameters,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = Help.RESULT_PATH)
          String resultPath) {}

  @Override
  public void start(NodeHost<Config> host) {
    String action = host.config().action();
    Set<String> needs =
        action != null && ID.matcher(action.strip()).matches()
            ? Set.of(action.strip())
            : Set.of();
    Integration.check(host, host.config().service(), needs);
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
    String path;
    if (m.group(1).equals("bot")) {
      String bot = Support.required(c.bot(), in, "bot for the action " + action);
      path = "/bots/" + Integration.segment(bot) + "/actions/" + m.group(2);
    } else {
      path = "/instance/actions/" + m.group(2);
    }
    ObjectNode params = Support.jsonObject(c.parameters(), in, "Parameters");
    SoarIntegrationService s = Integration.service(host, c.service());
    if (host.simulating()) {
      ObjectNode p = Support.F.objectNode();
      p.put("simulated", true);
      p.put("note", "Simulated: nothing was sent to SOAR; a real run would " + what(action) + ".");
      ObjectNode r = p.putObject("request");
      r.put("method", "POST");
      r.put("path", Integration.shown(path, Map.of()));
      if (params != null) {
        r.set("body", params);
      }
      return Outputs.to("out", Support.write(in, c.resultPath(), p));
    }
    try (Integration.Prepaid answer = Integration.prepay(host, Integration.SEND_ANSWER_CAP);
        KitHttp http = Integration.client(host, s, KitHttp.DEFAULT_TIMEOUT, 5, answer)) {
      KitRequest post = KitRequest.post(path);
      if (params != null) {
        post.json(params);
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
