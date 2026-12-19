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
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "soar-integration-group",
    name = "SOAR Group",
    category = "soar",
    icon = "messages",
    simulateSafe = false,
    description =
        "Posts a message to a SOAR group (chat, announce or log group) through SOAR's"
            + " integration API (service type soar-integration) as the sender you name: a human or"
            + " bot name posts as them (a bot must be allowed to post there), any other name is an"
            + " outside sender. Writes {messageId, seq} to the result path; when SOAR holds a bot's"
            + " post back for the group's rate limit, queued true, delaySeconds and a note saying"
            + " about when it goes out, with no messageId or seq yet. The files sent are listed in"
            + " sentAttachments and, unless Keep sent files on the result is on, no longer carried"
            + " by the Modcron message. A"
            + " message is never sent twice: once the call may have reached SOAR it is not"
            + " repeated, and its error says it may or may not have been sent. Errors go to the"
            + " error output in words: a refused integration key (401), a capability SOAR has"
            + " switched off (403, named), a sender SOAR will not let post there (403: not a member, or"
            + " a bot in an announce group, with SOAR's words), SOAR's own words for the rest"
            + " (400, 404, 429 after its waits), and SOAR out of reach. The key never appears in a"
            + " message, an error or the log. When the node starts it reads SOAR's capabilities: the log names SOAR's"
            + " version and how many are enabled, and its alarm says if sending to groups is"
            + " switched off or SOAR cannot be reached. Simulated, it sends nothing and shows the"
            + " request it would make.")
public class SoarIntegrationGroup implements ProcessNode<SoarIntegrationGroup.Config> {

  public record Config(
      @Field(
              label = "Service",
              kind = FieldKind.SERVICE,
              serviceType = "soar-integration",
              required = true,
              help = Integration.SERVICE_HELP)
          String service,
      @Field(
              label = "Group",
              kind = FieldKind.SELECT,
              required = true,
              optionsFrom = LiveLists.GROUPS,
              optionsDependOn = {"service"},
              help =
                  "The group (chat, announce or log), chosen from the SOAR the service names, or"
                      + " typed as SOAR shows it (a leading # is allowed). May use {{path}}.",
              templates = true)
          String group,
      @Field(label = "Sender", required = true, help = Integration.SENDER_HELP, templates = true)
          String sender,
      @Field(
              label = "Text",
              kind = FieldKind.MULTILINE,
              defaultValue = "\"{{payload}}\"",
              help =
                  "The message (Markdown, up to 65,536 characters). May be empty if attachments"
                      + " are sent. May use {{path}}.",
              templates = true)
          String text,
      @Field(
              label = "Attachments",
              kind = FieldKind.LIST,
              help = Integration.ATTACHMENTS_HELP,
              templates = true)
          List<String> attachments,
      @Field(
              label = "Keep sent files on the result",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help = Integration.KEEP_FILES_HELP)
          Boolean keepSentFiles,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = Help.RESULT_PATH)
          String resultPath) {}

  @Override
  public List<com.modcron.node.Choice> options(
      String source, Config c, com.modcron.node.FormView form) throws NodeError {
    return LiveLists.groups(form, c.service());
  }

  @Override
  public void start(NodeHost<Config> host) {
    Integration.check(host, host.config().service(), Set.of("group.message"));
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String group = Support.required(c.group(), in, "group");
    String sender = Support.text(c.sender(), in);
    String text = Support.render(c.text(), in);
    String path = "/groups/" + Integration.segment(group) + "/messages";
    SoarIntegrationService s = Integration.service(host, c.service());
    try {
      Integration.Body body =
          Integration.body(text, sender, Integration.attachments(c.attachments(), in));
      if (host.simulating()) {
        ObjectNode p = Support.F.objectNode();
        p.put("simulated", true);
        p.put("note", "Simulated: nothing was sent to SOAR.");
        ObjectNode r = p.putObject("request");
        r.put("method", "POST");
        r.put("path", Integration.shown(path, Map.of()));
        r.set("body", body.preview());
        return Outputs.to("out", Support.write(in, c.resultPath(), p));
      }
      JsonNode a;
      try (Integration.Prepaid answer = Integration.prepay(host, Integration.SEND_ANSWER_CAP);
          KitHttp http = Integration.client(host, s, KitHttp.DEFAULT_TIMEOUT, 5, answer)) {
        a =
            Integration.post(
                http, KitRequest.post(path).body(body::open, body.length(), "application/json"));
      }
      ObjectNode result = Support.F.objectNode();
      result.set("messageId", a.path("messageId").isString() ? a.get("messageId") : Support.F.nullNode());
      result.set("seq", a.path("seq").isNumber() ? a.get("seq") : Support.F.nullNode());
      if (a.path("queued").asBoolean(false)) {
        // A bot's post held back for the group's rate limit: no id yet.
        result.put("queued", true);
        result.set(
            "delaySeconds",
            a.path("delaySeconds").isNumber() ? a.get("delaySeconds") : Support.F.nullNode());
        result.put(
            "note",
            "SOAR queued the post for the group's rate limit"
                + (a.path("delaySeconds").isNumber()
                    ? "; it goes out in about " + a.path("delaySeconds").asLong() + " s"
                    : ""));
      }
      host.clearAlarm();
      return Outputs.to(
          "out",
          Integration.afterSend(
              in, c.resultPath(), result, body, Boolean.TRUE.equals(c.keepSentFiles())));
    } catch (NodeError e) {
      Integration.alarmFor(host, e);
      throw SoarIntegrationBot.scrub(
          Integration.notAllowed(e, "'" + sender + "' post in '" + group + "'"), s.key());
    }
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (Support.blank(c.service())) {
      problems.add(Problem.error("service", "Choose a SOAR integration service."));
    }
    if (Support.blank(c.group())) {
      problems.add(Problem.error("group", "Name the group."));
    }
    Support.checkTemplate("group", c.group(), problems);
    if (Support.blank(c.sender())) {
      problems.add(Problem.error("sender", "Name the sender."));
    }
    Support.checkTemplate("sender", c.sender(), problems);
    Support.checkTemplate("text", c.text(), problems);
    boolean noFiles = c.attachments() == null || c.attachments().stream().allMatch(Support::blank);
    if (Support.blank(c.text()) && noFiles) {
      problems.add(Problem.error("text", "There is no text and no attachment to send."));
    }
    Support.checkResultPath(c.resultPath(), problems);
    return problems;
  }
}
