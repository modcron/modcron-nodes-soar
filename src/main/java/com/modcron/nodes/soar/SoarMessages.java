package com.modcron.nodes.soar;

import com.modcron.node.Attachment;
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
import java.util.Base64;
import java.util.List;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "soar-messages",
    name = "SOAR Messages",
    category = "soar-earlier",
    icon = "message-circle",
    simulateSafe = false,
    description =
        "Sends messages into SOAR through its webhooks, one operation at a time: send-to-group"
            + " posts into a group that has a webhook, send-to-bot sends an event to one bot"
            + " through one of its bot webhooks (one-way: the bot cannot answer through it), and"
            + " download-file fetches a file that was posted in a group and adds it to the message"
            + " as an attachment. The webhook's secret is read from the secret you name. The"
            + " sender name is free text that SOAR shows as it is. Text fields may use {{path}};"
            + " the text is Markdown, up to 64 KB. Attachments of the message can be sent along"
            + " (base64 in the request). The result is written to the result path: SOAR's answer"
            + " {ok, messageId, seq} for a send, {ok, name, contentType, size} for a download."
            + " Anything SOAR rejects goes to the error output with the status and SOAR's message:"
            + " a wrong secret, an unknown group or bot or a disabled webhook (SOAR answers all of"
            + " these alike with 404, so it does not say which), a bot whose inbound list excludes"
            + " the hook (403), a message that is malformed or too long (400), the rate limit of a"
            + " bot webhook (429, repeated after the time SOAR asks for, then reported). So do an"
            + " empty text, a missing group, bot, hook or secret, and an attachment name the"
            + " message does not have. Throttled calls (429, 502, 503, 504) are repeated after the"
            + " time SOAR asks for. The message really is sent even in a preview, so this node is"
            + " not safe to simulate."
            + Help.OLDER_API)
public class SoarMessages implements ProcessNode<SoarMessages.Config> {

  static final List<String> OPERATIONS = List.of("send-to-group", "send-to-bot", "download-file");

  /** SOAR's limit for the text of a webhook message. */
  static final int MAX_TEXT = 64 * 1024;

  public record Config(
      @Field(
              label = "Service",
              kind = FieldKind.SERVICE,
              serviceType = "soar",
              required = true,
              help = Help.SERVICE)
          String service,
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              required = true,
              options = {"send-to-group", "send-to-bot", "download-file"},
              defaultValue = "\"send-to-group\"",
              help = "What to do. The fields below say which operations use them.")
          String operation,
      @Field(
              label = "Group",
              kind = FieldKind.TEXT,
              showWhen = "operation=send-to-group|download-file",
              help =
                  "The group's name (or id). The group must be a webhook group. May use {{path}}.",
              templates = true)
          String group,
      @Field(
              label = "Bot",
              kind = FieldKind.TEXT,
              showWhen = "operation=send-to-bot",
              help = "send-to-bot: the name of the bot that owns the webhook. May use {{path}}.",
              templates = true)
          String bot,
      @Field(
              label = "Bot webhook",
              kind = FieldKind.TEXT,
              showWhen = "operation=send-to-bot",
              help = "send-to-bot: the name of the bot webhook, such as github. May use {{path}}.",
              templates = true)
          String hook,
      @Field(
              label = "Webhook secret",
              kind = FieldKind.SECRET,
              required = true,
              help =
                  "The name of the secret that holds the webhook's secret: for a group, the last"
                      + " part of its webhook URL (after the group name); for a bot webhook, its"
                      + " bhk_ secret. A human creates both in SOAR and sees them there.")
          String secret,
      @Field(
              label = "Sender",
              kind = FieldKind.TEXT,
              defaultValue = "\"modcron\"",
              showWhen = "operation=send-to-group|send-to-bot",
              help =
                  "The sender name SOAR shows. SOAR trusts it as it is, and it is never a SOAR"
                      + " principal, even if it equals a bot's or human's name. May use {{path}}.",
              templates = true)
          String sender,
      @Field(
              label = "Text",
              kind = FieldKind.MULTILINE,
              defaultValue = "\"{{payload.text}}\"",
              showWhen = "operation=send-to-group|send-to-bot",
              help = "The message text (Markdown, up to 64 KB). May use {{path}}.",
              templates = true)
          String text,
      @Field(
              label = "Attachments",
              kind = FieldKind.LIST,
              showWhen = "operation=send-to-group|send-to-bot",
              help =
                  "Names of the message's attachments to send along; * sends all of them. Empty"
                      + " sends none.")
          List<String> attachments,
      @Field(
              label = "File id",
              kind = FieldKind.TEXT,
              defaultValue = "\"{{payload.attachments[0].id}}\"",
              showWhen = "operation=download-file",
              help =
                  "download-file: the id of the file in the group (Message In gives each"
                      + " attachment an id). May use {{path}}.",
              templates = true)
          String fileId,
      @Field(
              label = "Attachment name",
              kind = FieldKind.TEXT,
              defaultValue = "\"{{payload.attachments[0].name}}\"",
              showWhen = "operation=download-file",
              help =
                  "download-file: the name the attachment gets on the message. Empty uses the file"
                      + " id. May use {{path}}.",
              templates = true)
          String name,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = Help.RESULT_PATH)
          String resultPath) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String op = c.operation() == null ? "send-to-group" : c.operation();
    if (!OPERATIONS.contains(op)) {
      throw new NodeError("Unknown operation: " + op);
    }
    SoarClient s = SoarClients.of(host, c.service());
    try {
      switch (op) {
        case "download-file" -> {
          String group = Support.required(c.group(), in, "group");
          String id = Support.required(c.fileId(), in, "file id");
          String secret = SoarClients.secret(host, c.secret(), "webhook secret");
          String name = Support.text(c.name(), in);
          try (Downloads files =
              new Downloads(host.memory(), host.simulating())) {
            SoarClient.Raw raw =
                s.download(
                    "/api/hooks/"
                        + Support.enc(group)
                        + "/"
                        + Support.enc(secret)
                        + "/files/"
                        + Support.enc(id),
                    null,
                    files);
            String type = raw.headers().getOrDefault("content-type", "application/octet-stream");
            String attachment = name.isEmpty() ? id : name;
            ObjectNode result = Support.F.objectNode();
            result.put("ok", true);
            result.put("name", attachment);
            result.put("contentType", type);
            result.put("size", raw.body().length);
            return Outputs.to(
                "out",
                Support.write(
                    files.attach(in, attachment, type, raw.body()), c.resultPath(), result));
          }
        }
        default -> {
          boolean toBot = op.equals("send-to-bot");
          String target = toBot ? null : Support.required(c.group(), in, "group");
          String bot = toBot ? Support.required(c.bot(), in, "bot") : null;
          String hook = toBot ? Support.required(c.hook(), in, "bot webhook") : null;
          String secret = SoarClients.secret(host, c.secret(), "webhook secret");
          String text = Support.render(c.text(), in);
          if (text.isBlank()) {
            throw new NodeError("There is no text");
          }
          if (text.length() > MAX_TEXT) {
            throw new NodeError("The text is longer than SOAR's limit of 64 KB");
          }
          ObjectNode body = SoarClient.object();
          String sender = Support.text(c.sender(), in);
          body.put("sender", sender.isEmpty() ? "modcron" : sender);
          body.put("text", text);
          ArrayNode files = attachments(c.attachments(), in);
          if (!files.isEmpty()) {
            body.set("attachments", files);
          }
          JsonNode answer =
              toBot
                  ? s.call(
                      "POST",
                      "/api/hooks/bot/" + Support.enc(bot) + "/" + Support.enc(hook),
                      null,
                      body,
                      secret)
                  : s.call(
                      "POST",
                      "/api/hooks/" + Support.enc(target) + "/" + Support.enc(secret),
                      null,
                      body,
                      null);
          return Outputs.to("out", Support.write(in, c.resultPath(), answer));
        }
      }
    } catch (SoarException e) {
      throw Support.fail(e);
    }
  }

  /** The attachments of the message named by the field ({@code *} = all), as SOAR takes them. */
  static ArrayNode attachments(List<String> names, Message in) throws NodeError {
    List<Attachment> chosen = new ArrayList<>();
    for (String name : Support.texts(names, in)) {
      if (name.equals("*")) {
        in.attachments().values().stream().filter(a -> !chosen.contains(a)).forEach(chosen::add);
        continue;
      }
      Attachment a = in.attachments().get(name);
      if (a == null) {
        throw new NodeError("The message has no attachment named " + name);
      }
      if (!chosen.contains(a)) {
        chosen.add(a);
      }
    }
    ArrayNode out = Support.F.arrayNode();
    for (Attachment a : chosen) {
      ObjectNode o = out.addObject();
      o.put("name", a.name());
      o.put("mimeType", a.contentType());
      o.put("data", Base64.getEncoder().encodeToString(a.copyBytes()));
    }
    return out;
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
    for (String t :
        new String[] {c.group(), c.bot(), c.hook(), c.sender(), c.text(), c.fileId(), c.name()}) {
      Support.checkTemplate("fields", t, problems);
    }
    if (Support.blank(c.secret())) {
      problems.add(Problem.error("secret", "Name the secret that holds the webhook's secret."));
    } else if (!draft.secretExists(c.secret().strip())) {
      problems.add(Problem.warning("secret", "There is no secret with this name yet."));
    }
    if (!op.equals("send-to-bot") && Support.blank(c.group())) {
      problems.add(Problem.error("group", "This operation needs a group."));
    }
    if (op.equals("send-to-bot")) {
      if (Support.blank(c.bot())) {
        problems.add(Problem.error("bot", "Send-to-bot needs a bot."));
      }
      if (Support.blank(c.hook())) {
        problems.add(Problem.error("hook", "Send-to-bot needs the bot webhook's name."));
      }
    }
    if (!op.equals("download-file") && Support.blank(c.text())) {
      problems.add(Problem.error("text", "There is no text to send."));
    }
    if (op.equals("download-file") && Support.blank(c.fileId())) {
      problems.add(Problem.error("fileId", "Download-file needs a file id."));
    }
    Support.checkResultPath(c.resultPath(), problems);
    return problems;
  }
}
