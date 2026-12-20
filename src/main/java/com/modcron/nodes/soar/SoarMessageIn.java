package com.modcron.nodes.soar;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.HttpReply;
import com.modcron.node.NodeType;
import com.modcron.node.Overloaded;
import com.modcron.node.Problem;
import com.modcron.node.Registration;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "soar-message-in",
    takesOutsideInput = true,
    name = "SOAR Message In",
    shortName = "SOAR In",
    category = "soar-earlier",
    icon = "message-circle-down",
    description =
        "Sends one message into the flow for each message that is posted in a SOAR group, by the"
            + " group's outbound webhook: SOAR posts every message of the group, from humans and"
            + " bots, to a path of this server (the URL to register is in the README:"
            + " <server>/hooks/<namespace id><path>). The payload is what SOAR posts ({group,"
            + " messageId, sender, senderKind, senderDisplayName, text, sentAt, attachments}) plus"
            + " from (the sender) and fromKind (the sender's kind), and each attachment gets an id"
            + " for the SOAR Messages download-file operation; the tag is group. SOAR sends no"
            + " secret with the webhook, so make the path hard to guess. The node answers SOAR at"
            + " once with 200 {ok: true} so that SOAR does not try again; a body that is not a JSON"
            + " object is answered 400 and sends nothing, and a disabled trigger answers 503 (also"
            + " while it is reset, restarted after a crash or redeployed, and while it is hard"
            + " failed until a reset: its path is held with Retry-After, never 404); while the flow"
            + " is backed up the answer is 503 with Retry-After and the code 'flow-busy' (the node"
            + " log says which node). Messages from the names in Ignore senders are answered but"
            + " not sent on: put the name your own SOAR Messages node sends as there, or its posts"
            + " come back. SOAR has no way for an outside caller to poll a group, so this is the"
            + " only source. A trigger has no error output."
            + Help.OLDER_API)
public class SoarMessageIn implements TriggerNode<SoarMessageIn.Config> {

  public record Config(
      @Field(
              label = "Listener",
              kind = FieldKind.LISTENER,
              pathField = "path",
              help =
                  "The HTTP listener for flows that SOAR posts to. Empty or default is the standard"
                      + " listener: the node is then reached at /hooks/<namespace id><path> (the"
                      + " ID, not the name: a rename changes nothing). Any other name is an extra"
                      + " listener of the server (a server setting), where the node is reached at"
                      + " the whole path on that listener's own port.")
          String listener,
      @Field(
              label = "Path",
              kind = FieldKind.TEXT,
              required = true,
              defaultValue = "\"/soar/my-group-change-this-secret\"",
              help =
                  "The path SOAR posts to, relative to the namespace, for example"
                      + " /soar/demo-ops-alerts-7f3a9c2e. Register <server>/hooks/<namespace id><path>"
                      + " as the group's outbound URL in SOAR. Give it a random part.")
          String path,
      @Field(
              label = "Ignore senders",
              kind = FieldKind.LIST,
              help =
                  "Names whose messages are not sent into the flow. Put the sender name your SOAR"
                      + " Messages nodes use here, or their posts come back as new messages.")
          List<String> ignoreSenders) {}

  private Registration hook;
  private final FlowBusy busy = new FlowBusy();

  @Override
  public void start(TriggerHost<Config> host) {
    Config c = host.config();
    Set<String> ignored = new HashSet<>(c.ignoreSenders() == null ? List.of() : c.ignoreSenders());
    hook =
        listener(host, c)
            .listen(
                "POST",
                c.path().strip(),
                (request, reply) -> {
                  JsonNode body;
                  try {
                    body = SoarClient.JSON.readTree(request.body());
                  } catch (RuntimeException e) {
                    reply.send(
                        HttpReply.text(400, Json.isTooDeep(e) ? Json.TOO_DEEP_BODY : "not JSON"));
                    return;
                  }
                  if (!body.isObject()) {
                    reply.send(HttpReply.text(400, "not a JSON object"));
                    return;
                  }
                  ObjectNode payload = ((ObjectNode) body).deepCopy();
                  String sender = payload.path("sender").asString("");
                  if (ignored.contains(sender)) {
                    reply.send(HttpReply.json(200, Support.ok()));
                    return;
                  }
                  payload.put("from", sender);
                  payload.put("fromKind", payload.path("senderKind").asString(""));
                  for (JsonNode a : payload.path("attachments")) {
                    if (a instanceof ObjectNode o && !o.has("id")) {
                      String url = o.path("url").asString("");
                      int at = url.lastIndexOf("/files/");
                      if (at >= 0) {
                        o.put("id", url.substring(at + 7).replaceAll("[?#].*$", ""));
                      }
                    }
                    // The address holds the group's webhook secret: it must not travel on.
                    if (a instanceof ObjectNode o && o.has("url")) {
                      o.remove("url");
                    }
                  }
                  try {
                    host.emit("out", host.newMessage(payload).withTags(Set.of("group")));
                    reply.send(HttpReply.json(200, Support.ok()));
                  } catch (Overloaded e) {
                    reply.send(busy.answer(host.log(), e));
                  } catch (TriggerDisabled e) {
                    reply.send(HttpReply.text(503, "this trigger is disabled"));
                  }
                });
  }

  private static com.modcron.node.HttpSource listener(TriggerHost<Config> host, Config c) {
    String name = c.listener() == null ? "" : c.listener().strip();
    return name.isEmpty() || name.equals("default") ? host.http() : host.http(name);
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    if (hook != null) {
      hook.close();
      hook = null;
    }
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (Support.blank(c.path()) || !c.path().strip().startsWith("/")) {
      problems.add(Problem.error("path", "A path starting with / is required."));
    } else if (c.path().contains("change-this-secret")) {
      problems.add(Problem.warning("path", "Replace the example's random part with your own."));
    }
    return problems;
  }
}
