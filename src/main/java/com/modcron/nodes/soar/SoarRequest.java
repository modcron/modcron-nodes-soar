package com.modcron.nodes.soar;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "soar-request",
    name = "SOAR Request",
    category = "soar-earlier",
    icon = "api",
    simulateSafe = false,
    description =
        "Any call to the SOAR HTTP API, for what the other SOAR nodes do not cover: a method, a"
            + " path on the SOAR server such as /api/changelog, a query and a JSON body. If you"
            + " name a secret it is sent as a bearer token (a bot webhook secret or a table key);"
            + " a secret that belongs in the path, as in a group webhook, you write into the path"
            + " with {{path}} or by hand. Text fields may use {{path}}; in the path, values are"
            + " encoded (write {{{path}}} for a value that is itself a path). The result is"
            + " written to the result path: {status, body}, where body is SOAR's JSON answer (an"
            + " empty object when there is none). Anything SOAR answers with an error status goes to the error"
            + " output with the status and SOAR's message, and so do a path that is not on the SOAR"
            + " server (it must start with a single / and may not hold a scheme), a body that is"
            + " not valid JSON, an unknown secret and an answer that is not JSON. A throttled call"
            + " (429) is repeated after the time SOAR asks for; so is a GET that fails in transit or"
            + " gets 502, 503 or 504. A POST, PUT, PATCH or DELETE that may have been carried out is"
            + " never repeated: the error says so. The call really"
            + " happens even in a preview, so this node is not safe to simulate."
            + Help.OLDER_API)
public class SoarRequest implements ProcessNode<SoarRequest.Config> {

  static final List<String> METHODS = List.of("GET", "POST", "PUT", "PATCH", "DELETE");

  public record Config(
      @Field(
              label = "Service",
              kind = FieldKind.SERVICE,
              serviceType = "soar",
              required = true,
              help = Help.SERVICE)
          String service,
      @Field(
              label = "Method",
              kind = FieldKind.SELECT,
              required = true,
              options = {"GET", "POST", "PUT", "PATCH", "DELETE"},
              defaultValue = "\"GET\"",
              help = "The HTTP method.")
          String method,
      @Field(
              label = "Path",
              kind = FieldKind.TEXT,
              required = true,
              defaultValue = "\"/api/changelog\"",
              help =
                  "The path on the SOAR server, starting with /, for example"
                      + " /api/hooks/bot/{{payload.bot}}/github. Values of {{path}} are encoded,"
                      + " so a value with / or + stays one piece; a path taken from the message"
                      + " needs {{{payload.path}}}, and a field that is only a placeholder must"
                      + " still give /...",
              templates = true)
          String path,
      @Field(
              label = "Bearer secret",
              kind = FieldKind.SECRET,
              help =
                  "Optional. The name of a secret to send as Authorization: Bearer, for a bot"
                      + " webhook or a datatable REST key. Empty sends no Authorization header.")
          String secret,
      @Field(
              label = "Query",
              kind = FieldKind.KEY_VALUE,
              help = "Query parameters. The values may use {{path}}.",
              templates = true)
          Map<String, String> query,
      @Field(
              label = "Body (JSON)",
              kind = FieldKind.MULTILINE,
              showWhen = "method=POST|PUT|PATCH",
              help = "The JSON body to send. May use {{path}}. Empty sends no body.",
              templates = true)
          String body,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = Help.RESULT_PATH)
          String resultPath) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String method = Support.blank(c.method()) ? "GET" : c.method();
    if (!METHODS.contains(method)) {
      throw new NodeError("Unknown method: " + method);
    }
    String path = Support.urlPath(c.path(), in);
    if (path.isEmpty()) {
      throw new NodeError("There is no path");
    }
    if (!validPath(path)) {
      throw new NodeError("The path must start with a single / and be on the SOAR server");
    }
    Map<String, String> query = new LinkedHashMap<>();
    if (c.query() != null) {
      for (Map.Entry<String, String> e : c.query().entrySet()) {
        String v = Support.text(e.getValue(), in);
        if (!v.isEmpty()) {
          query.put(e.getKey(), v);
        }
      }
    }
    JsonNode body = Support.json(c.body(), in, "The body");
    String bearer =
        Support.blank(c.secret()) ? null : SoarClients.secret(host, c.secret(), "bearer secret");
    SoarClient s = SoarClients.of(host, c.service());
    try (SoarClient.Raw raw =
        s.raw(
            method,
            path,
            query,
            body == null ? null : SoarClient.JSON.writeValueAsBytes(body),
            body == null ? null : "application/json",
            bearer)) {
      ObjectNode result = Support.F.objectNode();
      result.put("status", raw.status());
      try {
        result.set("body", raw.json());
      } catch (com.modcron.node.Overloaded e) {
        throw SoarClient.noRoomToParse(method, e);
      } catch (RuntimeException e) {
        throw SoarClient.notJson(e);
      }
      return Outputs.to("out", Support.write(in, c.resultPath(), result));
    } catch (SoarException e) {
      throw Support.fail(e);
    }
  }

  static boolean validPath(String path) {
    return path.startsWith("/") && !path.startsWith("//") && !path.contains("://");
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    Support.checkService(c.service(), draft, problems);
    if (Support.blank(c.method()) || !METHODS.contains(c.method())) {
      problems.add(Problem.error("method", "Choose a method."));
    }
    if (Support.blank(c.path())) {
      problems.add(Problem.error("path", "A path is required."));
    } else if (c.path().indexOf('{') < 0 && !validPath(c.path().strip())) {
      problems.add(Problem.error("path", "Start with a single / and give no scheme."));
    } else {
      Path.checkUrlPathTemplate(c.path()).forEach(t -> problems.add(Problem.error("path", t)));
    }
    if (!Support.blank(c.secret()) && !draft.secretExists(c.secret().strip())) {
      problems.add(Problem.warning("secret", "There is no secret with this name yet."));
    }
    Support.checkTemplate("body", c.body(), problems);
    if (c.query() != null) {
      c.query().values().forEach(v -> Support.checkTemplate("query", v, problems));
    }
    Support.checkResultPath(c.resultPath(), problems);
    return problems;
  }
}
