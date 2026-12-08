package com.modcron.nodes.soar;

import com.modcron.kit.Why;
import com.modcron.node.DraftView;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** Small helpers the SOAR nodes share. */
final class Support {
  private Support() {}

  static final JsonNodeFactory F = JsonNodeFactory.instance;

  static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  /** Renders {{path}} in a field; null and blank stay blank. */
  static String text(String template, Message in) throws NodeError {
    if (blank(template)) {
      return "";
    }
    try {
      return Path.render(template, in).strip();
    } catch (IllegalArgumentException e) {
      throw new NodeError("Bad path in a field: " + Why.of(e), e);
    }
  }

  /** Renders {{path}} in a field without trimming it (for message texts). */
  static String render(String template, Message in) throws NodeError {
    if (template == null) {
      return "";
    }
    try {
      return Path.render(template, in);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Bad path in a field: " + Why.of(e), e);
    }
  }

  /** Renders a field that must not be empty. */
  static String required(String template, Message in, String what) throws NodeError {
    String t = text(template, in);
    if (t.isEmpty()) {
      throw new NodeError("There is no " + what);
    }
    return t;
  }

  /**
   * Renders a path-only URL field with {@link Path#renderUrlPath}: {@code {{path}}} values encoded,
   * the result starting with / (or ? or #) or empty. The start-rule error does not repeat the
   * rendered path, as it may hold a webhook secret.
   */
  static String urlPath(String template, Message in) throws NodeError {
    if (blank(template)) {
      return "";
    }
    try {
      return Path.renderUrlPath(template, in);
    } catch (IllegalArgumentException e) {
      if (e.getMessage() != null && e.getMessage().startsWith("A path-only URL must start")) {
        // Not the exception as cause: its message repeats the rendered path.
        throw new NodeError("The path must start with a single / and be on the SOAR server");
      }
      throw new NodeError("Bad path: " + Why.of(e), e);
    }
  }

  /** A path segment: a name or an id, encoded. */
  static String enc(String segment) {
    return URLEncoder.encode(segment, StandardCharsets.UTF_8).replace("+", "%20");
  }

  /** Writes a result at the result path (the payload by default). */
  static Message write(Message in, String resultPath, JsonNode result) throws NodeError {
    try {
      return Path.parse(blank(resultPath) ? "payload" : resultPath).write(in, result);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Cannot write the result: " + Why.of(e), e);
    }
  }

  /** {@code {items: [...], count: n}}. */
  static ObjectNode items(JsonNode list) {
    ObjectNode o = F.objectNode();
    ArrayNode a = o.putArray("items");
    if (list != null && list.isArray()) {
      list.forEach(a::add);
    }
    o.put("count", a.size());
    return o;
  }

  /** SOAR's answer as the node's result: a list becomes {items, count}, anything else is kept. */
  static JsonNode normalize(JsonNode answer) {
    return answer != null && answer.isArray() ? items(answer) : answer;
  }

  /** The result of an operation that gives nothing back. */
  static ObjectNode ok() {
    return F.objectNode().put("ok", true);
  }

  static Map<String, String> query(String... pairs) {
    Map<String, String> q = new LinkedHashMap<>();
    for (int i = 0; i + 1 < pairs.length; i += 2) {
      if (!blank(pairs[i + 1])) {
        q.put(pairs[i], pairs[i + 1]);
      }
    }
    return q;
  }

  /**
   * Parses a JSON value given in a field (after {{path}} rendering); null if the field is empty.
   */
  static JsonNode json(String template, Message in, String what) throws NodeError {
    String t = text(template, in);
    if (t.isEmpty()) {
      return null;
    }
    try {
      return SoarClient.JSON.readTree(t);
    } catch (tools.jackson.core.JacksonException e) {
      throw new NodeError(what + " is not valid JSON: " + e.getOriginalMessage(), e);
    }
  }

  /** Like {@link #json} but the value must be a JSON object. */
  static ObjectNode jsonObject(String template, Message in, String what) throws NodeError {
    JsonNode n = json(template, in, what);
    if (n == null) {
      return null;
    }
    if (!n.isObject()) {
      throw new NodeError(what + " must be a JSON object");
    }
    return (ObjectNode) n;
  }

  /** A list field with each entry rendered; blank entries are dropped. */
  static List<String> texts(List<String> entries, Message in) throws NodeError {
    List<String> out = new ArrayList<>();
    if (entries != null) {
      for (String raw : entries) {
        String t = text(raw, in);
        if (!t.isEmpty()) {
          out.add(t);
        }
      }
    }
    return out;
  }

  static ArrayNode array(List<String> values) {
    ArrayNode a = F.arrayNode();
    values.forEach(a::add);
    return a;
  }

  /** Turns a SOAR error into a NodeError with the status and message. */
  static NodeError fail(SoarException e) {
    return new NodeError(e.describe(), e);
  }

  /** Number of items to fetch, from a field. */
  static int top(Integer top, int fallback, int max) {
    return top == null || top < 1 ? fallback : Math.min(top, max);
  }

  static void checkTemplate(String field, String t, List<Problem> problems) {
    Paths.checkTemplate(field, t, problems);
  }

  static void checkService(String service, DraftView draft, List<Problem> problems) {
    if (blank(service)) {
      problems.add(Problem.error("service", "Choose a SOAR service."));
    }
  }

  static void checkResultPath(String resultPath, List<Problem> problems) {
    if (!blank(resultPath)) {
      if (!Path.isValid(resultPath)) {
        problems.add(Problem.error("resultPath", "Not a valid path."));
      } else if (!Path.parse(resultPath).root().equals("payload")) {
        problems.add(Problem.error("resultPath", "The result can only be written under payload."));
      }
    }
  }
}
