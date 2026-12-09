package com.modcron.nodes.soar;

import com.modcron.kit.Why;
import com.modcron.kit.KitAnswer;
import com.modcron.kit.KitHttp;
import com.modcron.kit.KitRequest;
import com.modcron.node.Choice;
import com.modcron.node.FormView;
import com.modcron.node.NodeError;
import com.modcron.node.Param;
import com.modcron.node.TlsTrust;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import tools.jackson.databind.JsonNode;

/**
 * The live lists of the integration nodes' forms (Node API 0.6): the bots ({@code GET /bots}), the
 * groups ({@code GET /groups}) and the actions ({@code GET /capabilities}) of the SOAR the chosen
 * service names, and the parameters of the chosen action, from its capability's {@code params}.
 * Asked only while a configuration form is open, within the server's 5 seconds: one try, a 4 s
 * limit, no waiting. When SOAR cannot be asked, a {@link NodeError} in words (the form then takes a
 * typed value); the key never appears in them.
 */
final class LiveLists {
  private LiveLists() {}

  /** The source names in the fields' {@code optionsFrom} and {@code paramsFrom}. */
  static final String BOTS = "bots";

  static final String GROUPS = "groups";
  static final String ACTIONS = "actions";
  static final String ACTION = "action";

  /** How long one ask may take: the server ends the call after 5 s. */
  static final Duration LIMIT = Duration.ofSeconds(4);

  /** One GET of the integration API for a form; SOAR's JSON answer. */
  static JsonNode get(FormView form, String serviceName, String path) throws NodeError {
    if (Support.blank(serviceName)) {
      throw new NodeError("Choose a SOAR integration service first");
    }
    SoarIntegrationService s = form.service(serviceName.strip(), SoarIntegrationService.class);
    if (s == null || Support.blank(s.url()) || Support.blank(s.key())) {
      throw new NodeError(
          "The service " + serviceName.strip() + " has no SOAR address or integration key");
    }
    String key = s.key().strip();
    KitHttp http;
    try {
      http =
          KitHttp.builder(form.httpClient(TlsTrust.VERIFIED), Integration.base(s.url()))
              .service(Integration.SOAR)
              .timeout(LIMIT)
              .maxTries(1)
              .secret(key)
              .secretHeader("Authorization", "Bearer " + key)
              .header("Accept", "application/json")
              .errorWords(Integration::words)
              .build();
    } catch (IllegalArgumentException e) {
      throw new NodeError("The SOAR address is not usable: " + Why.of(e));
    }
    try (http;
        KitAnswer a = http.send(KitRequest.get(path))) {
      return Integration.json(a);
    }
  }

  /** The bots, by name, with team and state under each. */
  static List<Choice> bots(FormView form, String service) throws NodeError {
    List<Choice> out = new ArrayList<>();
    for (JsonNode b : get(form, service, "/bots").path("bots")) {
      String name = b.path("name").asString("");
      if (name.isEmpty()) {
        continue;
      }
      List<String> about = new ArrayList<>();
      if (!b.path("team").asString("").isEmpty()) {
        about.add("team " + b.path("team").asString());
      }
      if (!b.path("state").asString("").isEmpty()) {
        about.add(b.path("state").asString().replace('_', ' '));
      }
      if (b.path("busy").asBoolean(false)) {
        about.add("busy");
      }
      out.add(new Choice(name, name, about.isEmpty() ? null : String.join(", ", about)));
    }
    return out;
  }

  /**
   * The groups, by name, with their mode and members under each. SOAR's member list holds names,
   * and also {@code team:<id>} (every bot of a team) and {@code all:bots}: its size is not a head
   * count, so it says how many names, and which teams or all bots, are in it.
   */
  static List<Choice> groups(FormView form, String service) throws NodeError {
    List<Choice> out = new ArrayList<>();
    for (JsonNode g : get(form, service, "/groups").path("groups")) {
      String name = g.path("name").asString("");
      if (name.isEmpty()) {
        continue;
      }
      String mode = g.path("mode").asString("");
      String about = (mode.isEmpty() ? "" : mode + " group, ") + members(g.path("members"));
      out.add(new Choice(name, name, about));
    }
    return out;
  }

  /** The members of a group in words: names counted, teams and all bots said as what they are. */
  static String members(JsonNode list) {
    int names = 0;
    List<String> groups = new ArrayList<>();
    for (JsonNode m : list) {
      String v = m.asString("");
      if (v.equals("all:bots")) {
        groups.add("all bots");
      } else if (v.startsWith("team:")) {
        groups.add("team " + v.substring("team:".length()));
      } else {
        names++;
      }
    }
    List<String> parts = new ArrayList<>();
    if (names > 0 || groups.isEmpty()) {
      parts.add(names + (names == 1 ? " member" : " members"));
    }
    parts.addAll(groups);
    return String.join(", ", parts);
  }

  /** Whether a capability is an action: a POST under {@code /actions/}. */
  static boolean isAction(JsonNode c) {
    return c.path("method").asString("").equals("POST")
        && c.path("path").asString("").contains("/actions/");
  }

  /** The actions SOAR offers this integration now, by id, with title and description. */
  static List<Choice> actions(FormView form, String service) throws NodeError {
    List<Choice> out = new ArrayList<>();
    for (JsonNode c : get(form, service, "/capabilities").path("capabilities")) {
      if (isAction(c) && !c.path("id").asString("").isEmpty()) {
        String id = c.path("id").asString();
        String title = c.path("title").asString(id);
        String description = c.path("description").asString("");
        out.add(new Choice(id, title + " (" + id + ")", description.isEmpty() ? null : description));
      }
    }
    return out;
  }

  /**
   * The parameters of the chosen action, from its capability's {@code params}: all but the path
   * placeholders the node has fields for ({@code bot}). Empty when no action is chosen yet.
   */
  static List<Param> params(FormView form, String service, String action) throws NodeError {
    if (Support.blank(action)) {
      return List.of();
    }
    JsonNode c = capability(get(form, service, "/capabilities"), action.strip());
    if (c == null) {
      // Not the id itself: the server blanks config text echoed in a form's words.
      throw new NodeError(
          "SOAR does not offer this action to this integration: it is switched off in SOAR →"
              + " Settings → Modcron, or this SOAR does not have it");
    }
    List<Param> out = new ArrayList<>();
    for (JsonNode p : c.path("params")) {
      if (covered(p)) {
        continue;
      }
      out.add(param(p));
    }
    return out;
  }

  /** The capability with this id in a {@code /capabilities} answer, or null. */
  static JsonNode capability(JsonNode answer, String id) {
    for (JsonNode c : answer.path("capabilities")) {
      if (c.path("id").asString("").equals(id)) {
        return c;
      }
    }
    return null;
  }

  /** A path placeholder one of the node's own fields fills ({@code bot}). */
  static boolean covered(JsonNode p) {
    return p.path("in").asString("").equals("path") && p.path("name").asString("").equals("bot");
  }

  /** One of SOAR's parameters as a form input: SOAR's type mapped to the form's four. */
  static Param param(JsonNode p) {
    String name = p.path("name").asString("");
    String soarType = p.path("type").asString("string");
    String type =
        switch (soarType) {
          case "integer", "number" -> "number";
          case "boolean" -> "boolean";
          default -> "string";
        };
    String where =
        switch (p.path("in").asString("body")) {
          case "path" -> "in the address";
          case "query" -> "in the query";
          default -> "in the body";
        };
    String description = p.path("description").asString("");
    if (!soarType.equals("string") && type.equals("string")) {
      description += (description.isEmpty() ? "" : "; ") + "SOAR's type " + soarType + ", as JSON";
    }
    JsonNode def = p.has("default") ? p.get("default") : null;
    return new Param(
        name,
        type,
        p.path("required").asBoolean(false),
        (description.isEmpty() ? "" : description + " ") + "(" + where + ")",
        def,
        List.of());
  }
}
