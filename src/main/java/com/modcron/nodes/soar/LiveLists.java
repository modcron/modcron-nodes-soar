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
 * The live lists of the integration nodes' forms (Node API 0.7): the bots ({@code GET /bots}), the
 * groups ({@code GET /groups}) and the capabilities, actions and reads ({@code GET /capabilities}),
 * of the SOAR the chosen service names, and the parameters of the chosen one, from its {@code
 * params}.
 * Asked only while a configuration form is open, within the server's 5 seconds: one try, a 4 s
 * limit, no waiting. When SOAR cannot be asked, a {@link NodeError} in words (the form then takes a
 * typed value); the key never appears in them.
 */
final class LiveLists {
  private LiveLists() {}

  /** The source names in the fields' {@code optionsFrom} and {@code paramsFrom}. */
  static final String BOTS = "bots";

  static final String GROUPS = "groups";

  /** The groups by their stable id (SOAR 1.4.13 and later), shown by name. */
  static final String GROUP_IDS = "group-ids";

  /** The datatables by id, shown by name; and the views of the chosen one. */
  static final String TABLES = "tables";

  static final String VIEWS = "views";
  static final String ACTIONS = "actions";
  static final String ACTION = "action";

  /** How long one ask may take: the server ends the call after 5 s. */
  static final Duration LIMIT = Duration.ofSeconds(4);

  /** One GET of the integration API for a form; SOAR's JSON answer. */
  static JsonNode get(FormView form, String serviceName, String path) throws NodeError {
    if (Support.blank(serviceName)) {
      throw new NodeError("Choose a SOAR integration service first.");
    }
    SoarIntegrationService s = form.service(serviceName.strip(), SoarIntegrationService.class);
    // Never the service's name: the server blanks config text echoed in a form's words.
    if (s == null) {
      throw new NodeError(NO_SERVICE);
    }
    if (Support.blank(s.url())) {
      throw new NodeError(
          "The chosen service has no SOAR address yet: set it under Services, then fetch the"
              + " choices again.");
    }
    if (Support.blank(s.key())) {
      throw new NodeError(NO_KEY);
    }
    String key = s.key().strip();
    KitHttp http;
    try {
      http =
          KitHttp.builder(form.httpClient(TlsTrust.VERIFIED), Integration.base(s.url()))
              .answerCap(Integration.OTHER_ANSWER_CAP)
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
    } catch (com.modcron.kit.CallFailed f) {
      if (f.status() == 404 && Integration.words(404, f.answer()) == null) {
        // Not SOAR's own 404 (which says what is missing): no integration API at this address.
        throw new NodeError(
            "The SOAR address answered 404 for " + Integration.API + path
                + ": it is not a SOAR with the integration API (1.1 or later). Check the SOAR"
                + " address in the service: the address only, without a path.");
      }
      throw new NodeError(sentence(f.getMessage()));
    } catch (NodeError e) {
      throw new NodeError(sentence(e.getMessage()));
    }
  }

  /** What the form says when the chosen service cannot be had. */
  static final String NO_SERVICE =
      "There is no SOAR integration service of this name for this node: add one under Services"
          + " (in this namespace, or a server service shared with namespaces), then choose it."
          + " It need not be deployed first.";

  /** What the form says when the chosen service has no key yet. */
  static final String NO_KEY =
      "The chosen service has no integration key yet: paste the key from SOAR → Settings →"
          + " Modcron in the service under Services (it counts at once, before any deploy), then"
          + " fetch the choices again.";

  /**
   * Words as a whole sentence, as the form shows them as they are (followed by its own words): a
   * full stop added when they end without one.
   */
  static String sentence(String words) {
    String w = words == null ? "" : words.strip();
    return w.isEmpty() || w.endsWith(".") || w.endsWith("!") || w.endsWith("?") ? w : w + ".";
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

  /**
   * The groups as choices saved by their stable id and shown by name (a renamed group stays
   * chosen). A SOAR that gives no ids yet offers the names; those are resolved to ids at start.
   */
  static List<Choice> groupIds(FormView form, String service) throws NodeError {
    List<Choice> out = new ArrayList<>();
    for (JsonNode g : get(form, service, "/groups").path("groups")) {
      String name = g.path("name").asString("");
      String id = g.path("id").asString("");
      if (name.isEmpty() && id.isEmpty()) {
        continue;
      }
      String mode = g.path("mode").asString("");
      String about = (mode.isEmpty() ? "" : mode + " group, ") + members(g.path("members"));
      out.add(new Choice(id.isEmpty() ? name : id, name.isEmpty() ? id : name, about));
    }
    return out;
  }

  /** The datatables ({@code GET /datatables}): saved by id, shown by name, with their row count. */
  static List<Choice> tables(FormView form, String service) throws NodeError {
    List<Choice> out = new ArrayList<>();
    for (JsonNode t : get(form, service, "/datatables").path("tables")) {
      String id = t.path("id").asString("");
      if (id.isEmpty()) {
        continue;
      }
      String name = t.path("name").asString(id);
      String about = t.path("description").asString("");
      out.add(new Choice(id, name.equals(id) ? id : name + " (" + id + ")", about.isEmpty() ? null : about));
    }
    return out;
  }

  /** The views of one datatable, from {@code GET /datatables}; none when no table is chosen. */
  static List<Choice> views(FormView form, String service, String table) throws NodeError {
    List<Choice> out = new ArrayList<>();
    if (Support.blank(table)) {
      return out;
    }
    for (JsonNode t : get(form, service, "/datatables").path("tables")) {
      if (!table.strip().equals(t.path("id").asString(""))) {
        continue;
      }
      for (JsonNode v : t.path("views")) {
        String name = v.path("name").asString("");
        String about = v.path("description").asString("");
        if (!name.isEmpty()) {
          out.add(new Choice(name, name, about.isEmpty() ? null : about));
        }
      }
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

  /** Whether a capability only reads: SOAR gives it as a GET. Anything else is an action. */
  static boolean isRead(JsonNode c) {
    return c.path("method").asString("").strip().equalsIgnoreCase("GET");
  }

  /** The group names of the drop-down: what acts on SOAR, then what only reads from it. */
  static final String ACTIONS_GROUP = "Actions";

  static final String READS_GROUP = "Reads";

  /**
   * Every capability SOAR offers this integration now, by id, with title and description: the
   * actions first, then the reads, each label starting with its group ("Actions › Restart a bot
   * (bot.restart)", "Reads › List bots (instance.list-bots)"), as a choice has no group of its own.
   */
  static List<Choice> actions(FormView form, String service) throws NodeError {
    List<Choice> actions = new ArrayList<>();
    List<Choice> reads = new ArrayList<>();
    for (JsonNode c : get(form, service, "/capabilities").path("capabilities")) {
      if (c.path("id").asString("").isEmpty()) {
        continue;
      }
      String id = c.path("id").asString();
      String title = c.path("title").asString(id);
      String description = c.path("description").asString("");
      boolean read = isRead(c);
      (read ? reads : actions)
          .add(
              new Choice(
                  id,
                  (read ? READS_GROUP : ACTIONS_GROUP) + " › " + title + " (" + id + ")",
                  description.isEmpty() ? null : description));
    }
    actions.addAll(reads);
    return actions;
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
          "SOAR does not offer this capability to this integration: it is switched off in"
              + " Settings › Modcron in SOAR, or this SOAR does not have it.");
    }
    List<Param> out = new ArrayList<>();
    for (JsonNode p : c.path("params")) {
      if (covered(p)) {
        continue;
      }
      out.add(param(p, isRead(c)));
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

  /** One of SOAR's parameters of an action, as a form input. */
  static Param param(JsonNode p) {
    return param(p, false);
  }

  /**
   * Where a parameter goes: {@code path}, {@code query} or {@code body} as SOAR says ({@code body}
   * when it says nothing); for a read (a GET, which has no body) anything but the path goes in the
   * query.
   */
  static String where(JsonNode p, boolean read) {
    String in = p.path("in").asString("body");
    return in.equals("path") || in.equals("query") ? in : read ? "query" : "body";
  }

  /** One of SOAR's parameters as a form input: SOAR's type mapped to the form's four. */
  static Param param(JsonNode p, boolean read) {
    String name = p.path("name").asString("");
    String soarType = p.path("type").asString("string");
    String type =
        switch (soarType) {
          case "integer", "number" -> "number";
          case "boolean" -> "boolean";
          default -> "string";
        };
    String where =
        switch (where(p, read)) {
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
