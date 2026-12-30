package com.modcron.nodes.soar;

import com.modcron.kit.CallFailed;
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
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "soar-integration-datatable",
    name = "SOAR Datatable (integration)",
    category = "soar",
    icon = "table",
    simulateSafe = false,
    description =
        "Reads and changes the records of SOAR datatables through SOAR's integration API (service"
            + " type soar-integration, SOAR 1.4.13 or later). Operations: list-tables (every table"
            + " with its views), table (one table's fields and views), query (records by a filter,"
            + " sort, view, limit and offset), read (one record by its #, with its version),"
            + " insert (one record, or up to 500 at once), update (a merge patch or operators such"
            + " as $set and $inc, optionally only if the record is still at an expected version),"
            + " delete (moves the record to SOAR's trash, from where restore brings it back) and"
            + " restore. Reads need Read datatables, insert, update and restore need Write datatable"
            + " records, and delete needs Delete datatable records, switched on in Settings ›"
            + " Modcron in SOAR. It calls only the addresses SOAR lists for these capabilities"
            + " (read when the node starts); an operation SOAR does not list is refused, by name,"
            + " with nothing sent. Password fields come masked (••••••) unless named in Fields."
            + " Writes are recorded in SOAR as by this integration, or as the Sender you name (a"
            + " human or bot name). It writes SOAR's answer to the result path: {tables} for"
            + " list-tables, {table} for table, {rows, total, offset, limit} for query, {record,"
            + " version, deleted} for read and update, {numbers, rows} for insert, {record,"
            + " deleted, version} for delete and restore. More than 500 records to insert are"
            + " refused in words before anything is sent (split them first, for example with"
            + " Split). An update whose expected version is no longer the record's goes to the"
            + " error output with conflict true and SOAR's current record and version at the"
            + " result path, so a flow can read it again and decide. A write is never sent twice:"
            + " once it may have reached SOAR it is not repeated, and its error says it may or may"
            + " not have been carried out. Errors go to the error output in words: a refused"
            + " integration key (401), a capability switched off (403, named), no such table, view"
            + " or record (404, SOAR's words), a bad filter (400, SOAR's words), and SOAR out of"
            + " reach. The key never appears in a message, an error or the log. Simulated, it sends"
            + " nothing and shows the request it would make.")
public class SoarIntegrationDatatable implements ProcessNode<SoarIntegrationDatatable.Config> {

  static final List<String> OPERATIONS =
      List.of("list-tables", "table", "query", "read", "insert", "update", "delete", "restore");

  /** SOAR's limit for one insert. */
  static final int MAX_INSERT = 500;

  /**
   * The most bytes of SOAR's answer to a write, reserved before it is sent: SOAR takes at most 2 MB
   * of records in one call and answers with what it wrote.
   */
  static final long WRITE_ANSWER_CAP = 2L * 1024 * 1024;

  static final Duration TIMEOUT = Duration.ofSeconds(30);

  /** An operation: its capability, method and SOAR's path template. */
  record Op(String capability, String method, String path, boolean write) {}

  static final Map<String, Op> OPS = new LinkedHashMap<>();

  static {
    OPS.put("list-tables", new Op("datatable.read", "GET", "/datatables", false));
    OPS.put("table", new Op("datatable.read", "GET", "/datatables/{table}", false));
    OPS.put("query", new Op("datatable.read", "GET", "/datatables/{table}/records", false));
    OPS.put("read", new Op("datatable.read", "GET", "/datatables/{table}/records/{n}", false));
    OPS.put("insert", new Op("datatable.write", "POST", "/datatables/{table}/records", true));
    OPS.put("update", new Op("datatable.write", "PATCH", "/datatables/{table}/records/{n}", true));
    OPS.put(
        "restore",
        new Op("datatable.write", "POST", "/datatables/{table}/records/{n}/restore", true));
    OPS.put(
        "delete", new Op("datatable.delete", "DELETE", "/datatables/{table}/records/{n}", true));
  }

  static final String RECORD_OPS = "read|update|delete|restore";
  static final String TABLE_OPS = "table|query|read|insert|update|delete|restore";
  static final String SENDER_OPS = "insert|update|delete|restore";

  public record Config(
      @Field(
              label = "Service",
              kind = FieldKind.SERVICE,
              serviceType = "soar-integration",
              required = true,
              help = Integration.SERVICE_HELP)
          String service,
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              required = true,
              options = {
                "list-tables", "table", "query", "read", "insert", "update", "delete", "restore"
              },
              defaultValue = "\"query\"",
              help =
                  "What to do: list-tables, table (its fields and views), query, read (one"
                      + " record), insert, update, delete (to SOAR's trash) or restore.")
          String operation,
      @Field(
              label = "Table",
              kind = FieldKind.SELECT,
              optionsFrom = LiveLists.TABLES,
              optionsDependOn = {"service"},
              showWhen = "operation=" + TABLE_OPS,
              help =
                  "The table, chosen from the SOAR the service names, or typed as its id. May use"
                      + " {{path}}.",
              templates = true)
          String table,
      @Field(
              label = "Record",
              showWhen = "operation=" + RECORD_OPS,
              help = "The record's number (#). May use {{path}}, such as {{payload.record}}.",
              templates = true)
          String record,
      @Field(
              label = "Filter",
              kind = FieldKind.MULTILINE,
              showWhen = "operation=query",
              help =
                  "A filter as JSON, as SOAR's datatables take it, such as {\"status\": {\"$ne\":"
                      + " \"done\"}}. Empty: every record. May use {{path}}.",
              templates = true)
          String filter,
      @Field(
              label = "View",
              kind = FieldKind.SELECT,
              optionsFrom = LiveLists.VIEWS,
              optionsDependOn = {"service", "table"},
              showWhen = "operation=query",
              help = "Only the records of this view of the table. Empty: no view.",
              templates = true)
          String view,
      @Field(
              label = "Sort",
              showWhen = "operation=query",
              help = "Fields to sort by, separated by commas; - in front for descending: -amount.",
              templates = true)
          String sort,
      @Field(
              label = "Limit",
              kind = FieldKind.NUMBER,
              showWhen = "operation=query",
              help = "At most this many records (SOAR's default if empty).")
          Integer limit,
      @Field(
              label = "Offset",
              kind = FieldKind.NUMBER,
              showWhen = "operation=query",
              help = "Skip this many records first, for the next page.")
          Integer offset,
      @Field(
              label = "Fields",
              kind = FieldKind.LIST,
              showWhen = "operation=query|read",
              help =
                  "For query: only these fields. For query and read: password fields named here"
                      + " come unmasked.",
              templates = true)
          List<String> fields,
      @Field(
              label = "Records at",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              showWhen = "operation=insert",
              help =
                  "Where in the message the new record is (a JSON object), or the records (a"
                      + " list of up to 500 objects).")
          String recordsPath,
      @Field(
              label = "Update at",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              showWhen = "operation=update",
              help =
                  "Where in the message the update is: a merge patch {\"status\": \"done\"} (null"
                      + " removes a field) or operators {\"$set\": {…}, \"$inc\": {…}}.")
          String updatePath,
      @Field(
              label = "Expected version",
              showWhen = "operation=update",
              help =
                  "Change the record only if it is still at this version (the version read"
                      + " gave); else the message goes to the error output with the current record"
                      + " at the result path."
                      + " Empty: change it whatever its version. May use {{path}}.",
              templates = true)
          String expectedVersion,
      @Field(
              label = "Sender",
              showWhen = "operation=" + SENDER_OPS,
              help =
                  "Who the change is recorded as in SOAR (a human or bot name). Empty: this"
                      + " integration. May use {{path}}.",
              templates = true)
          String sender,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = Help.RESULT_PATH)
          String resultPath) {}

  /** SOAR's list of capabilities as read at start; null until it could be read. */
  private volatile JsonNode capabilities;

  @Override
  public List<com.modcron.node.Choice> options(
      String source, Config c, com.modcron.node.FormView form) throws NodeError {
    return LiveLists.VIEWS.equals(source)
        ? LiveLists.views(form, c.service(), c.table())
        : LiveLists.tables(form, c.service());
  }

  @Override
  public void start(NodeHost<Config> host) {
    Op op = OPS.get(opOf(host.config()));
    capabilities =
        Integration.check(
            host, host.config().service(), op == null ? Set.of() : Set.of(op.capability()));
  }

  private static String opOf(Config c) {
    return Support.blank(c.operation()) ? "query" : c.operation().strip();
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    Support.checkService(c.service(), draft, problems);
    String op = opOf(c);
    if (!OPS.containsKey(op)) {
      problems.add(Problem.error("operation", "Choose one of " + String.join(", ", OPERATIONS) + "."));
      return problems;
    }
    if (!op.equals("list-tables") && Support.blank(c.table())) {
      problems.add(Problem.error("table", "Choose a table."));
    }
    if (RECORD_OPS.contains(op) && Support.blank(c.record())) {
      problems.add(Problem.error("record", "Give the record's number (#)."));
    }
    return problems;
  }

  /**
   * The address SOAR lists for an operation: the capability's own (delete) or one of its {@code
   * endpoints} (read, write), matched by method and SOAR's path template; null if SOAR does not
   * list it. Never an address of the node's own making.
   */
  static String listed(JsonNode caps, Op op) {
    JsonNode cap = caps == null ? null : LiveLists.capability(caps, op.capability());
    if (cap == null) {
      return null;
    }
    List<JsonNode> candidates = new ArrayList<>();
    cap.path("endpoints").forEach(candidates::add);
    candidates.add(cap);
    for (JsonNode e : candidates) {
      if (op.method().equalsIgnoreCase(e.path("method").asString(""))
          && op.path().equals(e.path("path").asString(""))) {
        return e.path("path").asString();
      }
    }
    return null;
  }

  /** What an operation SOAR does not list says. */
  static String notOffered(String operation, Op op) {
    return "SOAR does not offer "
        + operation
        + " to this integration: "
        + Capabilities.title(op.capability())
        + " ("
        + op.capability()
        + ") is not in SOAR's list of capabilities, with "
        + op.method()
        + " "
        + op.path()
        + " (switched off in Settings › Modcron in SOAR, or a SOAR before 1.4.13). Nothing was"
        + " sent.";
  }

  /** The request a message makes: method, path, query and body (null for none). */
  record Request(String method, String path, Map<String, String> query, ObjectNode body) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String operation = opOf(c);
    Op op = OPS.get(operation);
    if (op == null) {
      throw new NodeError("No such operation: " + operation);
    }
    SoarIntegrationService s = Integration.service(host, c.service());
    JsonNode caps = capabilities;
    if (caps == null) {
      try {
        caps = Integration.Shared.capabilities(host, s);
        capabilities = caps;
      } catch (NodeError e) {
        throw new NodeError(
            "Not sent: SOAR's list of capabilities is not known yet, so the address of "
                + operation
                + " is not known (it is never guessed); asking SOAR for the list failed: "
                + SoarIntegrationBot.scrub(e, s.key()).getMessage());
      } catch (com.modcron.node.Overloaded e) {
        throw new NodeError("Not sent: the server is short of working memory now: " + Why.of(e));
      }
    }
    String template = listed(caps, op);
    if (template == null) {
      throw new NodeError(notOffered(operation, op));
    }
    Request req = request(operation, op, template, c, in);
    if (host.simulating()) {
      ObjectNode p = Support.F.objectNode();
      p.put("simulated", true);
      p.put("note", "Simulated: nothing was sent to SOAR.");
      ObjectNode r = p.putObject("request");
      r.put("method", req.method());
      r.put("path", Integration.shown(req.path(), req.query()));
      if (req.body() != null) {
        r.set("body", req.body());
      }
      return Outputs.to("out", Support.write(in, c.resultPath(), p));
    }
    try {
      JsonNode answer = op.write() ? write(req, host, s) : read(req, host, s);
      host.clearAlarm();
      return Outputs.to("out", Support.write(in, c.resultPath(), answer));
    } catch (CallFailed f) {
      if (f.status() == 409 && operation.equals("update")) {
        return conflict(in, c, f);
      }
      Integration.alarmFor(host, f);
      throw SoarIntegrationBot.scrub(f, s.key());
    } catch (NodeError e) {
      Integration.alarmFor(host, e);
      throw SoarIntegrationBot.scrub(e, s.key());
    }
  }

  /** A version conflict: to the error output, with SOAR's current record on the message. */
  private static Outputs conflict(Message in, Config c, CallFailed f) throws NodeError {
    JsonNode j;
    try {
      j = Json.MAPPER.readTree(f.answer());
    } catch (RuntimeException notJson) {
      j = Support.F.objectNode();
    }
    ObjectNode p = Support.F.objectNode();
    p.put("conflict", true);
    p.set("current", j.path("current").isMissingNode() ? Support.F.nullNode() : j.get("current"));
    Message out = Support.write(in, c.resultPath(), p);
    return Outputs.error(
        out,
        "SOAR did not change the record: "
            + j.path("error").asString("its version is not the one expected")
            + " (its current record and version are at "
            + (Support.blank(c.resultPath()) ? "payload" : c.resultPath().strip())
            + ".current)");
  }

  /** The request for a message: the path filled in, the query and the body. */
  static Request request(String operation, Op op, String template, Config c, Message in)
      throws NodeError {
    String path = template;
    if (path.contains("{table}")) {
      path = path.replace("{table}", Integration.segment(Support.required(c.table(), in, "table")));
    }
    if (path.contains("{n}")) {
      String n = Support.required(c.record(), in, "record").strip();
      if (n.startsWith("#")) {
        n = n.substring(1);
      }
      if (!n.matches("\\d+")) {
        throw new NodeError("The record must be a number (#), not '" + n + "'");
      }
      path = path.replace("{n}", n);
    }
    Map<String, String> query = new LinkedHashMap<>();
    ObjectNode body = null;
    String sender = Support.blank(c.sender()) ? null : Support.text(c.sender(), in).strip();
    switch (operation) {
      case "query" -> {
        if (!Support.blank(c.filter())) {
          JsonNode f = Support.json(c.filter(), in, "filter");
          query.put("filter", f.toString());
        }
        if (!Support.blank(c.sort())) {
          query.put("sort", Support.text(c.sort(), in).strip());
        }
        if (!Support.blank(c.view())) {
          query.put("view", Support.text(c.view(), in).strip());
        }
        if (c.limit() != null) {
          query.put("limit", Integer.toString(c.limit()));
        }
        if (c.offset() != null) {
          query.put("offset", Integer.toString(c.offset()));
        }
        fields(c, in, query);
      }
      case "read" -> fields(c, in, query);
      case "insert" -> {
        JsonNode at = at(c.recordsPath(), in, "Records at");
        ArrayNode records = Support.F.arrayNode();
        if (at.isArray()) {
          for (JsonNode r : at) {
            if (!r.isObject()) {
              throw new NodeError("Each record to insert must be a JSON object");
            }
            records.add(r);
          }
        } else if (at.isObject()) {
          records.add(at);
        } else {
          throw new NodeError("The record to insert must be a JSON object, or a list of them");
        }
        if (records.isEmpty()) {
          throw new NodeError("There is no record to insert. Nothing was sent.");
        }
        if (records.size() > MAX_INSERT) {
          throw new NodeError(
              records.size()
                  + " records to insert: SOAR takes at most "
                  + MAX_INSERT
                  + " at once. Nothing was sent: split them first (for example with Split).");
        }
        body = Support.F.objectNode();
        if (sender != null) {
          body.put("sender", sender);
        }
        body.set("records", records);
      }
      case "update" -> {
        JsonNode u = at(c.updatePath(), in, "Update at");
        if (!u.isObject()) {
          throw new NodeError("The update must be a JSON object (a merge patch or operators)");
        }
        body = Support.F.objectNode();
        body.set("update", u);
        if (!Support.blank(c.expectedVersion())) {
          String v = Support.text(c.expectedVersion(), in).strip();
          if (!v.matches("\\d+")) {
            throw new NodeError("The expected version must be a number, not '" + v + "'");
          }
          body.put("expectedVersion", Long.parseLong(v));
        }
        if (sender != null) {
          body.put("sender", sender);
        }
      }
      case "restore" -> {
        body = Support.F.objectNode();
        if (sender != null) {
          body.put("sender", sender);
        }
      }
      case "delete" -> {
        if (sender != null) {
          query.put("sender", sender);
        }
      }
      default -> {}
    }
    return new Request(op.method(), path, query, body);
  }

  private static void fields(Config c, Message in, Map<String, String> query) throws NodeError {
    List<String> f = Support.texts(c.fields(), in);
    if (!f.isEmpty()) {
      query.put("fields", String.join(",", f));
    }
  }

  private static JsonNode at(String path, Message in, String what) throws NodeError {
    try {
      JsonNode v = Path.parse(Support.blank(path) ? "payload" : path.strip()).read(in);
      if (v == null || v.isMissingNode() || v.isNull()) {
        throw new NodeError("Nothing is at " + what + " (" + path + ")");
      }
      return v;
    } catch (IllegalArgumentException e) {
      throw new NodeError(what + " is not a path: " + Why.of(e));
    }
  }

  /** A read: asked again after an outage, as reading twice changes nothing. */
  private static JsonNode read(Request req, NodeHost<Config> host, SoarIntegrationService s)
      throws NodeError {
    try (KitHttp http = Integration.reader(host, s, TIMEOUT)) {
      KitRequest get = KitRequest.get(req.path());
      req.query().forEach(get::query);
      try (KitAnswer a = http.send(get)) {
        return Integration.json(a);
      }
    }
  }

  /** A write: its answer's memory reserved first, never sent again once it may have reached SOAR. */
  private static JsonNode write(Request req, NodeHost<Config> host, SoarIntegrationService s)
      throws NodeError {
    try (Integration.Prepaid answer = Integration.prepay(host, WRITE_ANSWER_CAP);
        KitHttp http = Integration.client(host, s, TIMEOUT, 5, answer)) {
      KitRequest call = KitRequest.method(req.method(), req.path());
      req.query().forEach(call::query);
      if (req.body() != null) {
        call.json(req.body());
      }
      return Integration.post(http, call);
    }
  }
}
