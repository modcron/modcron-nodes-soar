package com.modcron.nodes.soar;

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
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "soar-datatable",
    name = "SOAR Datatable",
    category = "soar-earlier",
    icon = "table",
    simulateSafe = false,
    description =
        "Works with the records of a SOAR datatable through its REST key, one operation at a time:"
            + " schema (the key's view: columns and field hints, and whether the key may write),"
            + " query (a Mongo-style filter, sort, fields, search and paging), get one record,"
            + " insert one record or several, update one record with a merge patch, and delete one"
            + " record. The key belongs to one view: it sees and writes only that view's records"
            + " and columns, and a write must stay within the view. Text fields may use {{path}};"
            + " the record number defaults to {{payload[\"#\"]}}, so the node chains after"
            + " Datatable In. The result is written to the result path: {table, view, total,"
            + " offset, limit, rows} for a query, the record for get, {op, numbers, rows} for a"
            + " write, SOAR's answer for the schema. Anything SOAR rejects goes to the error"
            + " output with the status and SOAR's message: a wrong key or a table without REST"
            + " (401 or 404), a write with a read-only key (403), a record outside the key's view,"
            + " a record that does not fit a strict table (400), a version conflict on update"
            + " (409), no record with that number (404), a filter that is not valid JSON, a"
            + " missing table, key or record number. Throttled calls (429 at 600 requests a"
            + " minute per key) are repeated after the time SOAR asks for; a read and a delete by record"
            + " number are also repeated after a lost answer or a 502, 503 or 504, an insert or update"
            + " is not. Writes"
            + " really happen even in a preview, so this node is not safe to simulate."
            + Help.OLDER_API)
public class SoarDatatable implements ProcessNode<SoarDatatable.Config> {

  static final List<String> OPERATIONS =
      List.of("schema", "query", "get", "insert", "update", "delete");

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
              options = {"schema", "query", "get", "insert", "update", "delete"},
              defaultValue = "\"query\"",
              help = "What to do. The fields below say which operations use them.")
          String operation,
      @Field(
              label = "Table",
              kind = FieldKind.TEXT,
              required = true,
              help =
                  "The table's id, as SOAR shows it. REST must be enabled on the table. May use"
                      + " {{path}}.",
              templates = true)
          String table,
      @Field(
              label = "Table key",
              kind = FieldKind.SECRET,
              required = true,
              help =
                  "The name of the secret that holds the table's REST key. A human creates it in"
                      + " SOAR for one view of the table, read-only or read-write.")
          String secret,
      @Field(
              label = "Record number",
              kind = FieldKind.TEXT,
              defaultValue = "\"{{payload[\\\"#\\\"]}}\"",
              showWhen = "operation=get|update|delete",
              help = "get, update, delete: the record's number (#). May use {{path}}.",
              templates = true)
          String recordNumber,
      @Field(
              label = "Filter (JSON)",
              kind = FieldKind.MULTILINE,
              showWhen = "operation=query",
              help =
                  "query: a Mongo-style filter added to the view's own, for example"
                      + " {\"status\": {\"$ne\": \"done\"}}. May use {{path}}.",
              templates = true)
          String filter,
      @Field(
              label = "Sort",
              kind = FieldKind.LIST,
              showWhen = "operation=query",
              help =
                  "query: field names to sort by; a leading - sorts downwards, for example"
                      + " -priority.")
          List<String> sort,
      @Field(
              label = "Fields",
              kind = FieldKind.LIST,
              showWhen = "operation=query",
              help = "query: field names to return. Empty returns every column of the view.")
          List<String> fields,
      @Field(
              label = "Search",
              kind = FieldKind.TEXT,
              showWhen = "operation=query",
              help = "query: full-text search over the records. May use {{path}}.",
              templates = true)
          String search,
      @Field(
              label = "Most records",
              kind = FieldKind.NUMBER,
              defaultValue = "100",
              showWhen = "operation=query",
              help = "query: the most records to return.")
          Integer limit,
      @Field(
              label = "Skip records",
              kind = FieldKind.NUMBER,
              showWhen = "operation=query",
              help = "query: how many records to skip, to page through a long result.")
          Integer offset,
      @Field(
              label = "Records",
              kind = FieldKind.MULTILINE,
              defaultValue = "\"{{payload}}\"",
              showWhen = "operation=insert",
              help =
                  "insert: a JSON object, or an array of objects, to insert. The default inserts"
                      + " the payload. May use {{path}}.",
              templates = true)
          String records,
      @Field(
              label = "Update (JSON)",
              kind = FieldKind.MULTILINE,
              showWhen = "operation=update",
              help =
                  "update: a merge patch such as {\"status\": \"done\"}, or operators such as"
                      + " {\"$set\": {...}, \"$inc\": {\"n\": 1}}. May use {{path}}.",
              templates = true)
          String update,
      @Field(
              label = "Expected version",
              kind = FieldKind.NUMBER,
              showWhen = "operation=update",
              help =
                  "update: the record's _version that you read; SOAR refuses the update if the"
                      + " record has changed since. Empty does not check.")
          Integer expectedVersion,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = Help.RESULT_PATH)
          String resultPath) {}

  /** The records address of a table. */
  static String records(String table) {
    return "/api/public/datatables/" + Support.enc(table) + "/records";
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String op = c.operation() == null ? "query" : c.operation();
    if (!OPERATIONS.contains(op)) {
      throw new NodeError("Unknown operation: " + op);
    }
    String table = Support.required(c.table(), in, "table");
    String key = SoarClients.secret(host, c.secret(), "table key");
    SoarClient s = SoarClients.of(host, c.service());
    JsonNode result;
    try {
      result = run(op, c, in, s, table, key);
    } catch (SoarException e) {
      throw Support.fail(e);
    }
    return Outputs.to("out", Support.write(in, c.resultPath(), result));
  }

  private JsonNode run(String op, Config c, Message in, SoarClient s, String table, String key)
      throws SoarException, NodeError {
    String records = records(table);
    switch (op) {
      case "schema" -> {
        return s.call(
            "GET", "/api/public/datatables/" + Support.enc(table) + "/schema", null, null, key);
      }
      case "query" -> {
        ObjectNode filter = Support.jsonObject(c.filter(), in, "Filter");
        Map<String, String> q =
            Support.query(
                "filter",
                filter == null ? null : filter.toString(),
                "sort",
                String.join(",", Support.texts(c.sort(), in)),
                "fields",
                String.join(",", Support.texts(c.fields(), in)),
                "search",
                Support.text(c.search(), in),
                "limit",
                String.valueOf(Support.top(c.limit(), 100, 10_000)),
                "offset",
                c.offset() == null || c.offset() < 1 ? null : String.valueOf(c.offset()));
        return s.call("GET", records, q, null, key);
      }
      case "get" -> {
        return s.call("GET", records + "/" + number(c, in), null, null, key);
      }
      case "insert" -> {
        JsonNode body = Support.json(c.records(), in, "Records");
        if (body == null || (!body.isObject() && !body.isArray())) {
          throw new NodeError("Records must be a JSON object or an array of objects");
        }
        return s.call("POST", records, null, body, key);
      }
      case "update" -> {
        ObjectNode patch = Support.jsonObject(c.update(), in, "Update");
        if (patch == null || patch.isEmpty()) {
          throw new NodeError("There is nothing to update");
        }
        return s.call(
            "PATCH",
            records + "/" + number(c, in),
            Support.query(
                "expectedVersion",
                c.expectedVersion() == null ? null : String.valueOf(c.expectedVersion())),
            patch,
            key);
      }
      default -> {
        // Deleting a record by its number twice is deleting it once: safe to send again.
        return s.call("DELETE", records + "/" + number(c, in), null, null, key, true);
      }
    }
  }

  private static long number(Config c, Message in) throws NodeError {
    String t = Support.required(c.recordNumber(), in, "record number").replace("#", "");
    try {
      return Long.parseLong(t.strip());
    } catch (NumberFormatException e) {
      throw new NodeError("Not a record number: " + t);
    }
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
        new String[] {
          c.table(), c.recordNumber(), c.filter(), c.search(), c.records(), c.update()
        }) {
      Support.checkTemplate("fields", t, problems);
    }
    if (Support.blank(c.table())) {
      problems.add(Problem.error("table", "A table is required."));
    }
    if (Support.blank(c.secret())) {
      problems.add(Problem.error("secret", "Name the secret that holds the table key."));
    } else if (!draft.secretExists(c.secret().strip())) {
      problems.add(Problem.warning("secret", "There is no secret with this name yet."));
    }
    if (List.of("get", "update", "delete").contains(op) && Support.blank(c.recordNumber())) {
      problems.add(Problem.error("recordNumber", "This operation needs a record number."));
    }
    if (op.equals("update") && Support.blank(c.update())) {
      problems.add(Problem.error("update", "Update needs the change to make."));
    }
    if (op.equals("insert") && Support.blank(c.records())) {
      problems.add(Problem.error("records", "Insert needs records."));
    }
    if (c.limit() != null && c.limit() < 1) {
      problems.add(Problem.error("limit", "Most records is at least 1."));
    }
    Support.checkResultPath(c.resultPath(), problems);
    return problems;
  }
}
