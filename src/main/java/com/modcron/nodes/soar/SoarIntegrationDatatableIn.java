package com.modcron.nodes.soar;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.NodeError;
import com.modcron.node.NodeType;
import com.modcron.node.Problem;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "soar-integration-datatable-in",
    name = "SOAR Datatable In (integration)",
    category = "soar",
    icon = "table-down",
    description =
        "Sends one message into the flow for each change to the records of a SOAR datatable:"
            + " inserted, updated, deleted or restored; or, with a view chosen, each record that"
            + " enters the view, leaves it, or changes while in it. To use it: (1) SOAR 1.4.13 or"
            + " later; (2) the SOAR integration service you already use for the other SOAR"
            + " integration nodes, with no new key; (3) in Settings › Modcron in SOAR, Datatable"
            + " changes (events) must be on for this integration (a SOAR that gains it starts with"
            + " it on); (4) choose the table, and a view if you want; no table: every table; (5)"
            + " deploy: the first deploy starts from now. The node shows Starting… and then"
            + " Listening (its log says Listening to '<table>' from now); it receives what is"
            + " changed after it shows Listening, not what came before. If another event node of the"
            + " service started a moment before, it can take up to 30 seconds to show Listening."
            + " Changes made through this"
            + " integration (by SOAR Datatable (integration) with the same key) are left out, so a"
            + " flow that writes to the table does not trigger itself: change the table in SOAR as"
            + " a person, or switch on Also changes made through this integration. When the node"
            + " starts, its alarm says in words what is off: a SOAR older than 1.4.13, Datatable"
            + " changes (events) switched off, a table or view SOAR does not know, or a key SOAR"
            + " refuses. It reads SOAR's event stream through the integration API (capability"
            + " events.datatables). The payload is {table, view, change, rawChange, record,"
            + " version, by, byDisplayName, after, before, changedAt, eventId, viaIntegration} and"
            + " the tag is datatable. byDisplayName is the name to show for by, the name at the"
            + " time the event was fetched: a person's display name, or a bot's name; null when by is"
            + " not a person or bot SOAR knows (an integration or a REST key, say). It is also null"
            + " when the SOAR server does not send it (a SOAR that sends it lists the feature"
            + " display-names under events.datatables in its capabilities). To pick out who changed it, use by, which"
            + " is unchanged. change is what happened for this node: inserted, updated, deleted or"
            + " restored, or with a view entered, left or updated (in the view before and after);"
            + " rawChange is what happened to the record. after is the whole record as SOAR shows"
            + " it (its fields, #, createdAt, createdBy, updatedAt, updatedBy), null when it was"
            + " deleted; before is the record before an update or a deletion, else null. Password"
            + " fields come masked (••••••): read them with SOAR Datatable (integration), naming"
            + " the field; this node never reads a record itself. A view is applied by SOAR when"
            + " it reads the event: a view that uses $now or $today can give a different entered"
            + " or left after an outage than it would have at the time. All SOAR event nodes"
            + " using the same service on this server share one connection to SOAR (on a SOAR"
            + " that cannot ask for every table beside a view in one poll, a node on every"
            + " table has its own), as SOAR lets one key hold only 16 at once. Each node keeps"
            + " its own place in SOAR's stream in its context and saves it after each message the"
            + " flow took, so a restart, a deploy or a disable and enable goes on where it"
            + " stopped: nothing is missed and nothing sent twice (only a reset racing a message"
            + " can send that one message again). If the flow has no room and refuses a message,"
            + " only this node waits and then goes on from that message. SOAR keeps events for a"
            + " limited time (7 days unless set otherwise there): after a longer outage the node"
            + " goes on from now, and its alarm says that changes were missed until a person"
            + " resets the node or its flow is deployed. The same if SOAR was restored from a"
            + " backup. The node has no error output: while SOAR cannot be reached (no connection,"
            + " a timeout, 429, any 5xx) it keeps trying, waiting longer each time but at most 15"
            + " minutes, with its alarm raised (a 429 just after a restart is first tried again"
            + " quietly for a minute); a refused key (401), the capability switched off (403,"
            + " named) or a table or view SOAR does not know (404, named) raise the alarm in"
            + " words. The key never appears in a message, an error or the log.")
public class SoarIntegrationDatatableIn
    implements TriggerNode<SoarIntegrationDatatableIn.Config> {

  /** The capability datatable events need. */
  static final String CAPABILITY = "events.datatables";

  /** What happens to a record, and to a record and a view. */
  static final List<String> RECORD_CHANGES = List.of("inserted", "updated", "deleted", "restored");

  static final List<String> VIEW_CHANGES = List.of("entered", "left", "updated");

  public record Config(
      @Field(
              label = "Service",
              kind = FieldKind.SERVICE,
              serviceType = "soar-integration",
              required = true,
              help = Integration.SERVICE_HELP)
          String service,
      @Field(
              label = "Table",
              kind = FieldKind.SELECT,
              optionsFrom = LiveLists.TABLES,
              optionsDependOn = {"service"},
              help =
                  "The datatable, chosen from the SOAR the service names, or typed as its id."
                      + " None chosen: every table (then no view).")
          String table,
      @Field(
              label = "View",
              kind = FieldKind.SELECT,
              optionsFrom = LiveLists.VIEWS,
              optionsDependOn = {"service", "table"},
              help =
                  "A view of the table, to be told when a record enters it, leaves it or changes"
                      + " while in it. None chosen: every change to the table's records.")
          String view,
      @Field(
              label = "Changes",
              kind = FieldKind.MULTISELECT,
              options = {"inserted", "updated", "deleted", "restored", "entered", "left"},
              help =
                  "Which changes send a message; none chosen: all. Without a view: inserted,"
                      + " updated, deleted, restored. With a view: entered, left, updated (in the"
                      + " view before and after).")
          List<String> changes,
      @Field(
              label = "Also changes made through this integration",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "On: changes made through this integration (viaIntegration true: by SOAR"
                      + " Datatable (integration) with this service's key) are sent too. Off, so"
                      + " a flow that writes to the table does not trigger itself.")
          Boolean integrationChanges) {}

  private volatile Reader reader;

  @Override
  public List<com.modcron.node.Choice> options(
      String source, Config c, com.modcron.node.FormView form) throws NodeError {
    return LiveLists.VIEWS.equals(source)
        ? LiveLists.views(form, c.service(), c.table())
        : LiveLists.tables(form, c.service());
  }

  @Override
  public void start(TriggerHost<Config> host) {
    Reader r = new Reader(host);
    reader = r;
    r.start();
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    Reader r = reader;
    reader = null;
    if (r != null) {
      r.stop();
    }
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    Support.checkService(c.service(), draft, problems);
    boolean view = !Support.blank(c.view());
    if (view && Support.blank(c.table())) {
      problems.add(Problem.error("view", "Choose a table for the view, or no view."));
    }
    List<String> allowed = view ? VIEW_CHANGES : RECORD_CHANGES;
    for (String ch : c.changes() == null ? List.<String>of() : c.changes()) {
      if (!allowed.contains(ch)) {
        problems.add(
            Problem.error(
                "changes",
                "'"
                    + ch
                    + "' does not happen "
                    + (view ? "to a view" : "without a view")
                    + ": choose from "
                    + String.join(", ", allowed)
                    + "."));
      }
    }
    return problems;
  }

  /** The {@code tables=} entry of a table and a view (blank: the table alone). */
  static String entry(String table, String view) {
    return Support.blank(view) ? table.strip() : table.strip() + ":" + view.strip();
  }

  /** The matched entry of an event that is this node's, or null. */
  static JsonNode mine(JsonNode e, String table, String view) {
    for (JsonNode m : e.path("matched")) {
      boolean viewOk =
          Support.blank(view) ? m.path("view").isNull() || m.path("view").isMissingNode()
              : view.strip().equals(m.path("view").asString(""));
      boolean tableOk = table == null || table.strip().equals(m.path("table").asString(""));
      if (viewOk && tableOk) {
        return m;
      }
    }
    return null;
  }

  // ---- one running node ----

  /** One running node: the table (and view) it follows and what goes into the flow. */
  final class Reader extends EventReader {
    private final Config config;
    private final String table;
    private final String view;

    Reader(TriggerHost<Config> host) {
      super(host);
      this.config = host.config();
      this.table = Support.blank(config.table()) ? null : config.table().strip();
      this.view = table == null || Support.blank(config.view()) ? null : config.view().strip();
    }

    @Override
    protected String serviceName() {
      return config.service();
    }

    @Override
    protected String capability() {
      return CAPABILITY;
    }

    @Override
    public String type() {
      return EventStream.RECORD;
    }

    @Override
    protected Set<String> tags() {
      return Set.of("datatable");
    }

    @Override
    protected String what() {
      return "Changes";
    }

    @Override
    protected boolean resolve() {
      entries(table == null ? null : new LinkedHashSet<>(List.of(entry(table, view))));
      return true;
    }

    @Override
    protected boolean wanted(JsonNode e) {
      if (!EventStream.RECORD.equals(e.path("type").asString(""))) {
        return false;
      }
      JsonNode m = mine(e, table, view);
      if (m == null) {
        return false;
      }
      List<String> chosen = config.changes() == null ? List.of() : config.changes();
      if (!chosen.isEmpty() && !chosen.contains(m.path("change").asString(""))) {
        return false;
      }
      return !e.path("viaIntegration").asBoolean(false)
          || Boolean.TRUE.equals(config.integrationChanges());
    }

    @Override
    protected ObjectNode payload(JsonNode e) {
      JsonNode m = mine(e, table, view);
      ObjectNode p = Json.MAPPER.createObjectNode();
      p.put("table", e.path("table").asString(""));
      if (view == null) {
        p.putNull("view");
      } else {
        p.put("view", view);
      }
      p.put("change", m == null ? e.path("change").asString("") : m.path("change").asString(""));
      p.put("rawChange", e.path("change").asString(""));
      p.set("record", copy(e, "record"));
      p.set("version", copy(e, "version"));
      p.set("by", copy(e, "by"));
      p.put("byDisplayName", textOrNull(e, "byDisplayName"));
      p.set("after", copy(e, "after"));
      p.set("before", copy(e, "before"));
      p.set("changedAt", copy(e, "at"));
      p.put("eventId", EventStream.idOf(e));
      p.put("viaIntegration", e.path("viaIntegration").asBoolean(false));
      return p;
    }

    @Override
    protected String following() {
      if (table == null) {
        return "every table";
      }
      return view == null ? "'" + table + "'" : "'" + table + "', view '" + view + "'";
    }

    @Override
    protected String shown(String entry) {
      int at = entry.indexOf(':');
      return at < 0 ? "table '" + entry + "'" : "view '" + entry.substring(at + 1) + "' of table '" + entry.substring(0, at) + "'";
    }

    @Override
    protected String unknownWords(String unknown) {
      return "SOAR has no "
          + unknown
          + " (deleted or renamed?): this node sends nothing until the table and view are chosen"
          + " again and the flow deployed.";
    }
  }
}
