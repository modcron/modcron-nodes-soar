package com.modcron.nodes.soar;

import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.NodeError;
import com.modcron.node.NodeType;
import com.modcron.node.Problem;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import com.modcron.node.Triggerable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "soar-datatable-in",
    name = "SOAR Datatable In",
    shortName = "SOAR Table In",
    category = "soar-earlier",
    icon = "table-down",
    description =
        "Watches the records a SOAR datatable key can see and sends one message into the flow for"
            + " each record that enters that view, leaves it or changes in it. SOAR has no change"
            + " feed for outside callers, so the node reads the records through the table's REST"
            + " key on an interval and compares them with what it saw last time. The payload is the"
            + " record as the key's view shows it (with # and _version) and the tag is entered or"
            + " changed; a record that left has only {\"#\": number} in the payload and the tag"
            + " left. A change counts only if a column of the view changed. In a view of more than"
            + " 500 records (read in several pages) a record that is missing counts as left only"
            + " when the next poll agrees, so a delete during a poll cannot make a record seem to"
            + " leave. What was seen is kept in the node context, so nothing is missed or repeated"
            + " across restarts. The first run sends the records already there (as entered) or"
            + " starts from now, as set. Changes the flow makes itself to the same table come back"
            + " as changes: filter them with the key's view or a Router. Throttling (429) is waited"
            + " out. Each event is saved as sent, so a poll cut short (the trigger disabled or"
            + " stopped part-way) sends nothing twice. If the view keeps changing while it is read"
            + " three times in a row, an entered or changed can come one poll late. At most 10,000"
            + " records of the view are followed (the lowest numbers): over that, the node's alarm"
            + " says so, and records past the limit are not sent as entered, changed or left."
            + SoarPoller.FAILURES_HELP
            + " Can be triggered by hand: runs one poll now, through the same path as a scheduled"
            + " poll; it takes no payload."
            + Help.OLDER_API)
public class SoarDatatableIn
    implements TriggerNode<SoarDatatableIn.Config>, Triggerable<SoarDatatableIn.Config> {

  static final List<String> EVENTS =
      List.of("all", "entered", "left", "changed", "entered-or-changed");

  /** The most records of a view that are followed. */
  static final int MAX_RECORDS = 10_000;

  static final int PAGE = 500;

  /** How often a view is read again from the start when it changed between two of its pages. */
  static final int MAX_READS = 3;

  public record Config(
      @Field(
              label = "Service",
              kind = FieldKind.SERVICE,
              serviceType = "soar",
              required = true,
              help = Help.SERVICE)
          String service,
      @Field(
              label = "Table",
              kind = FieldKind.TEXT,
              required = true,
              help = "The table's id, as SOAR shows it. REST must be enabled on the table.")
          String table,
      @Field(
              label = "Table key",
              kind = FieldKind.SECRET,
              required = true,
              help =
                  "The name of the secret that holds the table's REST key. A human creates it in"
                      + " SOAR for one view of the table: the key sees only that view's records and"
                      + " columns, which decides what this trigger watches.")
          String secret,
      @Field(
              label = "Events",
              kind = FieldKind.SELECT,
              options = {"all", "entered", "left", "changed", "entered-or-changed"},
              defaultValue = "\"all\"",
              help = "Which events send a message: entered, left, changed, or a mix.")
          String events,
      @Field(
              label = "Poll every (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "60",
              help = "How often to read the view. At least 5.")
          Integer intervalSeconds,
      @Field(
              label = "First run",
              kind = FieldKind.SELECT,
              options = {"from-now", "emit-existing"},
              defaultValue = "\"from-now\"",
              help =
                  "What to do the first time: from-now sends nothing for the records already in"
                      + " the view; emit-existing sends all of them as entered.")
          String firstRun) {}

  private SoarPoller poller;

  /** Set by {@code stop}: a poll under way ends at its next step. */
  private volatile boolean stopped;

  @Override
  public void start(TriggerHost<Config> host) {
    Config c = host.config();
    stopped = false;
    poller =
        new SoarPoller(
            host,
            c.service(),
            c.intervalSeconds(),
            () -> SoarClients.credentials(host, c.service(), c.secret(), "table key"),
            client -> poll(host, c, client));
    poller.start();
  }

  /** One poll now, as a scheduled one; see {@link SoarPoller#pollByHand}. */
  @Override
  public void trigger(TriggerHost<Config> host, JsonNode payload) throws NodeError {
    SoarPoller p = poller;
    if (p == null) {
      throw new NodeError("This trigger is not polling");
    }
    p.pollByHand(payload);
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    stopped = true;
    if (poller != null) {
      poller.stop();
      poller = null;
    }
  }

  static final String STATE_KEY = "seen";

  /**
   * The events of a poll still to send, written once before the first is sent ({@code id}, {@code
   * events}: [{tag, payload}]); {@link #SENT_KEY} counts the ones sent, after each. The saved place
   * names the outbox by its id, so an outbox left by a stop between the two writes is ignored and
   * the same events are found again.
   */
  static final String OUTBOX_KEY = "seen.outbox";

  static final String SENT_KEY = "seen.sent";

  private void poll(TriggerHost<Config> host, Config c, SoarClient client)
      throws SoarException, NodeError {
    String table = c.table().strip();
    String key = SoarClients.secret(host, c.secret(), "table key");
    String path = SoarDatatable.records(table);
    String sig = table;
    Context context = host.context(Context.Level.NODE);
    // Events of an earlier poll that were not all sent (it was disabled or stopped part-way) go
    // first, from where it stopped, so nothing is sent twice.
    sendOutbox(host, context);
    JsonNode saved = context.get(STATE_KEY);
    boolean first = saved == null || !sig.equals(saved.path("view").asString(""));

    boolean manyPages = false;
    boolean capped = false;
    int viewTotal = 0;
    Map<String, ObjectNode> rows = new LinkedHashMap<>();
    for (int pass = 1; pass <= MAX_READS; pass++) {
      rows.clear();
      int total = -1;
      boolean moved = false;
      int offset = 0;
      int pages = 0;
      while (rows.size() < MAX_RECORDS) {
        checkNotStopped();
        JsonNode page =
            client.call(
                "GET",
                path,
                Support.query(
                    "limit", String.valueOf(PAGE), "offset", String.valueOf(offset), "sort", "#"),
                null,
                key);
        String lacks = OddAnswer.missing(page, "rows", false);
        if (lacks != null) {
          // Never read as an empty view: every record would seem to leave, and enter again after.
          throw new OddAnswer("the table's records", page.isEmpty() ? "nothing" : lacks, null);
        }
        JsonNode list = page.path("rows");
        if (list.isEmpty()) {
          break;
        }
        pages++;
        int now = page.path("total").asInt(0);
        if (total >= 0 && now != total) {
          moved =
              true; // a record was added or deleted between two pages: the pages overlap or skip
        }
        total = now;
        for (JsonNode r : list) {
          if (r.isObject() && r.has("#")) {
            // A record read twice (an insert moved it to the next page) counts once.
            rows.put(r.path("#").asString(String.valueOf(r.path("#").asLong())), (ObjectNode) r);
          }
        }
        offset += list.size();
        if (offset >= total) {
          break;
        }
      }
      manyPages = pages > 1;
      viewTotal = Math.max(total, rows.size());
      capped = rows.size() >= MAX_RECORDS && total > rows.size();
      if (!moved) {
        break;
      }
    }

    ObjectNode seen = Support.F.objectNode();
    List<Object[]> events = new ArrayList<>(); // {event, payload}
    ObjectNode before = first ? Support.F.objectNode() : (ObjectNode) saved.path("seen");
    Set<String> pending = new HashSet<>();
    if (!first) {
      saved.path("pending").forEach(n -> pending.add(n.asString("")));
    }
    for (var e : rows.entrySet()) {
      String n = e.getKey();
      ObjectNode r = e.getValue();
      String signature = signature(r);
      seen.put(n, signature);
      JsonNode old = before.get(n);
      if (old == null) {
        events.add(new Object[] {"entered", r});
      } else if (!old.asString("").equals(signature)) {
        events.add(new Object[] {"changed", r});
      }
    }
    ArrayNode stillMissing = Support.F.arrayNode();
    // Over the limit, the view is read sorted by #, up to the last # read: a record after it is
    // not followed, so it neither enters nor leaves.
    long lastRead = -1;
    for (String n : rows.keySet()) {
      lastRead = Math.max(lastRead, parse(n));
    }
    if (capped) {
      SoarPoller p = poller;
      String text =
          host.node().name()
              + " follows only the first "
              + MAX_RECORDS
              + " records of the view, which has "
              + viewTotal
              + ": records after #"
              + lastRead
              + " are not sent as entered, changed or left. Narrow the key's view.";
      if (p != null) {
        p.alarmFromThisPoll(text);
      } else {
        host.alarm(text);
        host.log().warn(text);
      }
    }
    for (var e : before.properties()) {
      if (!seen.has(e.getKey())) {
        if (capped && parse(e.getKey()) > lastRead) {
          continue; // beyond the limit now: no longer followed, not "left"
        }
        if (manyPages && !pending.contains(e.getKey())) {
          // A view read in several pages can lose a record to a delete between two pages: say it
          // left only when the next poll agrees. Until then it stays as it was.
          seen.set(e.getKey(), e.getValue());
          stillMissing.add(e.getKey());
          continue;
        }
        ObjectNode gone = Support.F.objectNode();
        gone.put("#", Long.parseLong(e.getKey()));
        events.add(new Object[] {"left", gone});
      }
    }

    if (first && !"emit-existing".equals(c.firstRun())) {
      events.clear();
    }
    String wanted = Support.blank(c.events()) ? "all" : c.events();
    ArrayNode outbox = Support.F.arrayNode();
    for (Object[] e : events) {
      String event = (String) e[0];
      boolean send =
          switch (wanted) {
            case "entered", "left", "changed" -> wanted.equals(event);
            case "entered-or-changed" -> !event.equals("left");
            default -> true;
          };
      if (send) {
        ObjectNode o = outbox.addObject();
        o.put("tag", event);
        o.set("payload", (JsonNode) e[1]);
      }
    }
    ObjectNode state = Support.F.objectNode();
    state.put("view", sig);
    state.set("seen", seen);
    if (!stillMissing.isEmpty()) {
      state.set("pending", stillMissing);
    }
    String id = null;
    if (!outbox.isEmpty()) {
      // The events are written once, before the new place, and sent after it, one by one with
      // the count saved after each: a poll cut short sends nothing twice.
      id = java.util.UUID.randomUUID().toString();
      ObjectNode box = Support.F.objectNode();
      box.put("id", id);
      box.set("events", outbox);
      context.set(OUTBOX_KEY, box);
      state.put("outbox", id);
    }
    // The saved place can be hundreds of kilobytes: write it only when it changed.
    if (!state.equals(saved)) {
      context.set(STATE_KEY, state);
    }
    if (id != null) {
      sendOutbox(host, context);
    }
  }

  /** Between two steps of a poll: ends it if the trigger has been stopped. */
  private void checkNotStopped() {
    if (stopped) {
      throw new SoarPoller.Stopped();
    }
  }

  /** Sends what is left in the outbox of the saved place, saving the count after each. */
  private void sendOutbox(TriggerHost<Config> host, Context context) {
    JsonNode box = context.get(OUTBOX_KEY);
    if (box == null) {
      return;
    }
    JsonNode state = context.get(STATE_KEY);
    String id = box.path("id").asString("");
    if (state == null || !id.equals(state.path("outbox").asString(""))) {
      // Written by a poll that stopped before it saved its place: that poll finds them again.
      context.delete(OUTBOX_KEY);
      context.delete(SENT_KEY);
      return;
    }
    JsonNode sent = context.get(SENT_KEY);
    int done =
        sent != null && id.equals(sent.path("id").asString("")) ? sent.path("done").asInt() : 0;
    if (id.equals(countedId)) {
      done = Math.max(done, countedDone); // a count the context refused, kept in memory
    }
    JsonNode events = box.path("events");
    boolean unsaved = false;
    for (int i = done; i < events.size(); i++) {
      checkNotStopped(); // the count is saved: the next start carries on from here
      JsonNode e = events.get(i);
      host.emit(
          "out", host.newMessage(e.path("payload")).withTags(Set.of(e.path("tag").asString())));
      countedId = id;
      countedDone = i + 1;
      ObjectNode count = Support.F.objectNode();
      count.put("id", id);
      count.put("done", i + 1);
      try {
        context.set(SENT_KEY, count);
      } catch (ContextFull full) {
        // The event is sent and counted in memory: sending the rest goes on, never blocked by a
        // full context. Only a stop part-way, with the context still full, would send it again.
        unsaved = true;
      }
    }
    context.delete(OUTBOX_KEY);
    context.delete(SENT_KEY);
    countedId = null;
    if (unsaved) {
      String text =
          "Context is full: the count of events sent could not be saved. All events were sent"
              + " and the place has moved; if the trigger had stopped part-way, the events not"
              + " counted would have been sent again. Free room in the context or raise"
              + " modcron.context.memory.";
      SoarPoller p = poller;
      if (p != null) {
        p.alarmFromThisPoll(text);
      } else {
        host.log().warn(text);
      }
    }
  }

  /** The outbox whose sent count the context refused, and the count: in memory only. */
  private String countedId;

  private int countedDone;

  private static long parse(String n) {
    try {
      return Long.parseLong(n);
    } catch (NumberFormatException e) {
      return Long.MAX_VALUE;
    }
  }

  /** A short fingerprint of what a row shows, apart from its version. */
  static String signature(ObjectNode row) {
    ObjectNode copy = row.deepCopy();
    copy.remove("_version");
    try {
      byte[] d =
          MessageDigest.getInstance("SHA-256")
              .digest(copy.toString().getBytes(StandardCharsets.UTF_8));
      return HexFormat.of().formatHex(d, 0, 8);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    Support.checkService(c.service(), draft, problems);
    if (Support.blank(c.table())) {
      problems.add(Problem.error("table", "A table is required."));
    }
    if (Support.blank(c.secret())) {
      problems.add(Problem.error("secret", "Name the secret that holds the table key."));
    } else if (!draft.secretExists(c.secret().strip())) {
      problems.add(Problem.warning("secret", "There is no secret with this name yet."));
    }
    if (c.events() != null && !EVENTS.contains(c.events())) {
      problems.add(Problem.error("events", "Choose which events to send."));
    }
    if (c.intervalSeconds() != null && c.intervalSeconds() < SoarPoller.MIN_INTERVAL_SECONDS) {
      problems.add(Problem.error("intervalSeconds", "The shortest interval is 5 seconds."));
    }
    if (c.firstRun() != null && !List.of("from-now", "emit-existing").contains(c.firstRun())) {
      problems.add(Problem.error("firstRun", "Choose from-now or emit-existing."));
    }
    return problems;
  }
}
