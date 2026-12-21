package com.modcron.nodes.soar;

import com.modcron.kit.KitAnswer;
import com.modcron.kit.KitHttp;
import com.modcron.kit.KitRequest;
import com.modcron.kit.Why;
import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.NodeError;
import com.modcron.node.NodeType;
import com.modcron.node.Overloaded;
import com.modcron.node.Problem;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "soar-group-in",
    name = "SOAR Group In",
    category = "soar",
    icon = "message-down",
    description =
        "Sends one message into the flow for each message posted in the chosen SOAR groups (chat,"
            + " announce and log groups; never direct messages), or in every group. To use it:"
            + " (1) SOAR 1.4.13 or later; (2) the SOAR integration service you already use for"
            + " SOAR Group and SOAR Bot (integration), with no new key; (3) in Settings › Modcron"
            + " in SOAR, Group messages (events) must be on for this integration (a SOAR that"
            + " gains it starts with it on); (4) choose the groups, or none for every group; (5)"
            + " deploy: the first deploy starts from now, so only messages posted after it come"
            + " (the node log says Listening to '<group>' from now). Posts made through this"
            + " integration (by SOAR Group or SOAR Bot (integration) with the same key) are left"
            + " out, so a test post from a Modcron flow sends nothing: post in SOAR as a person,"
            + " or switch on Also posts made through this integration. When the node starts, its alarm says in"
            + " words what is off: a SOAR older than 1.4.13, Group messages (events) switched off,"
            + " a group SOAR does not know, or a key SOAR refuses. It reads SOAR's event stream through the integration"
            + " API (capability events.group-messages). The payload is {group,"
            + " groupId, sender, senderKind, text, attachments, messageId, seq, replyTo, sentAt,"
            + " eventId, viaIntegration} and the tag is group. Attachments come by reference:"
            + " {name, mimeType, size, fileId, url}; SOAR Action's instance.file downloads one by"
            + " its fileId. An attachment whose address is not on the service's SOAR is listed"
            + " without it, with refused in words, and is never fetched. Posts this integration"
            + " made itself (through SOAR Group or SOAR Bot (integration)) are left out unless"
            + " Also posts made through this integration is on, so a flow that answers does not"
            + " trigger itself. The messages SOAR itself posts in a group (a rename, members"
            + " added) are left out unless Also SOAR's own messages is on. Groups are kept by their id, so a"
            + " renamed group stays chosen. All SOAR Group In nodes using the same service on"
            + " this server share one connection to SOAR, as SOAR lets one key hold only 16 at"
            + " once. Each node keeps its own place in SOAR's stream in its context and saves it"
            + " after each message the flow took, so a restart, a deploy or a disable and enable"
            + " goes on where it stopped: nothing is missed and nothing sent twice (only a reset"
            + " racing a message can send that one message again). A new node starts from now."
            + " If the flow has no room and refuses a message, only this node waits and then"
            + " goes on from that message; the other nodes on the service go on. SOAR keeps"
            + " events for a limited time (7 days unless set otherwise there): after a longer"
            + " outage the node goes on from now, and its alarm says that events were missed"
            + " until a person resets the node or its flow is deployed. The same if SOAR was"
            + " restored from a backup. The node has no error output: while SOAR"
            + " cannot be reached (no connection, a timeout, 429, any 5xx) it keeps trying,"
            + " waiting longer each time but at most 15 minutes, with its alarm raised (a 429 just"
            + " after a restart is first tried again quietly for a minute); a refused"
            + " key (401), the capability switched off (403, named) or a group SOAR does not know"
            + " (404, named: it is left out, the other groups go on) raise the alarm in words."
            + " The key never appears in a message, an error or the log.")
public class SoarGroupIn implements TriggerNode<SoarGroupIn.Config> {

  /** The first SOAR with the event stream. */
  static final String FIRST_VERSION = "1.4.13";

  /** The node context keys: the place in SOAR's stream, and the groups' ids resolved at start. */
  static final String PLACE_KEY = "streamPosition";

  static final String GROUPS_KEY = "groupIds";
  static final String NAMES_KEY = "groupNames";

  /** The version of the saved place's shape. */
  static final int PLACE_VERSION = 1;

  /** Pages a node holds that it has not handed over yet; when full it steps out. */
  static final int QUEUE = 4;

  /** How long a node waits after the flow refused a message: from 5 s, doubling, at most 60 s. */
  static final Duration BUSY_FIRST = Duration.ofSeconds(5);

  static final Duration BUSY_MAX = Duration.ofSeconds(60);

  /** How long a stop waits for a message handed over to be saved, then for the node's thread. */
  static final Duration STOP_WAIT = Duration.ofSeconds(5);

  /** Tests only: when set, every wait of this node type is this long instead. */
  static volatile Duration testWait;

  static final String NEWER =
      "This flow was last run by a newer SOAR plugin: update the plugin, or reset the node to"
          + " start from now.";

  static final String HOW_TO_CLEAR = " Reset the node or deploy its flow to clear this alarm.";

  public record Config(
      @Field(
              label = "Service",
              kind = FieldKind.SERVICE,
              serviceType = "soar-integration",
              required = true,
              help = Integration.SERVICE_HELP)
          String service,
      @Field(
              label = "Groups",
              kind = FieldKind.MULTISELECT,
              optionsFrom = LiveLists.GROUP_IDS,
              optionsDependOn = {"service"},
              help =
                  "The groups to follow (chat, announce or log groups), chosen from the SOAR the"
                      + " service names. None chosen: every group. Each is kept by its id,"
                      + " so a renamed group stays chosen. A name typed in (as SOAR shows it, or a"
                      + " former name) is looked up once when the node starts.")
          List<String> groups,
      @Field(
              label = "Also posts made through this integration",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "On: posts made through this integration (viaIntegration true: sent by SOAR"
                      + " Group or SOAR Bot (integration) with this service's key) are sent too."
                      + " Off, so a flow that answers does not trigger itself. To try the node"
                      + " with a post from Modcron, switch this on, or post in SOAR as a person.")
          Boolean integrationPosts,
      @Field(
              label = "Also SOAR's own messages (such as a rename)",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "On: the messages SOAR itself posts in a group (senderKind system: a rename,"
                      + " members added or removed) are sent too. Off: they are left out.")
          Boolean soarMessages) {}


  private volatile Reader reader;

  @Override
  public List<com.modcron.node.Choice> options(
      String source, Config c, com.modcron.node.FormView form) throws NodeError {
    return LiveLists.groupIds(form, c.service());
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
    return problems;
  }

  // ---- the saved place ----

  /** What a saved place says when it is read at start. */
  enum Saved {
    /** No place yet: start from now. */
    NONE,
    /** A place on this SOAR. */
    HERE,
    /** A place on another SOAR address: it means nothing here, start from now. */
    OTHER_SOAR,
    /** Written by a newer plugin: refuse to guess. */
    NEWER
  }

  /** A saved place read: what it is, and the position when it is {@link Saved#HERE}. */
  record Read(Saved what, EventStream.Position position) {}

  /** Reads the saved place for the SOAR at {@code soar} (the integration API's base address). */
  static Read read(JsonNode saved, String soar) {
    if (saved == null || !saved.isObject()) {
      return new Read(Saved.NONE, EventStream.Position.FRESH);
    }
    int v = saved.path("v").asInt(0);
    if (v > PLACE_VERSION) {
      return new Read(Saved.NEWER, EventStream.Position.FRESH);
    }
    if (!soar.equals(saved.path("soar").asString(""))) {
      return new Read(Saved.OTHER_SOAR, EventStream.Position.FRESH);
    }
    JsonNode after = saved.get("after");
    if (after == null || after.isNull()) {
      return new Read(Saved.NONE, EventStream.Position.FRESH);
    }
    JsonNode last = saved.get("lastId");
    Long lastId = last != null && last.canConvertToLong() ? last.asLong() : null;
    return new Read(Saved.HERE, new EventStream.Position(after.deepCopy(), lastId));
  }

  /** The saved place's shape, version {@value #PLACE_VERSION}. */
  static ObjectNode place(String soar, EventStream.Position p) {
    ObjectNode o = Json.MAPPER.createObjectNode();
    o.put("v", PLACE_VERSION);
    o.put("soar", soar);
    o.set("after", p.after());
    if (p.lastId() == null) {
      o.putNull("lastId");
    } else {
      o.put("lastId", p.lastId());
    }
    return o;
  }

  /** Whether SOAR's version is older than the first with events; false when it cannot be read. */
  static boolean older(String version, String than) {
    int[] a = parts(version);
    int[] b = parts(than);
    if (a == null || b == null) {
      return false;
    }
    for (int i = 0; i < 3; i++) {
      if (a[i] != b[i]) {
        return a[i] < b[i];
      }
    }
    return false;
  }

  private static int[] parts(String v) {
    if (v == null) {
      return null;
    }
    java.util.regex.Matcher m =
        java.util.regex.Pattern.compile("^v?(\\d+)\\.(\\d+)(?:\\.(\\d+))?").matcher(v.strip());
    if (!m.find()) {
      return null;
    }
    return new int[] {
      Integer.parseInt(m.group(1)),
      Integer.parseInt(m.group(2)),
      m.group(3) == null ? 0 : Integer.parseInt(m.group(3))
    };
  }

  /**
   * An attachment as the payload lists it: by reference, with the file's id. Its address must be on
   * the service's SOAR, under its files ({@link SoarClient#checkAddress(String, String)}): else it
   * is listed without the address, with {@code refused} in words, so nothing ever fetches it with
   * the key.
   */
  static ObjectNode attachment(JsonNode a, String soar) {
    ObjectNode o = Json.MAPPER.createObjectNode();
    o.set("name", a.path("name").isMissingNode() ? null : a.get("name"));
    o.set("mimeType", a.path("mimeType").isMissingNode() ? null : a.get("mimeType"));
    o.set("size", a.path("size").isMissingNode() ? null : a.get("size"));
    String url = a.path("url").asString("");
    String files = soar + "/files";
    try {
      SoarClient.checkAddress(files, url);
      String rest =
          java.net.URI.create(url)
              .getRawPath()
              .substring(java.net.URI.create(files).getRawPath().length());
      String id = rest.startsWith("/") ? rest.substring(1) : rest;
      if (id.isEmpty() || id.contains("/")) {
        o.put("refused", "Not fetched, as its address is not a file of this service's SOAR");
      } else {
        o.put("fileId", java.net.URLDecoder.decode(id, java.nio.charset.StandardCharsets.UTF_8));
        o.put("url", url);
      }
    } catch (NodeError | IllegalArgumentException e) {
      o.put("refused", refusedWords(url, files));
    }
    return o;
  }

  /**
   * Why an attachment's address is not fetched, as a finished sentence without a full stop: its
   * scheme, host and port only, as the path may hold a secret.
   */
  static String refusedWords(String url, String files) {
    try {
      java.net.URI u = new java.net.URI(url);
      String here = SoarClient.origin(java.net.URI.create(files));
      if (u.getHost() != null && !SoarClient.origin(u).equals(here)) {
        return "Not fetched, as its address is on "
            + SoarClient.origin(u)
            + ", not on this service's SOAR ("
            + here
            + "), and fetching it would send the integration key there";
      }
    } catch (java.net.URISyntaxException notAddress) {
      // said below
    }
    return "Not fetched, as its address is not a file of this service's SOAR";
  }

  // ---- one running node ----

  /** One running node: its place, its queue of pages and the thread that hands them over. */
  final class Reader implements EventStream.Member {
    private final TriggerHost<Config> host;
    private final Config config;
    private final CountDownLatch stopping = new CountDownLatch(1);
    private final BlockingQueue<EventStream.Page> queue = new ArrayBlockingQueue<>(QUEUE);
    private volatile boolean stopped;
    private Thread worker;
    private SoarIntegrationService service;
    private String soar;
    private EventStream stream;

    // Under `this`: the place saved (or in memory, when the context refused it), the place once
    // what is queued is handed over, whether it takes pages, and its groups.
    private EventStream.Position saved;
    private EventStream.Position planned;
    private boolean ready;
    private Set<String> groups;
    private final Set<String> unknown = new TreeSet<>();

    // The alarm: one that stays until a reset or deploy (missed events, unknown groups, a full
    // context), and the trouble of the last poll.
    private String gapWords;
    private boolean hasUnknown;
    private int epoch;
    private String troubleWords;
    private String contextWords;
    private boolean outage;
    private Duration busyWait = BUSY_FIRST;

    /** Group ids to their names, as last seen (for the log and the payload of a rename). */
    private final Map<String, String> names = new LinkedHashMap<>();

    Reader(TriggerHost<Config> host) {
      this.host = host;
      this.config = host.config();
    }

    void start() {
      try {
        service = Integration.service(host, config.service());
      } catch (NodeError e) {
        host.log().warn(Why.of(e));
        host.alarm(e.getMessage());
        return;
      }
      soar = Integration.base(service.url());
      Context ctx = host.context(Context.Level.NODE);
      Read r = read(ctx.get(PLACE_KEY), soar);
      switch (r.what()) {
        case NEWER -> {
          host.log().warn(NEWER);
          host.alarm(NEWER);
          return;
        }
        case OTHER_SOAR ->
            host.log()
                .info(
                    "Where this node stopped reading is on another SOAR address: it starts from now on "
                        + Integration.base(service.url()).replace(Integration.API, ""));
        default -> {}
      }
      synchronized (this) {
        saved = r.position();
        planned = saved;
      }
      JsonNode n = ctx.get(NAMES_KEY);
      if (n != null) {
        n.properties().forEach(e -> names.put(e.getKey(), e.getValue().asString("")));
      }
      worker = Thread.ofVirtual().name("soar-group-in").start(this::run);
    }

    void stop() {
      stopped = true;
      stopping.countDown();
      EventStream s = stream;
      if (s != null) {
        s.leave(this);
      }
      Thread t = worker;
      if (t != null && t != Thread.currentThread()) {
        // A message handed over is saved before the node stops (what stop saves still counts),
        // so a restart does not send it again; a hand-over that waits for room is ended.
        try {
          if (handing) {
            t.join(STOP_WAIT.toMillis());
          }
          t.interrupt();
          t.join(STOP_WAIT.toMillis());
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      // The place again, from stop itself: the engine may refuse a change from the node's own
      // thread once the node is being replaced, but what stop saves counts.
      EventStream.Position last;
      synchronized (this) {
        last = saved;
      }
      if (soar != null && last != null && !last.fresh()) {
        try {
          host.context(Context.Level.NODE).set(PLACE_KEY, place(soar, last));
        } catch (ContextFull | TriggerDisabled e) {
          // kept as it was: at least once across this stop
        }
      }
    }

    /** True from just before an emit until its place is saved. */
    private volatile boolean handing;

    private void run() {
      try {
        if (!check()) {
          return;
        }
        while (!stopped && !resolve()) {
          pause(Duration.ofSeconds(30));
        }
        synchronized (this) {
          ready = groups == null || !groups.isEmpty();
        }
        if (stopped) {
          return;
        }
        stream = EventStream.join(service, this);
        if (stopped) {
          stream.leave(this);
          return;
        }
        while (!stopped) {
          EventStream.Page p = queue.poll(1, TimeUnit.SECONDS);
          if (p != null) {
            hand(p);
          } else {
            stepBackIn();
          }
        }
      } catch (InterruptedException | Stopped e) {
        // stopping
      } catch (TriggerDisabled e) {
        // a replaced instance: the new one goes on from the saved place
      }
    }

    /** After the queue overflowed: once it is empty, it steps back in from where it is. */
    private void stepBackIn() {
      boolean nudge = false;
      synchronized (this) {
        if (!ready && queue.isEmpty() && (groups == null || !groups.isEmpty()) && !holding) {
          planned = saved;
          ready = true;
          nudge = true;
        }
      }
      if (nudge && stream != null) {
        stream.nudge(this);
      }
    }

    private boolean holding;

    /** The start check: SOAR's version and capabilities. False when the node cannot run. */
    private boolean check() {
      // SOAR's age first (from the answer every node of the service shares), so a SOAR from
      // before events is never told it has switched the capability off.
      JsonNode caps;
      try {
        caps = Integration.Shared.capabilities(host, service);
      } catch (NodeError | Overloaded e) {
        caps = null;
      }
      if (caps != null) {
        String version = caps.path("serverVersion").asString("");
        boolean listed = false;
        for (JsonNode cap : caps.path("capabilities")) {
          listed |= EventStream.CAPABILITY.equals(cap.path("id").asString(""));
        }
        // A SOAR that lists the capability has events, whatever its version says (a build before
        // the release). One that says which capabilities are switched off (`disabled`) and names
        // it in neither list is too old; without that list, one older than the first with events.
        boolean switchedOff = false;
        for (JsonNode d : caps.path("disabled")) {
          switchedOff |= EventStream.CAPABILITY.equals(d.asString(""));
        }
        boolean tooOld =
            caps.path("disabled").isArray()
                ? !listed && !switchedOff
                : !listed && older(version, FIRST_VERSION);
        if (tooOld) {
          String words =
              "This SOAR (" + version + ") has no events: it needs " + FIRST_VERSION + " or later";
          host.log().warn(words);
          host.alarm(words);
          return false;
        }
      }
      Integration.check(host, config.service(), Set.of(EventStream.CAPABILITY));
      return true; // anything else wrong, the poll says
    }

    /**
     * The groups' ids: the chosen values that are ids stay; a name (typed in, or saved before SOAR
     * gave ids; a former name too) is looked up once in SOAR's list of groups and the id kept in
     * the node context, so the config is never rewritten. True when every value has an id or is
     * unknown to SOAR (then left out, with the alarm); false when SOAR could not be asked.
     */
    private boolean resolve() throws InterruptedException {
      List<String> chosen = new ArrayList<>();
      for (String g : config.groups() == null ? List.<String>of() : config.groups()) {
        if (g != null && !g.isBlank()) {
          String s = g.strip();
          chosen.add(s.startsWith("#") ? s.substring(1) : s);
        }
      }
      if (chosen.isEmpty()) {
        synchronized (this) {
          groups = null;
        }
        return true;
      }
      Context ctx = host.context(Context.Level.NODE);
      JsonNode kept = ctx.get(GROUPS_KEY);
      Map<String, String> ids = new LinkedHashMap<>();
      List<String> open = new ArrayList<>();
      for (String g : chosen) {
        String id = kept == null ? null : kept.path(g).asString(null);
        if (id != null) {
          ids.put(g, id);
        } else {
          open.add(g);
        }
      }
      List<String> missing = new ArrayList<>();
      boolean unnamed = false;
      for (String id : ids.values()) {
        unnamed |= !names.containsKey(id);
      }
      if (open.isEmpty() && unnamed) {
        // Chosen by id (from the live list): the names only for the node's words, best effort.
        try {
          JsonNode list = groupList();
          for (JsonNode g : list.path("groups")) {
            String id = g.path("id").asString("");
            if (ids.containsValue(id)) {
              names.put(id, g.path("name").asString(""));
            }
          }
        } catch (NodeError | Overloaded e) {
          // the ids then
        }
      }
      if (!open.isEmpty()) {
        JsonNode list;
        try {
          list = groupList();
        } catch (NodeError e) {
          trouble("Looking up the groups failed: " + Why.of(e).replace(service.key().strip(), "*****"), false);
          return false;
        }
        for (String g : open) {
          String id = idOf(list, g);
          if (id == null) {
            missing.add(g);
          } else {
            ids.put(g, id);
          }
        }
        ObjectNode keep = Json.MAPPER.createObjectNode();
        ids.forEach(keep::put);
        ObjectNode shown = Json.MAPPER.createObjectNode();
        names.forEach(shown::put);
        try {
          ctx.set(GROUPS_KEY, keep);
          ctx.set(NAMES_KEY, shown);
        } catch (ContextFull e) {
          // looked up again at the next start
        }
      }
      synchronized (this) {
        groups = new LinkedHashSet<>(ids.values());
      }
      if (!missing.isEmpty()) {
        synchronized (this) {
          unknown.addAll(missing);
          hasUnknown = true;
        }
        host.log().warn(unknownWords());
        showAlarm();
      }
      return true;
    }

    private JsonNode groupList() throws NodeError {
      try (KitHttp http =
              KitHttp.of(host, soar, com.modcron.node.TlsTrust.VERIFIED)
                  .waits(this::pause)
                  .service(Integration.SOAR)
                  .timeout(Duration.ofSeconds(30))
                  .maxTries(3)
                  .secret(service.key().strip())
                  .secretHeader("Authorization", "Bearer " + service.key().strip())
                  .header("Accept", "application/json")
                  .errorWords(Integration::words)
                  .build();
          KitAnswer a = http.send(KitRequest.get("/groups"))) {
        return Integration.json(a);
      } catch (IllegalArgumentException e) {
        throw new NodeError("The SOAR address is not usable: " + Why.of(e));
      }
    }

    /** A group's id by its id, name or a former name; null if SOAR has no such group. */
    private String idOf(JsonNode list, String value) {
      for (JsonNode g : list.path("groups")) {
        if (value.equals(g.path("id").asString(""))) {
          names.put(value, g.path("name").asString(""));
          return value;
        }
      }
      for (JsonNode g : list.path("groups")) {
        if (value.equals(g.path("name").asString(""))) {
          names.put(g.path("id").asString(""), value);
          return g.path("id").asString(null);
        }
      }
      for (JsonNode g : list.path("groups")) {
        for (JsonNode f : g.path("formerNames")) {
          if (value.equals(f.asString(""))) {
            names.put(g.path("id").asString(""), g.path("name").asString(""));
            return g.path("id").asString(null);
          }
        }
      }
      return null;
    }

    private String unknownWords() {
      return "SOAR has no group "
          + String.join(", ", unknown)
          + " (deleted?): this node leaves it out and follows the others. Choose the groups"
          + " again and deploy the flow.";
    }

    /** Waits; a stop ends it at once. */
    private void pause(Duration d) throws InterruptedException {
      Duration w = testWait != null ? testWait : d;
      if (stopped || stopping.await(w.toMillis(), TimeUnit.MILLISECONDS)) {
        throw new InterruptedException("The node is stopping");
      }
    }

    /** Thrown when the node stops part-way through a page. */
    private static final class Stopped extends RuntimeException {
      private static final long serialVersionUID = 1L;

      Stopped() {
        super(null, null, false, false);
      }
    }

    // ---- handing a page over ----

    private void hand(EventStream.Page page) throws InterruptedException {
      EventStream.Position start;
      int mine;
      synchronized (this) {
        start = saved;
        mine = epoch;
      }
      EventStream.Position at = start;
      for (JsonNode e : page.events()) {
        if (stopped) {
          throw new Stopped();
        }
        if (!at.takes(e)) {
          continue;
        }
        long id = EventStream.idOf(e);
        if (at.lastId() == null && page.from().equals(at.after())) {
          // Polled from its own cursor: everything before this event is behind it. Its place now
          // has an id, so the shared poll can order it against the others.
          at = new EventStream.Position(at.after(), id - 1);
        }
        synchronized (this) {
          if (epoch != mine) {
            return; // SOAR refused the place meanwhile (409): this page is from before
          }
        }
        if (wanted(e)) {
          handing = true;
          try {
            host.emit("out", host.newMessage(payload(e)).withTags(Set.of("group")));
          } catch (Overloaded busy) {
            handing = false;
            if (start.lastId() == null && at.lastId() != null) {
              save(mine, at);
            }
            busy(busy);
            return;
          }
          at = new EventStream.Position(at.after(), id);
          try {
            if (!save(mine, at)) {
              return; // SOAR refused the place meanwhile (409): its new place stays
            }
          } finally {
            handing = false;
          }
        } else {
          at = new EventStream.Position(at.after(), id);
        }
      }
      if (save(mine, start.after(page))) {
        synchronized (this) {
          busyWait = BUSY_FIRST;
        }
      }
    }

    /** Whether an event goes into the flow; a rename note refreshes the group's name either way. */
    private boolean wanted(JsonNode e) {
      if (!EventStream.TYPE.equals(e.path("type").asString(EventStream.TYPE))) {
        return false;
      }
      String groupId = e.path("groupId").asString("");
      String name = e.path("group").asString("");
      boolean system = "system".equals(e.path("senderKind").asString(""));
      if (!groupId.isEmpty() && !name.isEmpty() && !name.equals(names.get(groupId))) {
        names.put(groupId, name);
        ObjectNode n = Json.MAPPER.createObjectNode();
        names.forEach(n::put);
        try {
          host.context(Context.Level.NODE).set(NAMES_KEY, n);
        } catch (ContextFull full) {
          // kept in memory; the next one tries again
        }
      }
      Set<String> mine;
      synchronized (this) {
        mine = groups;
      }
      if (mine != null && !mine.contains(groupId)) {
        return false;
      }
      if (system && !Boolean.TRUE.equals(config.soarMessages())) {
        return false;
      }
      if (e.path("viaIntegration").asBoolean(false) && !Boolean.TRUE.equals(config.integrationPosts())) {
        return false;
      }
      return true;
    }

    /** The payload of one group message: a fixed shape, whatever SOAR adds later. */
    private ObjectNode payload(JsonNode e) {
      ObjectNode p = Json.MAPPER.createObjectNode();
      p.put("group", e.path("group").asString(""));
      p.put("groupId", e.path("groupId").asString(""));
      p.put("sender", e.path("sender").asString(""));
      p.put("senderKind", e.path("senderKind").asString(""));
      p.put("text", e.path("text").asString(""));
      ArrayNode files = p.putArray("attachments");
      for (JsonNode a : e.path("attachments")) {
        files.add(attachment(a, soar));
      }
      p.set("messageId", copy(e, "messageId"));
      p.set("seq", copy(e, "seq"));
      p.set("replyTo", copy(e, "replyTo"));
      p.set("sentAt", copy(e, "at")); // SOAR's event `at`, named as the other SOAR nodes name it
      p.put("eventId", EventStream.idOf(e));
      p.put("viaIntegration", e.path("viaIntegration").asBoolean(false));
      return p;
    }

    private static JsonNode copy(JsonNode e, String field) {
      JsonNode v = e.get(field);
      return v == null ? Json.MAPPER.nullNode() : v.deepCopy();
    }

    /**
     * Saves the place unless SOAR refused the node's place since {@code mine} (a 409 moved it on:
     * the place written then must stay). False if it was not saved.
     */
    private synchronized boolean save(int mine, EventStream.Position p) {
      if (epoch != mine) {
        return false;
      }
      save(p);
      return true;
    }

    /** Saves the place; a full context keeps it in memory and says so, and nothing is lost. */
    private synchronized void save(EventStream.Position p) {
      saved = p;
      try {
        host.context(Context.Level.NODE).set(PLACE_KEY, place(soar, p));
        if (contextWords != null) {
          contextWords = null;
          showAlarm();
        }
      } catch (ContextFull full) {
        if (contextWords == null) {
          contextWords =
              "The node's context is full: its place in SOAR's events is kept in memory only,"
                  + " so after a restart messages since it was last saved come again. Free"
                  + " room in the context.";
          host.log().warn(contextWords + " (" + Why.of(full) + ")");
          showAlarm();
        }
      }
    }

    /**
     * The flow refused a message: this node keeps its place at the last message handed over,
     * drops what it holds, steps out of the stream, waits, and steps back in from there.
     */
    private void busy(Overloaded e) throws InterruptedException {
      Duration wait;
      synchronized (this) {
        ready = false;
        holding = true;
        queue.clear();
        planned = saved;
        wait = busyWait;
        busyWait = busyWait.multipliedBy(2).compareTo(BUSY_MAX) > 0 ? BUSY_MAX : busyWait.multipliedBy(2);
      }
      host.log().warn("A message was refused, the flow is backed up: " + Why.of(e) + "; trying again in " + wait.toSeconds() + " s from that message");
      try {
        pause(wait);
      } finally {
        synchronized (this) {
          holding = false;
        }
      }
      stepBackIn();
    }

    // ---- the stream's calls ----

    @Override
    public TriggerHost<?> host() {
      return host;
    }

    @Override
    public synchronized EventStream.Position position() {
      return planned;
    }

    @Override
    public String type() {
      return EventStream.TYPE;
    }

    @Override
    public synchronized Set<String> entries() {
      return groups == null ? null : Set.copyOf(groups);
    }

    @Override
    public synchronized boolean ready() {
      return ready && !stopped;
    }

    @Override
    public void startAt(JsonNode cursor) {
      startAt(cursor, EventStream.idAt(cursor));
    }

    @Override
    public void startAt(JsonNode cursor, Long lastId) {
      EventStream.Position p = new EventStream.Position(cursor.deepCopy(), lastId);
      synchronized (this) {
        planned = p;
      }
      save(p);
      host.log().info("Listening to " + following() + " from now");
    }

    /** What the node follows, in words: 'client-x', 'client-x' and 'ops', or every group. */
    private String following() {
      Set<String> mine;
      synchronized (this) {
        mine = groups;
      }
      if (mine == null) {
        return "every group";
      }
      List<String> shown = new ArrayList<>();
      for (String id : mine) {
        String n = names.get(id);
        shown.add("'" + (n == null || n.isEmpty() ? id : n) + "'");
      }
      return shown.size() == 1
          ? shown.getFirst()
          : String.join(", ", shown.subList(0, shown.size() - 1)) + " and " + shown.getLast();
    }

    @Override
    public synchronized boolean offer(EventStream.Page page) {
      if (!ready || stopped) {
        return false;
      }
      if (!queue.offer(page)) {
        ready = false;
        return false;
      }
      planned = planned.after(page);
      return true;
    }

    @Override
    public void gap(JsonNode oldest, JsonNode current, Boolean ahead) {
      EventStream.Position p =
          new EventStream.Position(current.deepCopy(), EventStream.idAt(current));
      synchronized (this) {
        queue.clear();
        planned = p;
        epoch++;
        gapWords =
            Boolean.TRUE.equals(ahead)
                ? "SOAR's event position went back (was SOAR restored from a backup?): this node"
                    + " goes on from SOAR's current position, and messages posted between the"
                    + " backup and now may have been missed."
                    + HOW_TO_CLEAR
                : ahead == null
                    ? "Messages may have been missed: SOAR refused this node's place in its events"
                        + " (older than SOAR keeps them, 7 days unless set otherwise in SOAR, or"
                        + " SOAR's position went back after a restore from a backup). It goes on"
                        + " from SOAR's current position."
                        + HOW_TO_CLEAR
                    : "Messages were missed: this node's place in SOAR's events is older than"
                        + " SOAR keeps them (7 days unless set otherwise in SOAR). It goes on from"
                        + " now."
                        + HOW_TO_CLEAR;
      }
      synchronized (this) {
        save(p);
      }
      host.log().warn(gapWords);
      showAlarm();
    }

    @Override
    public void unknown(Set<String> groupIds) {
      synchronized (this) {
        for (String id : groupIds) {
          String n = names.get(id);
          unknown.add(n == null || n.isEmpty() ? id : n + " (" + id + ")");
        }
        if (groups != null) {
          groups.removeAll(groupIds);
          if (groups.isEmpty()) {
            ready = false;
          }
        }
        hasUnknown = true;
      }
      host.log().warn(unknownWords());
      showAlarm();
    }

    @Override
    public void trouble(String words, boolean outage) {
      boolean first;
      synchronized (this) {
        first = !words.equals(troubleWords);
        troubleWords = words;
        this.outage = outage;
      }
      if (first) {
        host.log().warn(words);
      }
      showAlarm();
    }

    @Override
    public void fine() {
      boolean was;
      synchronized (this) {
        was = troubleWords != null;
        troubleWords = null;
      }
      if (was) {
        host.log().info("SOAR's events can be read again");
        showAlarm();
      }
    }

    /** The alarm: the trouble of the last poll, else what stays until a reset, else none. */
    private void showAlarm() {
      String words;
      synchronized (this) {
        words =
            troubleWords != null
                ? troubleWords
                : gapWords != null
                    ? gapWords
                    : hasUnknown ? unknownWords() : contextWords;
      }
      try {
        if (words == null) {
          host.clearAlarm();
        } else {
          host.alarm(words);
        }
      } catch (TriggerDisabled replaced) {
        // a replaced instance: its alarm is no longer its own
      }
    }
  }
}
