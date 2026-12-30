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
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
            + " deploy: the first deploy starts from now. The node shows Starting… and then"
            + " Listening (its log says Listening to '<group>' from now); it receives what is"
            + " posted after it shows Listening, not what came before. If another event node of the"
            + " service started a moment before, it can take up to 30 seconds to show Listening."
            + " Posts made through this"
            + " integration (by SOAR Group or SOAR Bot (integration) with the same key) are left"
            + " out, so a test post from a Modcron flow sends nothing: post in SOAR as a person,"
            + " or switch on Also posts made through this integration. When the node starts, its alarm says in"
            + " words what is off: a SOAR older than 1.4.13, Group messages (events) switched off,"
            + " a group SOAR does not know, or a key SOAR refuses. It reads SOAR's event stream through the integration"
            + " API (capability events.group-messages). The payload is {group,"
            + " groupId, sender, senderDisplayName, senderKind, text, attachments, messageId, seq,"
            + " replyTo, sentAt, eventId, viaIntegration} and the tag is group. senderDisplayName is"
            + " the name to show for the sender, the name at the time the event was fetched: a"
            + " person's display name, or a bot's name; null for senders from outside SOAR (a"
            + " webhook, say) and for SOAR's own messages. It is also null when the SOAR server"
            + " does not send it (a SOAR that sends it lists the feature display-names under"
            + " events.group-messages in its capabilities). To pick out a sender, use sender,"
            + " which is unchanged."
            + " Attachments come by reference:"
            + " {name, mimeType, size, fileId, url}; SOAR Action's instance.file downloads one by"
            + " its fileId. An attachment whose address is not on the service's SOAR is listed"
            + " without it, with refused in words, and is never fetched. Posts this integration"
            + " made itself (through SOAR Group or SOAR Bot (integration)) are left out unless"
            + " Also posts made through this integration is on, so a flow that answers does not"
            + " trigger itself. The messages SOAR itself posts in a group (a rename, members"
            + " added) are left out unless Also SOAR's own messages is on. Groups are kept by their id, so a"
            + " renamed group stays chosen. All SOAR event nodes (SOAR Group In, SOAR Datatable"
            + " In (integration)) using the same service on this server share one connection to"
            + " SOAR, as SOAR lets one key hold only 16 at"
            + " once. Each node keeps its own place in SOAR's stream in its context and saves it"
            + " after each message the flow took, so a restart, a deploy or a disable and enable"
            + " goes on where it stopped: nothing is missed and nothing sent twice (only a reset"
            + " racing a message can send that one message again). A new node starts from now."
            + " If the flow has no room and refuses a message, only this node waits and then"
            + " goes on from that message; the other nodes on the service go on. SOAR keeps"
            + " events for a limited time (7 days unless set otherwise there): after a longer"
            + " outage the node goes on from now, and its alarm says that events were missed"
            + " until a person resets the node, or changes and deploys its flow. The same if SOAR was"
            + " restored from a backup. The node has no error output: while SOAR"
            + EventReader.TROUBLE_HELP
            + " A group SOAR does not know (404) is named and left out, the other groups go on, and"
            + " it is asked for again every minute, after 10 minutes every 5; when SOAR has it"
            + " again, what was posted there meanwhile is read first. If that cannot be read any"
            + " more, the alarm says for a minute from when to when, and the log keeps it."
            + " The key never appears in a message, an error or the log.")
public class SoarGroupIn implements TriggerNode<SoarGroupIn.Config> {

  /** The node context keys: the place in SOAR's stream, and the groups' ids resolved at start. */
  static final String PLACE_KEY = EventReader.PLACE_KEY;

  static final String GROUPS_KEY = "groupIds";
  static final String NAMES_KEY = "groupNames";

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

  /** One running node: the groups it follows and what goes into the flow. */
  final class Reader extends EventReader {
    private final Config config;

    /** Group ids to their names, as last seen (for the log and the payload of a rename). */
    private final Map<String, String> names = new LinkedHashMap<>();

    Reader(TriggerHost<Config> host) {
      super(host);
      this.config = host.config();
    }

    @Override
    protected String serviceName() {
      return config.service();
    }

    @Override
    protected String capability() {
      return EventStream.CAPABILITY;
    }

    @Override
    public String type() {
      return EventStream.TYPE;
    }

    @Override
    protected Set<String> tags() {
      return Set.of("group");
    }

    @Override
    protected String what() {
      return "Messages";
    }

    @Override
    protected void started(Context ctx) {
      JsonNode n = ctx.get(NAMES_KEY);
      if (n != null) {
        n.properties().forEach(e -> names.put(e.getKey(), e.getValue().asString("")));
      }
    }

    @Override
    protected String shown(String id) {
      String n = names.get(id);
      return n == null || n.isEmpty() ? id : n + " (" + id + ")";
    }

    /**
     * The groups' ids: the chosen values that are ids stay; a name (typed in, or saved before SOAR
     * gave ids; a former name too) is looked up once in SOAR's list of groups and the id kept in
     * the node context, so the config is never rewritten. True when every value has an id or is
     * unknown to SOAR (then left out, with the alarm); false when SOAR could not be asked.
     */
    @Override
      protected boolean resolve() throws InterruptedException {
      List<String> chosen = new ArrayList<>();
      for (String g : config.groups() == null ? List.<String>of() : config.groups()) {
        if (g != null && !g.isBlank()) {
          String s = g.strip();
          chosen.add(s.startsWith("#") ? s.substring(1) : s);
        }
      }
      if (chosen.isEmpty()) {
        entries(null);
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
          failed(
              "Looking up the groups failed: " + Why.of(e).replace(service.key().strip(), "*****"),
              Trouble.of(e),
              Trouble.retryAfter(e));
          return false;
        } catch (Overloaded e) {
          failed("Looking up the groups was put off: " + Why.of(e), Trouble.NOT_NOW, null);
          return false;
        }
        for (String g : open) {
          String id = idOf(list, g);
          if (id == null) {
            missing.add(g);
          } else {
            ids.put(g, id);
            if (!id.equals(g)) {
              found(g, id);
            }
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
      entries(new LinkedHashSet<>(ids.values()));
      missing(missing);
      return true;
    }

    private JsonNode groupList() throws NodeError {
      try (KitHttp http =
              KitHttp.of(host, soar, com.modcron.node.TlsTrust.VERIFIED)
                  .answerCap(Integration.OTHER_ANSWER_CAP)
                  .service(Integration.SOAR)
                  .timeout(Duration.ofSeconds(30))
                  .maxTries(1)
                  .secret(service.key().strip())
                  .secretHeader("Authorization", "Bearer " + service.key().strip())
                  .header("Accept", "application/json")
                  .errorWords(Integration::words)
                  .build();
          KitAnswer a = http.send(KitRequest.get("/groups"))) {
        return OddAnswer.object(a, "its groups", "groups", false);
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

    @Override
    protected String unknownWords(String unknown) {
      return "SOAR has no group "
          + unknown
          + " (deleted?): left out, the others go on. Asked for again by itself, or at once"
          + " after a reset. Gone for good: choose the groups again and deploy the flow.";
    }

    /** Whether an event goes into the flow; a rename note refreshes the group's name either way. */
    @Override
    protected boolean wanted(JsonNode e) {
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
      Set<String> mine = wantedEntries();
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
    @Override
    protected ObjectNode payload(JsonNode e) {
      ObjectNode p = Json.MAPPER.createObjectNode();
      p.put("group", e.path("group").asString(""));
      p.put("groupId", e.path("groupId").asString(""));
      p.put("sender", e.path("sender").asString(""));
      p.put("senderDisplayName", textOrNull(e, "senderDisplayName"));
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


    /** What the node follows, in words: 'client-x', 'client-x' and 'ops', or every group. */
    @Override
    protected String following() {
      Set<String> mine = wantedEntries();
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

  }
}
