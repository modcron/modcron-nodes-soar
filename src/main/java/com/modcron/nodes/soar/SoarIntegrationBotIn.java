package com.modcron.nodes.soar;

import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.NodeType;
import com.modcron.node.Problem;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "soar-integration-bot-in",
    name = "SOAR Bot In (integration)",
    category = "soar",
    icon = "robot",
    description =
        "Gives the flow an address in SOAR that bots can message like a person, and sends one"
            + " message into the flow for each message a bot sends to it: a bot's"
            + " send_message({to: \"ticket-intake\"}) (its outbound list must allow it). To answer"
            + " in the same conversation, use SOAR Bot (integration) with Answer as set to the"
            + " address and Bot set to {{payload.bot}}. To use it: (1) SOAR 1.4.14 or later; (2)"
            + " the SOAR integration service you already use for the other SOAR integration"
            + " nodes, with no new key; (3) in Settings › Modcron in SOAR, Messages to its"
            + " addresses (events) must be on for this integration, and Manage its addresses too"
            + " if the node is to register the address itself (both start on); (4) choose the"
            + " address: lowercase words separated by hyphens, at most 40 characters, and a"
            + " description for the bots; (5) deploy: the node registers the address in SOAR for"
            + " this integration (once registered, it stays the integration's: names in SOAR are"
            + " never reused) and starts from now: the node shows Starting… and then Listening, and it"
            + " receives what is sent after it shows Listening, not what came before (if another event node of the service"
            + " started a moment before, it can take up to 30 seconds to show Listening). If Manage its addresses is off, a SOAR admin"
            + " can add the address for this integration in Settings › Modcron instead; the node"
            + " then uses it. An address another integration, a human, a bot or a group already"
            + " has is refused, in words, and the node does not start; so is an address that"
            + " another SOAR Bot In (integration) node with the same service on this server"
            + " already uses (the alarm names it); the node keeps asking, and starts once that has"
            + " changed. Modcron never deactivates an address: a node"
            + " stopped, disabled, deleted or given another address leaves it as it is, and bots"
            + " that send to it meanwhile get \"sent\" (SOAR keeps their messages 7 days, and the"
            + " node reads them when it runs again). The node log names the addresses Modcron"
            + " registered that no running node on this server uses; a SOAR admin can deactivate"
            + " them in Settings › Modcron. It reads SOAR's event stream through the integration"
            + " API (capability events.bot-outbound). The payload is {address, bot, text,"
            + " attachments: [{name, mimeType, size, url}], messageId, seq, at} and the tag is"
            + " soar-bot. bot is the bot that sent it; seq is the message's place in the"
            + " conversation, as SOAR Messages shows it; an attachment's url is read with SOAR"
            + " Action (instance.file). All SOAR event nodes using the same service on this"
            + " server share one connection to SOAR, as SOAR lets one integration key hold only 16 connections at once."
            + " Each node keeps its own place in SOAR's stream in its context and saves it after"
            + " each message the flow took, so a restart, a deploy or a disable and enable goes on"
            + " where it stopped: nothing is missed and nothing sent twice (only a reset of the node at"
            + " the very moment of a message can send that message again). If the flow has no room and refuses a"
            + " message, only this node waits and then goes on from that message. SOAR keeps"
            + " events for a limited time (7 days unless set otherwise there): after a longer"
            + " outage the node goes on from now, and its alarm says that messages were missed"
            + " until a person resets the node, or changes and deploys its flow. The node has no error"
            + " output: while SOAR"
            + EventReader.TROUBLE_HELP
            + " Registering the address is tried again in the same way, so a node started while"
            + " SOAR is away starts once SOAR is back. The key"
            + " never appears in a message, an error or the log.")
public class SoarIntegrationBotIn implements TriggerNode<SoarIntegrationBotIn.Config> {

  /** The capability the node's events need. */
  static final String CAPABILITY = EventStream.OUTBOUND_CAPABILITY;

  /** The first SOAR with integration addresses. */
  static final String FIRST_VERSION = "1.4.14";

  public record Config(
      @Field(
              label = "Service",
              kind = FieldKind.SERVICE,
              serviceType = "soar-integration",
              required = true,
              help = Integration.SERVICE_HELP)
          String service,
      @Field(
              label = "Address",
              required = true,
              help =
                  "The name bots send to, such as ticket-intake: lowercase words separated by"
                      + " hyphens, at most 40 characters. It must not be a human's, bot's or"
                      + " group's name in SOAR. Once registered it stays this integration's.")
          String address,
      @Field(
              label = "Description",
              help =
                  "What the address is for, shown in SOAR (at most 300 characters). Empty"
                      + " leaves SOAR's description as it is.")
          String description) {}

  private volatile Reader reader;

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
    String a = c.address() == null ? "" : c.address().strip();
    if (a.isEmpty()) {
      problems.add(Problem.error("address", "Name the address."));
    } else if (!Addresses.valid(a)) {
      problems.add(
          Problem.error(
              "address",
              "An address is lowercase words separated by hyphens, at most "
                  + Addresses.MAX_NAME
                  + " characters, such as ticket-intake."));
    } else {
      for (JsonNode other : draft.otherConfigs("soar-integration-bot-in")) {
        if (a.equals(other.path("address").asString("").strip())
            && String.valueOf(c.service())
                .strip()
                .equals(other.path("service").asString("").strip())) {
          problems.add(
              Problem.warning(
                  "address",
                  "Another SOAR Bot In (integration) node with this service uses the address '"
                      + a
                      + "': only the first to start runs."));
          break;
        }
      }
    }
    if (c.description() != null && c.description().strip().length() > Addresses.MAX_DESCRIPTION) {
      problems.add(
          Problem.error(
              "description",
              "The description is at most " + Addresses.MAX_DESCRIPTION + " characters."));
    }
    return problems;
  }

  // ---- one running node ----

  /** One running node: its address, registered at start, and the messages bots send to it. */
  final class Reader extends EventReader {
    private final Config config;
    private final String address;
    private volatile boolean manageOff;
    /** Under {@code this}: whether it uses the address, and whether it has stopped. */
    private boolean taken;

    private boolean closed;

    Reader(TriggerHost<Config> host) {
      super(host);
      this.config = host.config();
      this.address = config.address() == null ? "" : config.address().strip();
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
    protected String firstVersion() {
      return SoarIntegrationBotIn.FIRST_VERSION; // not EventReader's, which a bare name would be
    }

    @Override
    public String type() {
      return EventStream.OUTBOUND;
    }

    @Override
    protected Set<String> tags() {
      return Set.of("soar-bot");
    }

    @Override
    protected String what() {
      return "Messages";
    }

    /**
     * Before it reads: the address follows SOAR's rule, no other node of this server uses it, and
     * SOAR has it for this integration (registered now if need be). False: the node does not run,
     * its alarm says why.
     */
    @Override
    protected boolean admit() {
      if (!Addresses.valid(address)) {
        failed(
            "'"
                + address
                + "' is not an address: lowercase words separated by hyphens, at most "
                + Addresses.MAX_NAME
                + " characters",
            Trouble.OPERATOR,
            null);
        return false;
      }
      Addresses.User first;
      synchronized (this) {
        if (closed) {
          return false;
        }
        first =
            taken
                ? null
                : Addresses.take(service, address, Addresses.User.of(host.node(), this), host);
        taken = first == null;
      }
      if (first != null) {
        failed(
            "The address '"
                + address
                + "' is already used by "
                + first.shown()
                + " on this server: one address, one node. Choose another address, or remove"
                + " one of the nodes",
            Trouble.OPERATOR,
            null);
        return false;
      }
      Addresses.Registered r = Addresses.register(host, service, address, config.description());
      if (!r.run()) {
        failed(r.words(), r.why(), r.retryAfter());
        return false;
      }
      try {
        manageOff = !Addresses.enabled(Integration.Shared.capabilities(host, service), Addresses.MANAGE);
      } catch (com.modcron.node.NodeError | com.modcron.node.Overloaded e) {
        manageOff = false;
      }
      host.log().info(r.words());
      return true;
    }

    @Override
    protected synchronized void left() {
      closed = isStopped(); // else it takes its address again, with another key
      if (taken) {
        taken = false;
        Addresses.release(service, address, this);
      }
    }

    @Override
    protected boolean resolve() {
      entries(Set.of(address));
      return true;
    }

    @Override
    protected boolean wanted(JsonNode e) {
      return EventStream.OUTBOUND.equals(e.path("type").asString(""))
          && address.equals(e.path("name").asString(""));
    }

    @Override
    protected ObjectNode payload(JsonNode e) {
      ObjectNode p = Json.MAPPER.createObjectNode();
      p.put("address", e.path("name").asString(""));
      p.set("bot", copy(e, "bot"));
      p.set("text", copy(e, "text"));
      ArrayNode files = p.putArray("attachments");
      for (JsonNode a : e.path("attachments")) {
        ObjectNode f = files.addObject();
        f.set("name", copy(a, "name"));
        f.set("mimeType", copy(a, "mimeType"));
        f.set("size", copy(a, "size"));
        f.set("url", copy(a, "url"));
      }
      p.set("messageId", copy(e, "messageId"));
      p.set("seq", copy(e, "seq"));
      p.set("at", copy(e, "at"));
      return p;
    }

    @Override
    protected String following() {
      return "the address '" + address + "'";
    }

    @Override
    protected String shown(String entry) {
      return "'" + entry + "'";
    }

    @Override
    protected String unknownWords(String unknown) {
      return manageOff
          ? Addresses.askAdminWords(address) + "."
          : "SOAR has no address "
              + unknown
              + " for this integration: this node asks for it again by itself. Reset the node to"
              + " register it again.";
    }
  }
}
