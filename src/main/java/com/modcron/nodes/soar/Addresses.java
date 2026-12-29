package com.modcron.nodes.soar;

import com.modcron.kit.CallFailed;
import com.modcron.kit.KitAnswer;
import com.modcron.kit.KitHttp;
import com.modcron.kit.KitRequest;
import com.modcron.kit.Why;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeInfo;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * The integration's addresses in SOAR (SOAR's term: Integration address, a name bots can message
 * like a person): which running SOAR Bot In (integration) node of this server uses which address,
 * SOAR's list of the integration's addresses ({@code GET /addresses}, kept a short while and
 * shared by every node of a service), and registering an address when a node starts ({@code POST
 * /addresses}).
 *
 * <p>This plugin never deactivates an address: it never calls {@code DELETE /addresses/{name}},
 * nor {@code PATCH} with {@code active: false}. A node stopping, deleted or given another address
 * leaves the address as it is; the addresses registered by Modcron that no running node uses are
 * named in the nodes' log, and a SOAR admin deactivates them in Settings › Modcron in SOAR.
 */
final class Addresses {
  private Addresses() {}

  /** The capability that lists and registers the integration's addresses. */
  static final String MANAGE = "addresses.manage";

  /** SOAR's rule for an address: lowercase words separated by hyphens, at most 40 characters. */
  static final Pattern NAME = Pattern.compile("[a-z0-9]+(-[a-z0-9]+)*");

  static final int MAX_NAME = 40;

  /** SOAR's limit for an address's description, in characters. */
  static final int MAX_DESCRIPTION = 300;

  /** What {@code createdBy} starts with for an address an integration registered itself. */
  static final String BY_INTEGRATION = "integration:";

  /**
   * How long SOAR's list of addresses (and a probe's answer) is kept: 60 seconds; a failed read
   * only {@link #FAILED_FOR}, 5 seconds. Settings that tests shorten.
   */
  static volatile long FOR = Duration.ofSeconds(60).toNanos();

  static volatile long FAILED_FOR = Duration.ofSeconds(5).toNanos();

  /** How long after the last node start or stop the unused addresses are looked at. */
  static volatile Duration settle = Duration.ofSeconds(10);

  /** Whether an address follows SOAR's rule for names. */
  static boolean valid(String address) {
    return address != null && address.length() <= MAX_NAME && NAME.matcher(address).matches();
  }

  // ---- which node uses which address, on this server ----

  /** A running node that uses an address: its flow and node, and the instance that runs it. */
  record User(String flowId, String nodeId, String flowName, String nodeName, Object instance) {
    static User of(NodeInfo n, Object instance) {
      return n == null
          ? new User("", "", "", "", instance)
          : new User(n.flowId(), n.id(), n.flowName(), n.name(), instance);
    }

    /** The same node of the same flow (a new instance after a deploy is the same node). */
    boolean sameNode(User o) {
      return flowId.equals(o.flowId) && nodeId.equals(o.nodeId);
    }

    /** The node in words: node 'x' in flow 'y'. */
    String shown() {
      String node = nodeName == null || nodeName.isBlank() ? nodeId : nodeName;
      String flow = flowName == null || flowName.isBlank() ? flowId : flowName;
      return "node '" + node + "' in flow '" + flow + "'";
    }
  }

  /** Per service key and address, the node that uses it. */
  private static final Map<String, User> USERS = new HashMap<>();

  /** Per service key and address, the host of the node that uses it, for the look at unused addresses. */
  private static final Map<String, NodeHost<?>> HOSTS = new HashMap<>();

  private static String userKey(String serviceKey, String address) {
    return serviceKey + " " + address;
  }

  /**
   * Takes an address for a node: null when it is now this node's, else the node that already uses
   * it on this server (then this one must not start). A new instance of the same node (a deploy,
   * a restart) takes it over.
   */
  static User take(SoarIntegrationService s, String address, User user, NodeHost<?> host) {
    String service = Integration.Shared.keyOf(s);
    synchronized (USERS) {
      String k = userKey(service, address);
      User other = USERS.get(k);
      if (other != null && !other.sameNode(user)) {
        return other;
      }
      USERS.put(k, user);
      HOSTS.put(k, host);
    }
    lookLater(s);
    return null;
  }

  /** The node's instance no longer uses the address (a later instance of it may). */
  static void release(SoarIntegrationService s, String address, Object instance) {
    String service = Integration.Shared.keyOf(s);
    boolean left;
    synchronized (USERS) {
      String k = userKey(service, address);
      User u = USERS.get(k);
      if (u != null && u.instance() == instance) {
        USERS.remove(k);
        HOSTS.remove(k);
      }
      left = used(service).isEmpty();
      if (left) {
        REPORTED.remove(service);
      }
    }
    if (!left) {
      lookLater(s);
    }
  }

  /** The addresses running nodes of this service use on this server. */
  static Set<String> used(SoarIntegrationService s) {
    synchronized (USERS) {
      return used(Integration.Shared.keyOf(s));
    }
  }

  private static Set<String> used(String service) {
    Set<String> u = new TreeSet<>();
    String prefix = service + " ";
    for (String k : USERS.keySet()) {
      if (k.startsWith(prefix)) {
        u.add(k.substring(prefix.length()));
      }
    }
    return u;
  }

  /** Tests only: forgets every node and kept list. */
  static void forget() {
    synchronized (USERS) {
      USERS.clear();
      HOSTS.clear();
      REPORTED.clear();
      LOOKS.clear();
    }
    synchronized (PROBED) {
      PROBED.clear();
    }
    synchronized (KEPT) {
      KEPT.clear();
    }
  }

  // ---- SOAR's list, kept a short while ----

  private record Outcome(JsonNode answer, NodeError failure, long at) {
    boolean fresh(long now) {
      return now - at < (failure == null ? FOR : FAILED_FOR);
    }
  }

  private static final Map<String, Outcome> KEPT = new HashMap<>();

  /** The next call of {@link #list} asks SOAR again (after a change this plugin made). */
  static void stale(SoarIntegrationService s) {
    synchronized (KEPT) {
      KEPT.remove(Integration.Shared.keyOf(s));
    }
  }

  /**
   * SOAR's list of the integration's addresses ({@code {ok, addresses: [{name, description,
   * active, createdBy, createdAt, deactivatedAt}]}}), kept {@link #FOR} for every node of the
   * service. A 403 means Manage its addresses is switched off.
   */
  static JsonNode list(NodeHost<?> host, SoarIntegrationService s) throws NodeError {
    String key = Integration.Shared.keyOf(s);
    synchronized (KEPT) {
      Outcome o = KEPT.get(key);
      if (o != null && o.fresh(System.nanoTime())) {
        return unwrap(o);
      }
    }
    Outcome o;
    try (KitHttp c = Integration.client(host, s, Integration.CHECK_TIMEOUT, 1);
        KitAnswer a = c.send(KitRequest.get("/addresses"))) {
      o = new Outcome(OddAnswer.object(a, "its addresses", "addresses", false), null, System.nanoTime());
    } catch (NodeError e) {
      o = new Outcome(null, e, System.nanoTime());
    } catch (com.modcron.node.Overloaded e) {
      throw new NodeError("SOAR's list of addresses could not be read now: " + Why.of(e));
    }
    synchronized (KEPT) {
      KEPT.put(key, o);
    }
    return unwrap(o);
  }

  private static JsonNode unwrap(Outcome o) throws NodeError {
    if (o.failure() != null) {
      throw o.failure();
    }
    return o.answer();
  }

  /** The address in SOAR's list, or null. */
  static JsonNode find(JsonNode list, String address) {
    for (JsonNode a : list.path("addresses")) {
      if (address.equals(a.path("name").asString(""))) {
        return a;
      }
    }
    return null;
  }

  /** Whether a failure is SOAR saying Manage its addresses is switched off. */
  static boolean manageOff(NodeError e) {
    return e instanceof CallFailed f && MANAGE.equals(Integration.capabilityOf(f));
  }

  // ---- registering ----

  /**
   * What registering at start came to: run (with what to log), or the words of the alarm, with the
   * kind of failure, which says when to try again.
   */
  record Registered(boolean run, String words, Trouble why, java.time.Duration retryAfter) {
    static Registered ok(String words) {
      return new Registered(true, words, null, null);
    }

    /** A person must change something in SOAR or in the node. */
    static Registered refused(String words) {
      return new Registered(false, words, Trouble.OPERATOR, null);
    }

    static Registered failed(String words, NodeError e) {
      return new Registered(false, words, Trouble.of(e), Trouble.retryAfter(e));
    }
  }

  /**
   * Registers the address for the integration, so bots can message it. With Manage its addresses
   * on: {@code POST /addresses} when SOAR's list does not show it as the integration's and active
   * (201 new; 200 already its own, which switches an own deactivated one on again), and the
   * description set when it is given and differs. With it off nothing can be registered: SOAR's
   * list, where this SOAR lets the integration read it without Manage its addresses, or else a
   * poll of the event stream for the address ({@link #probe}), tells whether the address is the
   * integration's. Never deactivates.
   */
  static Registered register(
      NodeHost<?> host, SoarIntegrationService s, String address, String description) {
    JsonNode caps;
    try {
      caps = Integration.Shared.capabilities(host, s);
    } catch (NodeError | com.modcron.node.Overloaded e) {
      caps = null; // the calls below say what is wrong
    }
    if (caps != null && !enabled(caps, MANAGE)) {
      return useWithoutManage(host, s, address, caps);
    }
    String wanted = Support.blank(description) ? null : description.strip();
    JsonNode had;
    try {
      had = find(list(host, s), address);
    } catch (NodeError e) {
      if (manageOff(e)) {
        return useWithoutManage(host, s, address, null);
      }
      if (Trouble.of(e) == Trouble.SIGN_IN) {
        return refused(e, address); // not one call more with this key now: each is a sign-in
      }
      had = null; // asked again by the POST below, whose answer says what is wrong
    }
    if (had != null && had.path("active").asBoolean(false)) {
      return describe(host, s, address, had, wanted, "The address '" + address + "' is this integration's in SOAR");
    }
    ObjectNode body = Json.MAPPER.createObjectNode();
    body.put("name", address);
    if (wanted != null) {
      body.put("description", wanted);
    }
    JsonNode answer;
    // One try: a trigger cannot wait in a call, and the node tries again by itself.
    try (KitHttp c = Integration.client(host, s, Integration.CHECK_TIMEOUT, 1)) {
      answer = Integration.post(c, KitRequest.post("/addresses").json(body).idempotent());
      if (!answer.path("address").isObject()) {
        throw new OddAnswer("the address", "JSON without address, or nothing", null);
      }
    } catch (NodeError e) {
      stale(s);
      if (manageOff(e)) {
        return useWithoutManage(host, s, address, null);
      }
      return refused(e, address);
    }
    stale(s);
    JsonNode got = answer.path("address");
    String done =
        had != null
            ? "Switched the address '"
                + address
                + "' on again in SOAR (it had been deactivated there)"
            : "Registered the address '" + address + "' in SOAR for this integration";
    return describe(host, s, address, got, wanted, done);
  }

  /** Whether SOAR's capabilities list this one as enabled for the integration. */
  static boolean enabled(JsonNode caps, String id) {
    for (JsonNode c : caps.path("capabilities")) {
      if (id.equals(c.path("id").asString(""))) {
        return true;
      }
    }
    return false;
  }

  /** The feature of Messages to its addresses (events) that lets the integration read the list. */
  static final String LIST_FEATURE = "list-addresses";

  /**
   * Whether the integration may read SOAR's list of its addresses: with Manage its addresses on,
   * or where Messages to its addresses (events) lists the feature {@value #LIST_FEATURE} (SOAR
   * 1.4.15). Told by what SOAR lists, never by its version; its endpoints list alone does not
   * count.
   */
  static boolean listReadable(JsonNode caps) {
    return caps != null && (enabled(caps, MANAGE) || readableWithoutManage(caps));
  }

  /** Whether the list can be read with Manage its addresses off: by the feature alone. */
  static boolean readableWithoutManage(JsonNode caps) {
    if (caps == null) {
      return false;
    }
    for (JsonNode c : caps.path("capabilities")) {
      if (EventStream.OUTBOUND_CAPABILITY.equals(c.path("id").asString(""))) {
        for (JsonNode f : c.path("features")) {
          if (LIST_FEATURE.equals(f.asString(""))) {
            return true;
          }
        }
      }
    }
    return false;
  }

  /** The words when the address is not the integration's and cannot be registered from here. */
  static String askAdminWords(String address) {
    return "SOAR has no address '"
        + address
        + "' for this integration, and 'Manage its addresses' is switched off: ask a SOAR admin"
        + " to add the address for this integration in Settings › Modcron in SOAR, or to switch"
        + " on Manage its addresses; this node asks again by itself, or at once after a reset";
  }

  /**
   * Manage its addresses is off: the address is used if it is the integration's already (a SOAR
   * admin added it). SOAR's list says so where it can be read without that capability; else a
   * poll of the stream. SOAR's 403 is believed over capabilities read before it (kept a minute).
   */
  private static Registered useWithoutManage(
      NodeHost<?> host, SoarIntegrationService s, String address, JsonNode caps) {
    if (caps == null) {
      try {
        caps = Integration.Shared.capabilities(host, s);
      } catch (NodeError | com.modcron.node.Overloaded e) {
        caps = null;
      }
    }
    if (readableWithoutManage(caps)) {
      JsonNode had;
      try {
        had = find(list(host, s), address);
      } catch (NodeError e) {
        return Registered.failed(
            "Reading SOAR's list of addresses failed: "
                + Why.of(e).replace(s.key().strip(), "*****"),
            e);
      }
      if (had == null) {
        return Registered.refused(askAdminWords(address));
      }
      if (!had.path("active").asBoolean(false)) {
        return Registered.refused(
            "The address '"
                + address
                + "' is deactivated in SOAR, and 'Manage its addresses' is switched off, so it"
                + " cannot be switched on from here: ask a SOAR admin to switch it on in Settings ›"
                + " Modcron in SOAR; this node asks again by itself, or at once after a reset");
      }
      return Registered.ok(
          "The address '" + address + "' is this integration's in SOAR (added by " + had.path("createdBy").asString("a SOAR admin") + ")");
    }
    Boolean ours;
    try {
      ours = probe(host, s, address);
    } catch (NodeError e) {
      return Registered.failed(
          "Asking SOAR about the address '"
              + address
              + "' failed: "
              + Why.of(e).replace(s.key().strip(), "*****"),
          e);
    }
    if (!ours) {
      return Registered.refused(askAdminWords(address));
    }
    return Registered.ok(cannotSeeWords(address));
  }

  /** The log line when the address is the integration's but whether it is active cannot be seen. */
  static String cannotSeeWords(String address) {
    return "The address '"
        + address
        + "' is this integration's in SOAR. Whether it is active cannot be seen from here"
        + " ('Manage its addresses' is switched off): while a SOAR admin has it deactivated, bots"
        + " that send to it get an error and no messages come";
  }

  /** Per service key and address, what the last {@link #probe} found, and when. */
  private static final Map<String, long[]> PROBED = new HashMap<>();

  /**
   * Whether an address is the integration's, by a poll of the event stream for it alone that
   * answers at once ({@code GET /events?types=bot.outbound&names=x&wait=0}, no {@code after}): 404
   * means it is not (or not any more). A deactivated address is still the integration's. Kept
   * {@link #FOR}.
   */
  static boolean probe(NodeHost<?> host, SoarIntegrationService s, String address)
      throws NodeError {
    String key = userKey(Integration.Shared.keyOf(s), address);
    synchronized (PROBED) {
      long[] p = PROBED.get(key);
      if (p != null && System.nanoTime() - p[1] < FOR) {
        return p[0] == 1;
      }
    }
    boolean ours;
    try (KitHttp c = Integration.client(host, s, Integration.CHECK_TIMEOUT, 1);
        KitAnswer a =
            c.send(
                KitRequest.get("/events")
                    .query("types", EventStream.OUTBOUND)
                    .query("names", address)
                    .query("wait", "0"))) {
      OddAnswer.object(a, "its events", "events", true);
      ours = true;
    } catch (CallFailed f) {
      if (f.status() != 404) {
        throw f;
      }
      ours = false;
    } catch (com.modcron.node.Overloaded e) {
      throw new NodeError("SOAR could not be asked now: " + Why.of(e));
    }
    synchronized (PROBED) {
      PROBED.put(key, new long[] {ours ? 1 : 0, System.nanoTime()});
    }
    return ours;
  }

  /** Sets the description when it is given and differs; never touches {@code active}. */
  private static Registered describe(
      NodeHost<?> host,
      SoarIntegrationService s,
      String address,
      JsonNode now,
      String wanted,
      String done) {
    if (wanted == null || wanted.equals(now.path("description").asString(null))) {
      return Registered.ok(done);
    }
    ObjectNode body = Json.MAPPER.createObjectNode();
    body.put("description", wanted);
    try (KitHttp c = Integration.client(host, s, Integration.CHECK_TIMEOUT, 1)) {
      Integration.post(
          c,
          KitRequest.patch("/addresses/" + Integration.segment(address)).json(body).idempotent());
      stale(s);
      return Registered.ok(done + "; its description was updated");
    } catch (NodeError e) {
      stale(s);
      // The address works; only its description is not the one in the node.
      return Registered.ok(
          done
              + "; its description could not be updated: "
              + Why.of(e).replace(s.key().strip(), "*****"));
    }
  }

  /** A refused registration in words: the node does not start. */
  private static Registered refused(NodeError e, String address) {
    if (e instanceof CallFailed f && (f.status() == 409 || f.status() == 400)) {
      String said = soarsWords(f);
      return Registered.refused(
          "SOAR will not give this integration the address '"
              + address
              + "'"
              + (said.isEmpty() ? "" : " (" + said + ")")
              + ": choose another address. Names in SOAR are never reused.");
    }
    return Registered.failed(
        "Registering the address '" + address + "' in SOAR failed: " + Why.of(e), e);
  }

  /** SOAR's own words in a refusal, or empty. */
  static String soarsWords(CallFailed f) {
    try {
      return Json.MAPPER.readTree(f.answer()).path("error").asString("");
    } catch (RuntimeException notJson) {
      return "";
    }
  }

  // ---- the addresses registered by Modcron that no running node uses ----

  /** Per service key, what was last said, so a line is written only when it changes. */
  private static final Map<String, String> REPORTED = new HashMap<>();

  /** Per service key, the look waiting to be made. */
  private static final Map<String, Thread> LOOKS = new HashMap<>();

  /** Looks at the unused addresses once nodes have stopped starting and stopping for a moment. */
  private static void lookLater(SoarIntegrationService s) {
    String service = Integration.Shared.keyOf(s);
    synchronized (USERS) {
      Thread t = LOOKS.get(service);
      if (t != null) {
        t.interrupt(); // starts its wait again
        return;
      }
      LOOKS.put(
          service,
          Thread.ofVirtual()
              .name("soar-addresses")
              .start(
                  () -> {
                    while (true) {
                      try {
                        Thread.sleep(settle.toMillis());
                        break;
                      } catch (InterruptedException again) {
                        // another start or stop: wait again
                      }
                    }
                    synchronized (USERS) {
                      LOOKS.remove(service);
                    }
                    look(s);
                  }));
    }
  }

  /**
   * The addresses SOAR lists as registered by this integration ({@code createdBy:
   * integration:…}) and active that no running node of this server uses, written once to the log
   * of a running node when the list changes. Addresses a SOAR admin added are never named:
   * Modcron did not register them.
   */
  static void look(SoarIntegrationService s) {
    String service = Integration.Shared.keyOf(s);
    NodeHost<?> host;
    Set<String> used;
    synchronized (USERS) {
      used = used(service);
      host = used.isEmpty() ? null : HOSTS.get(userKey(service, used.iterator().next()));
    }
    if (host == null) {
      return;
    }
    List<String> unused = new ArrayList<>();
    String words;
    try {
      JsonNode caps;
      try {
        caps = Integration.Shared.capabilities(host, s);
      } catch (com.modcron.node.Overloaded e) {
        return;
      }
      if (!listReadable(caps)) {
        report(service, CANNOT_LIST);
        return;
      }
      for (JsonNode a : list(host, s).path("addresses")) {
        String name = a.path("name").asString("");
        if (a.path("active").asBoolean(false)
            && a.path("createdBy").asString("").startsWith(BY_INTEGRATION)
            && !used.contains(name)) {
          unused.add(name);
        }
      }
    } catch (NodeError e) {
      return; // switched off or out of reach: nothing to say
    }
    words = unused.isEmpty() ? "" : unusedWords(unused);
    report(service, words);
  }

  /** The line when SOAR's list of addresses cannot be read. */
  static final String CANNOT_LIST =
      "'Manage its addresses' is switched off for this integration: the addresses registered by"
          + " Modcron that no running node uses cannot be listed from here (Settings › Modcron"
          + " in SOAR shows them).";

  /**
   * Writes the line to the log of every running node of the service when it differs from the
   * last one written, and shows it as their status line where the engine has one.
   */
  private static void report(String service, String words) {
    List<NodeHost<?>> hosts = new ArrayList<>();
    synchronized (USERS) {
      if (words.equals(REPORTED.getOrDefault(service, ""))) {
        return;
      }
      REPORTED.put(service, words);
      String prefix = service + " ";
      HOSTS.forEach((k, h) -> {
        if (k.startsWith(prefix)) {
          hosts.add(h);
        }
      });
    }
    for (NodeHost<?> h : hosts) {
      try {
        if (!words.isEmpty()) {
          h.log().info(words);
        }
        StatusLine.note(h, statusWords(words));
      } catch (RuntimeException gone) {
        // the node stopped meanwhile
      }
    }
  }

  /** The short status line for the log line (the engine shows at most 120 characters). */
  static String statusWords(String words) {
    if (words.isEmpty()) {
      return null;
    }
    if (words.equals(CANNOT_LIST)) {
      return "Unused addresses cannot be listed (Manage its addresses is off)";
    }
    String list = words.substring(words.indexOf(':') + 1, words.indexOf('.')).strip();
    return "Registered by Modcron, used by no running node: " + list;
  }

  /** The line for the unused addresses. */
  static String unusedWords(List<String> unused) {
    return "Registered by Modcron, used by no running node on this server: "
        + String.join(", ", unused)
        + ". Modcron never deactivates an address; a SOAR admin can deactivate one in Settings ›"
        + " Modcron in SOAR (bots then get an error when they send to it).";
  }
}
