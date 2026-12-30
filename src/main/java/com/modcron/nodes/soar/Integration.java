package com.modcron.nodes.soar;

import com.modcron.kit.Why;
import com.modcron.kit.CallFailed;
import com.modcron.kit.KitAnswer;
import com.modcron.kit.KitHttp;
import com.modcron.kit.KitRequest;
import com.modcron.node.Attachment;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.TlsTrust;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.SequenceInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * What the integration nodes share: the client for SOAR's integration API under the service's
 * address, SOAR's refusals in words, the check of the integration's capabilities when a node
 * starts, and the message body {text, sender, attachments}.
 *
 * <p>Calls go through the plugin kit's {@link KitHttp}, built from {@code host.httpClient}: the
 * server's proxy and trust, no resend once sent (a POST is sent again only when it provably never
 * arrived, or SOAR answered 429), the answer cap, and the integration key blanked in every text.
 */
final class Integration {
  private Integration() {}

  /** The integration API, under the SOAR address. */
  static final String API = "/api/integrations/v1";

  /** The service's name in the kit's words ("Could not reach SOAR: …"). */
  static final String SOAR = "SOAR";

  /** How long the capability check at start waits for SOAR. */
  static final Duration CHECK_TIMEOUT = Duration.ofSeconds(10);

  /** SOAR's limit for a message's text, in characters. */
  static final int MAX_TEXT = 65536;

  /** What a 401 says. */
  static final String KEY_REFUSED =
      "SOAR refused the integration key (wrong, revoked or expired): make a new key in"
          + " Settings › Modcron in SOAR";

  /** What a 403 naming a capability says. */
  static String switchedOff(String capability) {
    return "SOAR has switched off '"
        + Capabilities.title(capability)
        + "' for this integration: turn it on in Settings › Modcron in SOAR";
  }

  static final String SERVICE_HELP =
      "The SOAR integration service: the SOAR address and the integration key. Create it under"
          + " Services.";

  static final String SENDER_HELP =
      "Who the message is from. A human or bot name in SOAR sends as them, in their own"
          + " conversation; any other name is an outside sender the bot can reply to. At most 64"
          + " characters, without + or |. May use {{path}}.";

  static final String ATTACHMENTS_HELP =
      "Names of the Modcron message's attachments to send along; * sends all of them. Empty sends"
          + " none. SOAR's file limit applies (20 MB by default). May use {{path}}.";

  static final String KEEP_FILES_HELP =
      "Off (the default): the Modcron message that leaves the node no longer carries the files it"
          + " sent; the result lists them in sentAttachments [{name, size}]. On: it keeps them, for"
          + " a node further on; a small server may then refuse to pass the result on after the"
          + " message was sent, for want of memory.";

  /**
   * The Modcron message after a send: the result names the files sent ({@code sentAttachments}:
   * [{name, size}]) and, unless {@code keep}, the message no longer carries them, so a large file
   * sent does not make the engine refuse the result onward once SOAR has the message.
   */
  static Message afterSend(
      Message in, String resultPath, ObjectNode result, Body body, boolean keep) throws NodeError {
    if (!body.files().isEmpty()) {
      ArrayNode sent = result.putArray("sentAttachments");
      for (Attachment a : body.files()) {
        sent.addObject().put("name", a.name()).put("size", a.size());
      }
    }
    Message out = Support.write(in, resultPath, result);
    if (!keep) {
      for (Attachment a : body.files()) {
        out = out.withoutAttachment(a.name());
      }
    }
    return out;
  }

  /** The service the node names, with its address and key. */
  static SoarIntegrationService service(NodeHost<?> host, String name) throws NodeError {
    if (Support.blank(name)) {
      throw new NodeError("No SOAR integration service is chosen");
    }
    SoarIntegrationService s = host.service(name.strip(), SoarIntegrationService.class);
    if (s == null || Support.blank(s.url())) {
      throw new NodeError("The service " + name.strip() + " has no SOAR address");
    }
    if (Support.blank(s.key())) {
      throw new NodeError("The service " + name.strip() + " has no integration key");
    }
    return s;
  }

  /** The base address of the integration API for a SOAR address. */
  static String base(String url) {
    String u = url.strip();
    while (u.endsWith("/")) {
      u = u.substring(0, u.length() - 1);
    }
    return u + API;
  }

  /**
   * A client of the integration API for one handler run or one check; close it when done. {@code
   * maxTries} 1 for the check at start, which cannot wait between tries.
   */
  static KitHttp client(NodeHost<?> host, SoarIntegrationService s, Duration timeout, int maxTries)
      throws NodeError {
    return client(host, s, timeout, maxTries, null);
  }

  /**
   * As above; for a POST with {@code prepaid}: its answer is read within the memory reserved before
   * it was sent, up to that reservation's answer cap.
   */
  static KitHttp client(
      NodeHost<?> host,
      SoarIntegrationService s,
      Duration timeout,
      int maxTries,
      Prepaid prepaid)
      throws NodeError {
    return client(host, s, timeout, maxTries, prepaid, 0);
  }

  /**
   * A client for a read ({@code GET}) whose answer is read under the node's working memory: JSON up
   * to {@code answerCap} bytes, a file up to SOAR's 20 MB.
   */
  static KitHttp reader(NodeHost<?> host, SoarIntegrationService s, Duration timeout, long answerCap)
      throws NodeError {
    return client(host, s, timeout, 5, null, answerCap);
  }

  private static KitHttp client(
      NodeHost<?> host,
      SoarIntegrationService s,
      Duration timeout,
      int maxTries,
      Prepaid prepaid,
      long answerCap)
      throws NodeError {
    String key = s.key().strip();
    try {
      KitHttp.Builder b = KitHttp.of(host, base(s.url()), TlsTrust.VERIFIED);
      if (prepaid != null) {
        b.memory(prepaid).answerCap(prepaid.answerCap);
      } else if (answerCap > 0) {
        b.answerCap(answerCap).attachmentCap(MAX_FILE);
      } else {
        b.answerCap(OTHER_ANSWER_CAP);
      }
      return b.service(SOAR)
          .timeout(timeout)
          .maxTries(maxTries)
          .secret(key)
          .secretHeader("Authorization", "Bearer " + key)
          .header("Accept", "application/json")
          .errorWords(Integration::words)
          .build();
    } catch (IllegalArgumentException e) {
      throw new NodeError("The SOAR address is not usable: " + Why.of(e));
    }
  }

  /**
   * SOAR's refusals in words, told apart by status (never by SOAR's text): 401 as the settings page
   * says it, a 403 with a {@code capability} key naming the capability switched off,
   * any other error with SOAR's own words ({@code {ok: false, error}}); null leaves the kit's. A
   * 403 without the key is put in the node's words by {@link #notAllowed}.
   */
  static String words(int status, String answer) {
    if (status == 401) {
      return KEY_REFUSED;
    }
    JsonNode j = null;
    try {
      j = Json.MAPPER.readTree(answer);
    } catch (RuntimeException notJson) {
      // the kit's words then
    }
    if (status == 403 && j != null && j.path("capability").isString()) {
      return switchedOff(j.path("capability").asString());
    }
    if (j != null && j.path("error").isString() && !j.path("error").asString().isBlank()) {
      return "SOAR answered " + status + ": " + j.path("error").asString();
    }
    return null;
  }

  /**
   * Whether an answer is a web page rather than SOAR's JSON, by the plugin kit's rule: its type
   * says HTML or XHTML; a type saying XML or JSON is not; otherwise a body starting with a tag other
   * than XML's own {@code <?xml}. The kit says an error status's page itself, in the same words;
   * this covers a 2xx page, which the kit passes on as an answer.
   */
  static boolean isPage(String contentType, String body) {
    String type = contentType == null ? "" : contentType.toLowerCase(java.util.Locale.ROOT);
    if (type.contains("text/html") || type.contains("application/xhtml")) {
      return true;
    }
    if (type.contains("xml") || type.contains("json")) {
      return false;
    }
    String t = body == null ? "" : body.stripLeading();
    return t.startsWith("<") && !t.startsWith("<?xml");
  }

  /** As above, for a whole answer. */
  static boolean isPage(KitAnswer a) {
    byte[] b = a.bytes();
    String start = new String(b, 0, Math.min(b.length, 64), StandardCharsets.UTF_8);
    return isPage(a.contentType(), start);
  }

  /**
   * What SOAR's address answered when it was a web page, never its text: "SOAR's address answered
   * with a web page, not SOAR (HTTP 502, 3,412 bytes): check the address".
   */
  static String webPage(int status, String size) {
    return "SOAR's address answered with a web page, not SOAR (HTTP "
        + status
        + ", "
        + size
        + "): check the address";
  }

  /** A byte count in words, such as "3,412 bytes". */
  static String bytes(long n) {
    return String.format(java.util.Locale.ROOT, "%,d bytes", n);
  }

  /** SOAR's JSON from a 2xx answer; a web page (a proxy's, a wrong address's) in words. */
  static JsonNode json(KitAnswer a) throws NodeError {
    if (isPage(a)) {
      throw new NodeError(webPage(a.status(), bytes(a.size())));
    }
    return a.json();
  }

  /**
   * The check when a node starts (and in a preview, as it changes nothing): {@code GET
   * /capabilities}. The node log names SOAR's version and the count of enabled capabilities; a
   * capability the node needs that is switched off, a refused key, or SOAR out of reach raises the
   * node's alarm in words. Never throws: the node runs on, and each message says what went wrong.
   * Returns SOAR's answer, or null when it could not be had.
   */
  static JsonNode check(NodeHost<?> host, String serviceName, Set<String> needs) {
    SoarIntegrationService s;
    try {
      s = service(host, serviceName);
    } catch (NodeError e) {
      host.log().warn(Why.of(e));
      host.alarm(e.getMessage());
      return null;
    }
    try {
      JsonNode j = Shared.capabilities(host, s);
      Set<String> enabled = new LinkedHashSet<>();
      for (JsonNode cap : j.path("capabilities")) {
        enabled.add(cap.path("id").asString(""));
      }
      host.log()
          .info(
              "SOAR "
                  + j.path("serverVersion").asString("(version not given)")
                  + ": "
                  + enabled.size()
                  + " capabilities enabled for this integration");
      List<String> off = new ArrayList<>();
      for (String need : needs) {
        if (!enabled.contains(need)) {
          off.add(need);
        }
      }
      if (off.isEmpty()) {
        host.clearAlarm();
        return j;
      }
      for (String o : off) {
        host.log().warn(switchedOff(o));
      }
      host.alarm(switchedOff(off.getFirst()));
      return j;
    } catch (NodeError e) {
      String what = s.key().isBlank() ? e.getMessage() : e.getMessage().replace(s.key(), "*****");
      host.log().warn("Checking SOAR failed: " + what);
      host.alarm(what);
      return null;
    } catch (com.modcron.node.Overloaded e) {
      // No working memory for the answer now: the check is only a check, the node runs on.
      host.log().warn("Checking SOAR was put off: " + Why.of(e));
      return null;
    }
  }

  /**
   * The answer to {@code GET /capabilities} shared by every node using the same service (the same
   * SOAR address and key): when a deploy starts many SOAR nodes at once, one asks and the others
   * wait for its answer. An answer is kept for {@link #FOR}, a failure for {@link #FAILED_FOR} (so a
   * key fixed in SOAR counts at the next deploy). Keyed by the address and a hash of the key, never
   * the key itself.
   */
  static final class Shared {
    private Shared() {}

    static final long FOR = Duration.ofSeconds(60).toNanos();
    static final long FAILED_FOR = Duration.ofSeconds(5).toNanos();

    /** An outcome: SOAR's answer, or the failure in words; when it was had. */
    private record Outcome(JsonNode answer, NodeError failure, long at) {
      boolean fresh(long now) {
        return now - at < (failure == null ? FOR : FAILED_FOR);
      }
    }

    private static final Map<String, Outcome> KEPT = new java.util.HashMap<>();
    private static final Map<String, Object> LOCKS = new java.util.HashMap<>();

    /** Tests only: forgets every kept answer. */
    static void forget() {
      synchronized (KEPT) {
        KEPT.clear();
      }
    }

    /** A random secret of this process, for the HMAC the kept answers are keyed by. */
    private static final byte[] SALT = new byte[32];

    static {
      new java.security.SecureRandom().nextBytes(SALT);
    }

    /**
     * What a kept answer is keyed by: the base address and an HMAC-SHA256 of the key under {@link
     * #SALT}, never the key, nor a plain hash of it that could be guessed if it were ever seen.
     */
    static String keyOf(SoarIntegrationService s) {
      try {
        javax.crypto.Mac mac = javax.crypto.Mac.getInstance("HmacSHA256");
        mac.init(new javax.crypto.spec.SecretKeySpec(SALT, "HmacSHA256"));
        byte[] h = mac.doFinal(s.key().strip().getBytes(StandardCharsets.UTF_8));
        return base(s.url()) + " " + java.util.HexFormat.of().formatHex(h);
      } catch (java.security.GeneralSecurityException e) {
        throw new IllegalStateException(e);
      }
    }

    static JsonNode capabilities(NodeHost<?> host, SoarIntegrationService s) throws NodeError {
      String key = keyOf(s);
      Object lock;
      synchronized (KEPT) {
        Outcome o = KEPT.get(key);
        if (o != null && o.fresh(System.nanoTime())) {
          return unwrap(o);
        }
        KEPT.values().removeIf(x -> !x.fresh(System.nanoTime()));
        lock = LOCKS.computeIfAbsent(key, k -> new Object());
      }
      synchronized (lock) {
        synchronized (KEPT) {
          Outcome o = KEPT.get(key); // another node may have asked meanwhile
          if (o != null && o.fresh(System.nanoTime())) {
            return unwrap(o);
          }
        }
        Outcome o;
        try (KitHttp c = client(host, s, CHECK_TIMEOUT, 1);
            KitAnswer a = c.send(KitRequest.get("/capabilities"))) {
          if (isPage(a)) {
            // At a node's start most likely a wrong address: these words say to check it.
            throw new NodeError(webPage(a.status(), bytes(a.size())));
          }
          o =
              new Outcome(
                  OddAnswer.object(a, "its capabilities", "capabilities", false),
                  null,
                  System.nanoTime());
        } catch (NodeError e) {
          o = new Outcome(null, e, System.nanoTime());
        }
        synchronized (KEPT) {
          KEPT.put(key, o);
          LOCKS.remove(key);
        }
        return unwrap(o);
      }
    }

    private static JsonNode unwrap(Outcome o) throws NodeError {
      if (o.failure() != null) {
        throw o.failure();
      }
      return o.answer();
    }
  }

  /**
   * After a call: a refused key, a switched-off capability or SOAR out of reach raise the node's
   * alarm (in the error's words); anything else leaves it as it is.
   */
  static void alarmFor(NodeHost<?> host, NodeError e) {
    if (e instanceof CallFailed f
        && (f.status() == 401 || capabilityOf(f) != null || f.kind().outage())) {
      host.alarm(f.getMessage());
    }
  }

  /**
   * The capability a 403 names: SOAR's 403 with a {@code capability} key means it is switched off;
   * null for any other error, such as a 403 without the key (the sender may not do this).
   */
  static String capabilityOf(CallFailed f) {
    if (f.status() != 403) {
      return null;
    }
    try {
      JsonNode c = Json.MAPPER.readTree(f.answer()).path("capability");
      return c.isString() ? c.asString() : null;
    } catch (RuntimeException notJson) {
      return null;
    }
  }

  /**
   * A 403 without a capability, in words for the call: SOAR does not let the sender do it (not a
   * member of the group, an announce group, the bot's inbound list), with SOAR's own words after.
   * Any other error as it is.
   */
  static NodeError notAllowed(NodeError e, String what) {
    if (e instanceof CallFailed f && f.status() == 403 && capabilityOf(f) == null) {
      String said = "";
      try {
        JsonNode j = Json.MAPPER.readTree(f.answer());
        said = j.path("error").asString("");
      } catch (RuntimeException notJson) {
        // no words of SOAR's then
      }
      return new NodeError("SOAR will not let " + what + (said.isBlank() ? "" : ": " + said));
    }
    return e;
  }

  /** The texts of a list field, rendered; the attachments of the message they name. */
  static List<Attachment> attachments(List<String> names, Message in) throws NodeError {
    return SoarBot.chosen(names, in);
  }

  /**
   * The body {text, sender, attachments?}, attachments as {name, mimeType, data (base64)}. Nothing
   * the size of a file is built: the body is streamed as it is sent, each file read from its
   * attachment and Base64-encoded a few kilobytes at a time, with its length known beforehand.
   */
  static Body body(String text, String sender, List<Attachment> files) throws NodeError {
    if (text.isBlank() && files.isEmpty()) {
      throw new NodeError("There is no text and no attachment to send");
    }
    if (text.length() > MAX_TEXT) {
      throw new NodeError("The text is longer than SOAR's limit of 65,536 characters");
    }
    checkSender(sender);
    checkSizes(files);
    ObjectNode head = Support.F.objectNode();
    head.put("text", text);
    head.put("sender", sender);
    return new Body(head, List.copyOf(files));
  }

  /** The body to send, streamed: the text and sender, then each file encoded as it is read. */
  record Body(ObjectNode head, List<Attachment> files) {
    /** The parts in order: JSON bytes, and between them each file's data (null marks one). */
    private List<byte[]> pieces() {
      String start = Json.MAPPER.writeValueAsString(head);
      start = start.substring(0, start.length() - 1); // the object stays open
      List<byte[]> p = new ArrayList<>();
      if (files.isEmpty()) {
        p.add((start + "}").getBytes(StandardCharsets.UTF_8));
        return p;
      }
      StringBuilder b = new StringBuilder(start).append(",\"attachments\":[");
      for (int i = 0; i < files.size(); i++) {
        Attachment a = files.get(i);
        if (i > 0) {
          b.append(',');
        }
        b.append("{\"name\":").append(Json.MAPPER.writeValueAsString(a.name()));
        if (a.contentType() != null) {
          b.append(",\"mimeType\":").append(Json.MAPPER.writeValueAsString(a.contentType()));
        }
        b.append(",\"data\":\"");
        p.add(b.toString().getBytes(StandardCharsets.UTF_8));
        p.add(null);
        b.setLength(0);
        b.append("\"}");
      }
      b.append("]}");
      p.add(b.toString().getBytes(StandardCharsets.UTF_8));
      return p;
    }

    /** The body's length in bytes, exactly as {@link #open} gives it. */
    long length() {
      long n = 0;
      int file = 0;
      for (byte[] piece : pieces()) {
        n += piece != null ? piece.length : base64Length(files.get(file++).size());
      }
      return n;
    }

    /** A fresh stream of the body (one per try). */
    InputStream open() {
      List<InputStream> parts = new ArrayList<>();
      int file = 0;
      for (byte[] piece : pieces()) {
        parts.add(
            piece != null
                ? new ByteArrayInputStream(piece)
                : new Base64Stream(files.get(file++).openStream()));
      }
      return new SequenceInputStream(Collections.enumeration(parts));
    }

    /** What a preview shows of it: the text and sender, and each file's name, type and size. */
    ObjectNode preview() {
      ObjectNode p = Support.F.objectNode();
      p.put("text", head.path("text").asString(""));
      p.put("sender", head.path("sender").asString(""));
      if (!files.isEmpty()) {
        ArrayNode a = p.putArray("attachments");
        for (Attachment f : files) {
          a.addObject()
              .put("name", f.name())
              .put("mimeType", f.contentType())
              .put("size", f.size());
        }
      }
      return p;
    }
  }

  /** The length of n bytes in Base64 with padding. */
  static long base64Length(long n) {
    return 4 * ((n + 2) / 3);
  }

  /** Base64 of a stream, encoded as it is read, a few kilobytes at a time. */
  static final class Base64Stream extends InputStream {
    private static final int CHUNK = 3 * 1024; // a multiple of 3: padding only at the end
    private final InputStream in;
    private byte[] out = new byte[0];
    private int at;
    private boolean done;

    Base64Stream(InputStream in) {
      this.in = in;
    }

    private boolean fill() throws IOException {
      while (at >= out.length) {
        if (done) {
          return false;
        }
        byte[] chunk = in.readNBytes(CHUNK);
        if (chunk.length < CHUNK) {
          done = true;
        }
        out = Base64.getEncoder().encode(chunk);
        at = 0;
      }
      return true;
    }

    @Override
    public int read() throws IOException {
      return fill() ? out[at++] & 0xff : -1;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      if (len == 0) {
        return 0;
      }
      if (!fill()) {
        return -1;
      }
      int n = Math.min(len, out.length - at);
      System.arraycopy(out, at, b, off, n);
      at += n;
      return n;
    }

    @Override
    public void close() throws IOException {
      in.close();
    }
  }

  /** The most bytes of SOAR's answer to a POST that does not wait: SOAR's are a few hundred. */
  static final long SEND_ANSWER_CAP = 64 * 1024;

  /** The most bytes of SOAR's answer to a POST that waits for the bot's replies. */
  static final long WAIT_ANSWER_CAP = 2L * 1024 * 1024;

  /**
   * The most bytes of any other answer (checks, lists, addresses): 10 MB, set here so that these
   * answers keep the same stop whatever the plugin kit gives by default.
   */
  static final long OTHER_ANSWER_CAP = 10L * 1024 * 1024;

  /** What largest file SOAR takes by default (its 20 MB). */
  static final long MAX_FILE = 20L * 1024 * 1024;

  /**
   * Working memory for the answer to a POST, reserved before it is sent, so that once it has been
   * sent nothing is refused for want of memory: the kit reads the answer within it (at most {@code
   * answerCap} bytes; a chunked answer is joined beside its chunks, twice that), and {@link #post}
   * parses it within it after the kit's part is given back (the bytes and a tree of about twice
   * them). Refused, nothing has been sent, in words.
   */
  static Prepaid prepay(NodeHost<?> host, long answerCap) throws NodeError {
    long bytes = 3 * answerCap + 64 * 1024;
    try {
      return new Prepaid(host.memory().reserve(bytes, Duration.ofSeconds(30)), answerCap);
    } catch (com.modcron.node.Overloaded e) {
      throw new NodeError(
          "Not sent: the server is short of working memory for SOAR's answer now: " + Why.of(e));
    }
  }

  /**
   * Working memory reserved before a POST, handed out to the kit as its {@link com.modcron.node.NodeMemory}: a
   * reservation within it never asks the server; only one past it does (which the answer cap
   * prevents). Closing it gives the whole back. Used by one thread.
   */
  static final class Prepaid implements com.modcron.node.NodeMemory, AutoCloseable {
    private final com.modcron.node.MemoryLease pool;
    final long answerCap;
    private long used;

    Prepaid(com.modcron.node.MemoryLease pool, long answerCap) {
      this.pool = pool;
      this.answerCap = answerCap;
    }

    private void take(long bytes) {
      if (used + bytes > pool.bytes()) {
        pool.grow(used + bytes - pool.bytes());
      }
      used += bytes;
    }

    @Override
    public com.modcron.node.MemoryLease reserve(long bytes) {
      take(bytes);
      long[] held = {bytes};
      return new com.modcron.node.MemoryLease() {
        @Override
        public long bytes() {
          return held[0];
        }

        @Override
        public void grow(long more) {
          take(more);
          held[0] += more;
        }

        @Override
        public Attachment attachment(String name, String contentType, byte[] b) {
          throw new UnsupportedOperationException("SOAR's JSON answers are not attachments");
        }

        @Override
        public void close() {
          used -= held[0];
          held[0] = 0;
        }
      };
    }

    @Override
    public com.modcron.node.MemoryLease reserve(long bytes, Duration wait) {
      return reserve(bytes);
    }

    @Override
    public void close() {
      pool.close();
    }
  }

  /**
   * Sends an action (a POST, PUT, PATCH or DELETE) and reads SOAR's JSON answer within the memory reserved before it was sent ({@link
   * #prepay}). Once it may have reached SOAR, every failure says it may or may not have been
   * carried out: the kit says so for a lost connection, a timeout and a 5xx; here also for an
   * answer that is too large or cannot be read.
   */
  static JsonNode post(KitHttp http, KitRequest post) throws NodeError {
    byte[] bytes;
    try (KitAnswer answer = http.send(post)) {
      if (isPage(answer)) {
        throw new NodeError(webPage(answer.status(), bytes(answer.size())) + KitHttp.NOT_REPEATED);
      }
      bytes = answer.bytes();
    } catch (CallFailed f) {
      if (f.status() >= 200 && f.status() < 300 && !f.getMessage().contains(KitHttp.NOT_REPEATED)) {
        throw new NodeError(f.getMessage() + KitHttp.NOT_REPEATED);
      }
      throw f;
    } catch (com.modcron.node.Overloaded e) {
      throw new NodeError(
          "SOAR's answer could not be read, as the server is short of memory: "
              + Why.of(e)
              + KitHttp.NOT_REPEATED);
    }
    if (bytes.length == 0) {
      return Support.F.objectNode();
    }
    try {
      return Json.MAPPER.readTree(bytes);
    } catch (RuntimeException e) {
      throw new NodeError(
          (Json.isTooDeep(e) ? "SOAR's answer is " + Json.TOO_DEEP_TEXT : "SOAR's answer is not JSON")
              + KitHttp.NOT_REPEATED);
    }
  }

  /** Refuses, before anything is sent, a file larger than SOAR takes. */
  static void checkSizes(List<Attachment> files) throws NodeError {
    for (Attachment a : files) {
      if (a.size() > MAX_FILE) {
        throw new NodeError(
            "Not sent: the attachment "
                + a.name()
                + " is "
                + String.format(java.util.Locale.ROOT, "%.1f", a.size() / 1048576.0)
                + " MB, more than SOAR's limit of 20 MB a file");
      }
    }
  }

  /** SOAR's rules for a sender, checked before anything is sent. */
  static void checkSender(String sender) throws NodeError {
    if (sender.isBlank()) {
      throw new NodeError("There is no sender");
    }
    if (sender.length() > 64) {
      throw new NodeError("The sender is longer than 64 characters");
    }
    if (sender.contains("+") || sender.contains("|")) {
      throw new NodeError("The sender may not contain + or |");
    }
  }

  /** A path segment: a bot or group name, encoded. */
  static String segment(String name) {
    return Support.enc(name);
  }

  /** A path with its query, as a preview shows it (under the integration API). */
  static String shown(String path, Map<String, String> query) {
    StringBuilder b = new StringBuilder(API).append(path);
    char sep = '?';
    for (Map.Entry<String, String> e : query.entrySet()) {
      b.append(sep)
          .append(e.getKey())
          .append('=')
          .append(java.net.URLEncoder.encode(e.getValue(), StandardCharsets.UTF_8));
      sep = '&';
    }
    return b.toString();
  }
}
