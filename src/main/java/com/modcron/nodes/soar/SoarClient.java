package com.modcron.nodes.soar;

import com.modcron.kit.Why;
import com.modcron.node.NodeError;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Calls the SOAR HTTP API with the JDK HTTP client. SOAR gives outside callers three kinds of
 * secret: one in the address (a group webhook), a bearer token for a bot webhook, and a bearer key
 * for a datatable. The caller says which with each call: a path that holds its secret, or a bearer
 * token. The client repeats a call that was throttled (429), and a call that is safe to repeat
 * (GET, HEAD, OPTIONS, and a datatable record's delete by number) that failed in transit or was
 * answered 502, 503 or 504, after the time SOAR asks for; any other call is never repeated after
 * an unknown outcome. It turns SOAR's error
 * answers into {@link SoarException}. A secret is never written to an error message: addresses are
 * left out of them.
 */
final class SoarClient {
  static final JsonMapper JSON = Json.MAPPER;

  /**
   * The most bytes of a JSON answer that are read; within it, the answer and the JSON parsed from
   * it are read into working memory reserved for them first (see {@link Downloads}).
   */
  static final long MAX_ANSWER_BYTES = 10L * 1024 * 1024;

  /** The most bytes of a file that are read, into working memory reserved for it first. */
  static final long MAX_DOWNLOAD_BYTES = 50L * 1024 * 1024;

  /** The most seconds one wait for a throttled call may take. */
  static final int MAX_WAIT_SECONDS = 60;

  /** How the client waits between tries; replaced in tests. */
  interface Sleeper {
    void sleep(long millis) throws InterruptedException;
  }

  /** A raw answer. */
  record Raw(int status, Map<String, String> headers, byte[] body, Downloads room)
      implements AutoCloseable {
    Raw(int status, Map<String, String> headers, byte[] body) {
      this(status, headers, body, null);
    }

    /**
     * The body parsed as JSON, the room for the tree reserved first beside the body's.
     *
     * @throws com.modcron.node.Overloaded in the server's words if there is no room for it
     */
    JsonNode json() {
      if (body.length == 0) {
        return JSON.createObjectNode();
      }
      if (room != null) {
        try {
          room.parsing(body.length);
        } catch (NodeError e) {
          throw new com.modcron.node.Overloaded(e.getMessage());
        }
      }
      return JSON.readTree(body);
    }

    /** Gives back the room held for the body and its tree. */
    @Override
    public void close() {
      if (room != null) {
        room.close();
      }
    }
  }

  private final HttpClient http;

  private final String base;
  private final Duration timeout;
  private final int maxTries;
  private final Sleeper sleeper;
  private final com.modcron.node.NodeMemory memory;

  /** Over {@code http}: the server's outbound path (see {@link Http}); nothing is counted. */
  SoarClient(HttpClient http, String base, Duration timeout, int maxTries, Sleeper sleeper) {
    this(http, base, timeout, maxTries, sleeper, com.modcron.node.NodeMemory.UNCOUNTED);
  }

  /** As above, its answers read under the node's working memory, {@code memory}. */
  SoarClient(
      HttpClient http,
      String base,
      Duration timeout,
      int maxTries,
      Sleeper sleeper,
      com.modcron.node.NodeMemory memory) {
    this.http = http;
    this.base = base.endsWith("/") ? base.substring(0, base.length() - 1) : base;
    this.timeout = timeout;
    this.maxTries = maxTries;
    this.sleeper = sleeper;
    this.memory = memory;
  }

  /** Any call with a JSON body; the answer's JSON, or an empty object when there is none. */
  JsonNode call(String method, String path, Map<String, String> query, JsonNode body, String bearer)
      throws SoarException, NodeError {
    return call(method, path, query, body, bearer, idempotent(method));
  }

  /**
   * As above; {@code repeatable} says the call may be sent again after an unknown outcome (only
   * for one where doing it twice is doing it once, such as deleting a record by its number).
   */
  JsonNode call(
      String method,
      String path,
      Map<String, String> query,
      JsonNode body,
      String bearer,
      boolean repeatable)
      throws SoarException, NodeError {
    byte[] bytes = body == null ? null : JSON.writeValueAsBytes(body);
    try (Raw raw =
        raw(
            method,
            path,
            query,
            bytes,
            body == null ? null : "application/json",
            bearer,
            MAX_ANSWER_BYTES,
            repeatable)) {
      return raw.json();
    } catch (com.modcron.node.Overloaded e) {
      throw noRoomToParse(method, e);
    } catch (RuntimeException e) {
      throw notJson(e);
    }
  }

  /**
   * No room to parse an answer that was read: refused in the server's words, and, once a call that
   * is not safe to repeat was sent, said to be maybe carried out (not "try later").
   */
  static RuntimeException noRoomToParse(String method, com.modcron.node.Overloaded e)
      throws NodeError {
    if (idempotent(method)) {
      return e;
    }
    throw new NodeError("No working memory to read SOAR's answer now: " + e.getMessage() + NOT_REPEATED);
  }

  /** What a SOAR answer that cannot be read is told as: too deep, or not JSON. */
  static NodeError notJson(RuntimeException e) {
    if (Json.isTooDeep(e)) {
      return new NodeError("SOAR's answer is " + Json.TOO_DEEP_TEXT, e);
    }
    return new NodeError("SOAR's answer is not JSON", e);
  }

  /** One call, with throttling handled. {@code bearer} may be null (a secret in the path). */
  Raw raw(
      String method,
      String path,
      Map<String, String> query,
      byte[] body,
      String contentType,
      String bearer)
      throws SoarException, NodeError {
    return raw(method, path, query, body, contentType, bearer, MAX_ANSWER_BYTES);
  }

  /** As above, with the most bytes of answer that will be read. */
  Raw raw(
      String method,
      String path,
      Map<String, String> query,
      byte[] body,
      String contentType,
      String bearer,
      long maxBytes)
      throws SoarException, NodeError {
    return raw(method, path, query, body, contentType, bearer, maxBytes, idempotent(method));
  }

  /**
   * A file, read under working memory into {@code into} (see {@link Downloads}): its body is held
   * there until {@link Downloads#attach} puts it on the message. At most {@link
   * #MAX_DOWNLOAD_BYTES}; tries as any GET.
   */
  Raw download(String path, String bearer, Downloads into) throws SoarException, NodeError {
    return raw("GET", path, null, null, null, bearer, MAX_DOWNLOAD_BYTES, true, into);
  }

  /**
   * As above, and {@code repeatable}: whether a try that may have been carried out (a lost
   * connection, a 502, 503 or 504) may be sent again.
   */
  Raw raw(
      String method,
      String path,
      Map<String, String> query,
      byte[] body,
      String contentType,
      String bearer,
      long maxBytes,
      boolean repeatable)
      throws SoarException, NodeError {
    return raw(method, path, query, body, contentType, bearer, maxBytes, repeatable, null);
  }

  /** As above; a 2xx body is read into {@code into} when it is not null. */
  private Raw raw(
      String method,
      String path,
      Map<String, String> query,
      byte[] body,
      String contentType,
      String bearer,
      long maxBytes,
      boolean repeatable,
      Downloads into)
      throws SoarException, NodeError {
    if (!path.startsWith("/") || path.startsWith("//") || path.contains("://")) {
      // Secrets are only ever sent to the SOAR server's own address.
      throw new NodeError("The path must start with a single / and be on the SOAR server");
    }
    // All the tries of one call, waits included, end within twice the time limit of one try: a
    // stalled or trickling answer must not hold a node for maxTries times the limit.
    long deadline = System.nanoTime() + totalLimit().toNanos();
    boolean mayHaveHappened = false; // an earlier try may have been carried out
    for (int attempt = 1; ; attempt++) {
      Raw r;
      Duration left = Duration.ofNanos(deadline - System.nanoTime());
      Duration limit = left.compareTo(timeout) < 0 ? left : timeout;
      if (limit.toMillis() < 1000) {
        limit = Duration.ofSeconds(1);
      }
      try {
        r = once(method, path, query, body, contentType, bearer, maxBytes, limit, into);
      } catch (Unsent e) {
        // Nothing was sent, so trying again cannot repeat anything.
        boolean more = attempt < maxTries;
        if (more && retryInTime(deadline, waitMillis(null, attempt))) {
          continue;
        }
        throw new NodeError(Why.of(e) + givenUp(more), e);
      } catch (Lost e) {
        // The call may have been acted on: only one that is safe to repeat is sent again.
        boolean more = repeatable && attempt < maxTries;
        if (more && retryInTime(deadline, waitMillis(null, attempt))) {
          mayHaveHappened = true;
          continue;
        }
        throw new NodeError(Why.of(e) + unknown(repeatable) + givenUp(more), e);
      }
      int status = r.status();
      if (status >= 200 && status < 300) {
        return r;
      }
      // A DELETE repeated after a try that may have gone through: "not found" now means it is
      // deleted, as asked.
      if (status == 404 && mayHaveHappened && repeatable && method.equalsIgnoreCase("DELETE")) {
        return new Raw(204, r.headers(), new byte[0]);
      }
      if (retryable(repeatable, status)
          && attempt < maxTries
          && retryInTime(deadline, waitMillis(r.headers().get("retry-after"), attempt))) {
        mayHaveHappened |= status >= 500;
        continue;
      }
      SoarException failure = error(status, r.body());
      if (status >= 500 && !repeatable) {
        throw new SoarException(status, failure.getMessage() + unknown(repeatable));
      }
      throw failure;
    }
  }

  /** The most time all the tries of one call may take, waits included: twice one try's limit. */
  Duration totalLimit() {
    return timeout.multipliedBy(2);
  }

  /** Waits before the next try if it can still start before the deadline; false if not. */
  private boolean retryInTime(long deadline, long waitMillis) throws NodeError {
    // A try needs some time of its own: at least a second after the wait.
    if (System.nanoTime() + (waitMillis + 1000) * 1_000_000L >= deadline) {
      return false;
    }
    pause(waitMillis);
    return true;
  }

  /**
   * Said when the deadline, not the number of tries, ended the call: {@code byDeadline} is true when
   * another try was allowed and {@link #retryInTime} refused it for want of time. Decided by that
   * refusal, not by reading the clock again, so the words do not depend on how promptly a timeout
   * fired.
   */
  private String givenUp(boolean byDeadline) {
    return byDeadline
        ? " (given up after " + totalLimit().toSeconds() + " s, the limit for all tries)"
        : "";
  }

  /** What is added to an error when a call that is not safe to repeat may have been carried out. */
  static final String NOT_REPEATED =
      "; the request may or may not have been carried out (not repeated, as it is not safe to"
          + " repeat)";

  private static String unknown(boolean repeatable) {
    return repeatable ? "" : NOT_REPEATED;
  }

  /** Whether a method only reads: it may be sent again whatever came of the first try. */
  static boolean idempotent(String method) {
    return switch (method.toUpperCase(java.util.Locale.ROOT)) {
      case "GET", "HEAD", "OPTIONS" -> true;
      default -> false;
    };
  }

  /**
   * Whether an error answer is worth another try. A 429 was refused, so any method may be sent
   * again; a 502, 503 or 504 may come after SOAR did the work (and SOAR has no idempotency key), so
   * only a call that is safe to repeat is.
   */
  static boolean retryable(boolean repeatable, int status) {
    if (status == 429) {
      return true;
    }
    return repeatable && (status == 502 || status == 503 || status == 504);
  }

  /** Waits with the client's sleeper. */
  void pause(long millis) throws NodeError {
    try {
      sleeper.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new NodeError("The call to SOAR was interrupted");
    }
  }

  /** The most tries {@link #raw} makes; a caller that repeats calls itself keeps to it too. */
  int maxTries() {
    return maxTries;
  }

  /**
   * A call that failed before any of it was sent (the connection was refused or could not be made
   * in time): repeating it cannot repeat its effect. The message never holds the address.
   */
  static final class Unsent extends Exception {
    Unsent(String message) {
      super(message);
    }
  }

  /**
   * A call that failed after it was sent (the connection dropped, or no answer in time): SOAR may
   * have acted on it. The message never holds the address.
   */
  static final class Lost extends Exception {
    Lost(String message) {
      super(message);
    }
  }

  /**
   * Exactly one try, whatever the status: the caller decides what an error status means. Only the
   * address check, a malformed address and an interrupt are {@link NodeError}s; a connection that
   * fails is {@link Unsent} or {@link Lost}, so a caller whose call must not happen twice (SOAR
   * Bot's POST) can tell whether repeating it is safe.
   */
  Raw once(
      String method,
      String path,
      Map<String, String> query,
      byte[] body,
      String contentType,
      String bearer,
      long maxBytes)
      throws NodeError, Unsent, Lost {
    return once(method, path, query, body, contentType, bearer, maxBytes, timeout, null);
  }

  private Raw once(
      String method,
      String path,
      Map<String, String> query,
      byte[] body,
      String contentType,
      String bearer,
      long maxBytes,
      Duration limit,
      Downloads into)
      throws NodeError, Unsent, Lost {
    if (!path.startsWith("/") || path.startsWith("//") || path.contains("://")) {
      // Secrets are only ever sent to the SOAR server's own address.
      throw new NodeError("The path must start with a single / and be on the SOAR server");
    }
    String url = url(path, query);
    checkAddress(url);
    HttpResponse<java.io.InputStream> response;
    byte[] data;
    Downloads room = null;
    try {
      HttpRequest.Builder b =
          HttpRequest.newBuilder(URI.create(url))
              .timeout(limit)
              // A download takes the file's own type; everything else is JSON.
              .header("Accept", into != null ? "*/*" : "application/json");
      if (bearer != null) {
        b.header("Authorization", "Bearer " + bearer);
      }
      if (contentType != null) {
        b.header("Content-Type", contentType);
      }
      b.method(
          method,
          body == null
              ? HttpRequest.BodyPublishers.noBody()
              : HttpRequest.BodyPublishers.ofByteArray(body));
      response = http.send(b.build(), HttpResponse.BodyHandlers.ofInputStream());
      int status = response.statusCode();
      long length = response.headers().firstValueAsLong("content-length").orElse(-1);
      if (status < 200 || status >= 300) {
        // SOAR's error answer, never a file: read as a JSON answer is, not counted.
        data = read(response.body(), MAX_ANSWER_BYTES);
      } else if (into != null) {
        // A file: room for it is reserved before it is read, and it is read into that room.
        try (java.io.InputStream in = response.body()) {
          data = into.read(in, length, maxBytes, limit);
        }
      } else if (!idempotent(method)) {
        // The answer to a write is read as before, not counted: it is sent already, and a
        // refusal for want of room now would refuse what was done.
        data = read(response.body(), maxBytes);
      } else {
        // JSON: read into room reserved for it, kept with the answer until it is parsed.
        room = new Downloads(memory, false);
        try (java.io.InputStream in = response.body()) {
          data = room.read(in, length, maxBytes, limit);
        } catch (IOException | RuntimeException | NodeError e) {
          room.close();
          throw e;
        }
      }
    } catch (com.modcron.node.Overloaded e) {
      if (!idempotent(method)) {
        // Sent: no room to read the answer is not "try later", which would send it again.
        throw new NodeError("No working memory to read SOAR's answer now: " + e.getMessage() + NOT_REPEATED);
      }
      throw e;
    } catch (NodeError e) {
      throw idempotent(method) ? e : new NodeError(e.getMessage() + NOT_REPEATED);
    } catch (IllegalArgumentException e) {
      throw new NodeError("The SOAR address or path is not valid");
    } catch (java.net.http.HttpConnectTimeoutException e) {
      throw new Unsent("Could not connect to SOAR within 10 seconds");
    } catch (java.net.http.HttpTimeoutException e) {
      throw new Lost("SOAR did not answer within " + limit.toSeconds() + " seconds");
    } catch (Downloads.AnswerEnded e) {
      throw new Lost(e.getMessage());
    } catch (IOException e) {
      if (e.getClass() == IOException.class && e.getCause() != null && e.getMessage() != null) {
        // the server's own words (the outbound proxy refused, or the certificate is not trusted)
        if (e.getCause() instanceof javax.net.ssl.SSLException) {
          throw new Unsent("The TLS connection to SOAR failed: " + e.getMessage());
        }
        throw new Lost("The call to SOAR failed: " + e.getMessage());
      }
      if (refused(e)) {
        throw new Unsent("The call to SOAR failed: " + e.getClass().getSimpleName());
      }
      throw new Lost("The call to SOAR failed: " + e.getClass().getSimpleName());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new NodeError("The call to SOAR was interrupted");
    }
    Map<String, String> h = new LinkedHashMap<>();
    response.headers().map().forEach((k, v) -> h.put(k.toLowerCase(), String.join(", ", v)));
    return new Raw(response.statusCode(), h, data, room);
  }

  /** Whether the connection was never made (so nothing of the request was sent). */
  static boolean refused(Throwable e) {
    for (Throwable t = e; t != null; t = t.getCause()) {
      if (t instanceof java.net.ConnectException
          || t instanceof java.net.UnknownHostException
          || t instanceof java.net.NoRouteToHostException) {
        return true;
      }
    }
    return false;
  }

  /** Reads at most {@code limit} bytes; a longer answer is an error. */
  static byte[] read(java.io.InputStream in, long limit) throws IOException, NodeError {
    try (in) {
      byte[] data = in.readNBytes((int) Math.min(Integer.MAX_VALUE - 8, limit + 1));
      if (data.length > limit) {
        throw new NodeError("The answer is larger than " + Downloads.megabytes(limit));
      }
      return data;
    }
  }

  /**
   * How long to wait: what Retry-After says (seconds), else 1, 2, 4 ... seconds; at most a minute.
   */
  static long waitMillis(String retryAfter, int attempt) {
    long seconds = 1L << Math.min(attempt - 1, 6);
    if (retryAfter != null && retryAfter.strip().matches("\\d+")) {
      seconds = Long.parseLong(retryAfter.strip());
    }
    return Math.min(MAX_WAIT_SECONDS, Math.max(0, seconds)) * 1000;
  }

  /** SOAR's error answers: {@code {"error": "..."}}, or from webhooks {@code {ok:false, error}}. */
  static SoarException error(int status, byte[] body) {
    String message = "";
    try {
      JsonNode json = JSON.readTree(body);
      JsonNode e = json.path("error");
      message = e.isString() ? e.asString() : e.path("message").asString("");
      if (!message.isEmpty() && json.path("botState").isString()) {
        // The remote caller API's 409 says why: the bot is terminated or in direct mode.
        message += " (botState: " + json.path("botState").asString() + ")";
      }
    } catch (RuntimeException ignored) {
      // Not JSON: keep the text below.
    }
    if (message.isEmpty()) {
      String text = new String(body, StandardCharsets.UTF_8).strip().replaceAll("\\s+", " ");
      message = text.isEmpty() ? "no message" : text.substring(0, Math.min(300, text.length()));
    }
    return new SoarException(status, message);
  }

  /**
   * The one check before a call goes out (it may carry a bearer secret, or a webhook secret in its
   * path): the address must parse, have no user info, be on exactly the scheme, host and port of
   * the service's SOAR address (the only host on the allow-list), stay under that address's own
   * path, hold no encoded slash or backslash ({@code %2f}, {@code %5c}, any case) and no backslash
   * in its path (as GOWA's plugin does: a proxy may decode them), and have no {@code .} or {@code
   * ..} path segment (also written {@code %2e}, or with {@code ;...} or {@code :...} after it, also
   * written {@code %3b} or {@code %3a}). The error names the
   * scheme, host and port only: the path may hold a webhook secret.
   */
  void checkAddress(String url) throws NodeError {
    checkAddress(base, url);
  }

  /** As {@link #checkAddress(String)}, for the SOAR address {@code base}. */
  static void checkAddress(String base, String url) throws NodeError {
    URI u;
    try {
      u = new URI(url);
    } catch (java.net.URISyntaxException e) {
      throw new NodeError("The SOAR address or path is not valid");
    }
    URI b = URI.create(base);
    String basePath = b.getRawPath() == null ? "" : b.getRawPath();
    String path = u.getRawPath() == null ? "" : u.getRawPath();
    boolean ok =
        u.getRawUserInfo() == null
            && u.getHost() != null
            && origin(u).equals(origin(b))
            && (path.equals(basePath) || path.startsWith(basePath + "/"));
    if (!ok) {
      throw new NodeError(
          "Refusing to call "
              + origin(u)
              + ": only the SOAR server ("
              + origin(b)
              + ") is called, as calls may carry a secret");
    }
    String lower = path.toLowerCase(java.util.Locale.ROOT);
    if (lower.contains("%2f") || lower.contains("%5c") || path.indexOf('\\') >= 0) {
      // A proxy in front of SOAR may decode them, and %2e%2e%2f would become ../
      throw new NodeError(
          "The path holds an encoded / or \\ (%2f, %5c) or a \\; SOAR paths never need one");
    }
    for (String segment : path.split("/", -1)) {
      // A server or proxy may treat what follows ; or : as parameters (/..;/ is ..), and may
      // decode %3b and %3a first: compare what is before the first of them.
      String d =
          segment
              .replaceAll("(?i)%3a|%3b", ";")
              .replaceFirst("[;:].*", "")
              .replaceAll("(?i)%2e", ".");
      if (d.equals(".") || d.equals("..")) {
        throw new NodeError("The path has a '" + d + "' segment; SOAR paths never need one");
      }
    }
  }

  /**
   * The path (under the service's address) of a whole address SOAR gave, such as an attachment's
   * {@code url}, after {@link #checkAddress}: an address on any other origin, or outside the
   * service's path, is refused, because the call would carry the caller key.
   */
  String pathOf(String url) throws NodeError {
    checkAddress(url);
    URI u = URI.create(url);
    String basePath = URI.create(base).getRawPath();
    basePath = basePath == null ? "" : basePath;
    String path = u.getRawPath().substring(basePath.length());
    if (path.isEmpty()) {
      path = "/";
    }
    return u.getRawQuery() == null ? path : path + "?" + u.getRawQuery();
  }

  /** scheme://host:port of an address, with default ports filled in. */
  static String origin(URI u) {
    String scheme = u.getScheme() == null ? "" : u.getScheme().toLowerCase();
    int port = u.getPort() >= 0 ? u.getPort() : scheme.equals("https") ? 443 : 80;
    return scheme + "://" + (u.getHost() == null ? "" : u.getHost().toLowerCase()) + ":" + port;
  }

  /** A full address from a path such as {@code /api/public/datatables/t/records}. */
  String url(String path, Map<String, String> query) {
    String u = base + (path.startsWith("/") ? "" : "/") + path;
    if (query == null || query.isEmpty()) {
      return u;
    }
    StringBuilder b = new StringBuilder(u).append(u.contains("?") ? '&' : '?');
    boolean first = true;
    for (Map.Entry<String, String> e : query.entrySet()) {
      if (e.getValue() == null) {
        continue;
      }
      if (!first) {
        b.append('&');
      }
      first = false;
      b.append(URLEncoder.encode(e.getKey(), StandardCharsets.UTF_8))
          .append('=')
          .append(URLEncoder.encode(e.getValue(), StandardCharsets.UTF_8).replace("+", "%20"));
    }
    return b.toString();
  }

  /** An empty object, for building request bodies. */
  static ObjectNode object() {
    return JSON.createObjectNode();
  }
}
