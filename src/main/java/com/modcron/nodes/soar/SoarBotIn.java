package com.modcron.nodes.soar;

import com.modcron.kit.Why;
import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.HttpReply;
import com.modcron.node.HttpRequest;
import com.modcron.node.NodeType;
import com.modcron.node.Overloaded;
import com.modcron.node.PendingReply;
import com.modcron.node.Problem;
import com.modcron.node.Registration;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;

@NodeType(
    id = "soar-bot-in",
    takesOutsideInput = true,
    name = "SOAR Bot In",
    category = "soar-earlier",
    icon = "robot",
    description =
        "Sends one message into the flow for each message a SOAR bot sends to a remote caller that"
            + " has a reply URL (SOAR: Edit bot → Remote callers): SOAR posts each one to a path of"
            + " this server, <server>/hooks/<namespace id><path> on the standard listener. Every"
            + " post must be signed: X-SOAR-Signature sha256=<hex> is the HMAC-SHA256, with the"
            + " caller's signing secret, of X-SOAR-Timestamp, a dot and the body; a missing or"
            + " wrong signature, or a timestamp more than 300 seconds from this server's clock, is"
            + " answered 401 and sends nothing; the node log says why (at most one line in ten"
            + " seconds, never the secret). The payload is what SOAR posts ({event, bot,"
            + " caller, seq, messageId, direction, from, text, sentAt, attachments}), with the tag"
            + " soar-bot-reply. SOAR repeats a post that is not answered with 2xx (after 2 and 8"
            + " seconds), so the node answers 200 at once and drops a post whose seq it has seen"
            + " already (it keeps the last 500 in its node context). A body that is not a JSON"
            + " object is answered 400, a missing signing secret 503, and a disabled trigger"
            + " answers 503 (also while it is reset, restarted after a crash or redeployed, and"
            + " while it is hard failed until a reset: its path is held with Retry-After, never"
            + " 404); while the flow has no room the answer is 503 with Retry-After and the code"
            + " 'flow-busy' (the node log says which node), and SOAR's next try may get through."
            + " Attachment addresses need the caller key: fetch them with SOAR Bot. If the node's"
            + " context is full, so that the seq cannot be remembered, the post is sent on all the"
            + " same; the node's alarm says 'Replay memory not stored: context is full' (and the"
            + " node log, at most once in ten seconds), and a repeat of it is still dropped while"
            + " the node runs. The alarm ends when a seq is remembered again. A trigger has no"
            + " error output."
            + Help.OLDER_API)
public class SoarBotIn implements TriggerNode<SoarBotIn.Config> {

  /** The most seconds a post's timestamp may be from the server's clock. */
  static final long WINDOW_SECONDS = 300;

  /** How many seqs are kept to drop SOAR's repeated posts. */
  static final int KEEP_SEQS = 500;

  static final String SEEN = "seenSeqs";

  static final String TAG = "soar-bot-reply";

  public record Config(
      @Field(
              label = "Listener",
              kind = FieldKind.LISTENER,
              pathField = "path",
              help =
                  "The HTTP listener for flows that SOAR posts to. Empty or default is the standard"
                      + " listener: the node is then reached at /hooks/<namespace id><path> (the"
                      + " ID, not the name: a rename changes nothing). Any other name is an extra"
                      + " listener of the server (a server setting), where the node is reached at"
                      + " the whole path on that listener's own port.")
          String listener,
      @Field(
              label = "Path",
              kind = FieldKind.TEXT,
              required = true,
              defaultValue = "\"/soar/bot-replies\"",
              help =
                  "The path SOAR posts to, relative to the namespace, for example"
                      + " /soar/support-replies. Set <server>/hooks/<namespace id><path> as the"
                      + " remote caller's reply URL in SOAR. Posts are signed, so the path need"
                      + " not be secret.")
          String path,
      @Field(
              label = "Signing secret",
              kind = FieldKind.SECRET,
              required = true,
              help =
                  "The name of the secret that holds the caller's signing secret (SOAR: Edit"
                      + " bot → Remote callers → Copy signing secret). Every post is checked"
                      + " against it.")
          String signingSecret) {}

  private Registration hook;
  private final FlowBusy busy = new FlowBusy();
  private final Refusals refusals = new Refusals();

  @Override
  public void start(TriggerHost<Config> host) {
    Config c = host.config();
    String name = c.listener() == null ? "" : c.listener().strip();
    var source = name.isEmpty() || name.equals("default") ? host.http() : host.http(name);
    hook =
        source.listen("POST", c.path().strip(), (request, reply) -> handle(host, request, reply));
  }

  private void handle(TriggerHost<Config> host, HttpRequest request, PendingReply reply) {
    String secretName = host.config().signingSecret();
    String secret = Support.blank(secretName) ? null : host.secret(secretName.strip());
    if (secret == null || secret.isBlank()) {
      host.log().warn("There is no signing secret: the post from SOAR is refused");
      reply.send(HttpReply.text(503, "no signing secret"));
      return;
    }
    long now = host.now().getEpochSecond();
    String refused = refusal(secret.strip(), request, now);
    if (refused != null) {
      refusals.note(host.log(), now, refused, secretName.strip());
      reply.send(HttpReply.text(401, "bad signature"));
      return;
    }
    JsonNode body;
    try {
      body = SoarClient.JSON.readTree(request.body() == null ? new byte[0] : request.body());
    } catch (RuntimeException e) {
      reply.send(HttpReply.text(400, Json.isTooDeep(e) ? Json.TOO_DEEP_BODY : "not JSON"));
      return;
    }
    if (body == null || !body.isObject()) {
      reply.send(HttpReply.text(400, "not a JSON object"));
      return;
    }
    JsonNode seq = body.path("seq");
    Context ctx = host.context(Context.Level.NODE);
    boolean fresh;
    try {
      fresh = !seq.isNumber() || !unsaved.contains(seq.asLong()) && firstTime(ctx, seq.asLong());
      if (replayAlarm) {
        replayAlarm = false;
        clearReplayAlarm(host);
      }
    } catch (ContextFull e) {
      // Never lose or block a message because context is full: it is sent on, with the alarm.
      fresh = remembered(host, seq.asLong(), e);
    }
    if (!fresh) {
      reply.send(HttpReply.json(200, Support.ok()));
      return;
    }
    try {
      host.emit("out", host.newMessage(body.deepCopy()).withTags(Set.of(TAG)));
      reply.send(HttpReply.json(200, Support.ok()));
    } catch (Overloaded e) {
      if (seq.isNumber()) {
        forget(ctx, seq.asLong()); // SOAR's next try may get through
      }
      reply.send(busy.answer(host.log(), e));
    } catch (TriggerDisabled e) {
      if (seq.isNumber()) {
        forget(ctx, seq.asLong()); // SOAR's next try may get through
      }
      reply.send(HttpReply.text(503, "this trigger is disabled"));
    }
  }

  /** Seqs sent on while the context refused to remember them: in memory only, at most KEEP_SEQS. */
  private final java.util.Set<Long> unsaved =
      java.util.Collections.synchronizedSet(new java.util.LinkedHashSet<>());

  private volatile boolean replayAlarm;
  private long lastWarned;
  private int unwarned;

  /**
   * The seq could not be remembered (the context is full): it is sent on all the same, and noted in
   * memory so SOAR's retry of it while the node runs is still dropped. The node's alarm says so,
   * and a warn line, at most one in ten seconds, with the count in between.
   *
   * @return whether to send it on: false if it is a retry of one noted in memory
   */
  private boolean remembered(TriggerHost<Config> host, long seq, ContextFull e) {
    boolean fresh = unsaved.add(seq);
    synchronized (unsaved) {
      while (unsaved.size() > KEEP_SEQS) {
        unsaved.remove(unsaved.iterator().next());
      }
    }
    String text =
        "Replay memory not stored: context is full. Posts are sent on all the same, but a post"
            + " SOAR sends again may be sent on twice until room is freed in the context (or"
            + " modcron.context.memory is raised). "
            + Why.of(e);
    try {
      host.alarm(text);
    } catch (TriggerDisabled stale) {
      // the engine refuses the emit that follows; nothing more here
    }
    replayAlarm = true;
    long now = System.nanoTime();
    boolean warn;
    int more;
    synchronized (this) {
      warn =
          lastWarned == 0 || now - lastWarned >= java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
      more = unwarned;
      if (warn) {
        lastWarned = now;
        unwarned = 0;
      } else {
        unwarned++;
      }
    }
    if (warn) {
      host.log().warn(text + (more == 0 ? "" : " (" + more + " more posts since the last line)"));
    }
    return fresh;
  }

  private void clearReplayAlarm(TriggerHost<Config> host) {
    // The seqs sent on while it was refused are written now; any that still cannot be stays in
    // memory, and the alarm with it.
    java.util.List<Long> pending;
    synchronized (unsaved) {
      pending = new java.util.ArrayList<>(unsaved);
    }
    for (Long seq : pending) {
      try {
        firstTime(host.context(Context.Level.NODE), seq);
        unsaved.remove(seq);
      } catch (ContextFull e) {
        replayAlarm = true;
        return;
      }
    }
    try {
      host.clearAlarm();
    } catch (TriggerDisabled stale) {
      // stale: nothing to clear
    }
  }

  /**
   * Why a post is refused, in words for the node log; null when it carries a valid signature:
   * {@code sha256=<hex>} of HMAC-SHA256(secret, ts + "." + raw body), compared in constant time,
   * and a timestamp within the window of {@code now}. The words never hold the secret, the
   * signature or the body.
   */
  static String refusal(String secret, HttpRequest request, long now) {
    String ts = request.header("X-SOAR-Timestamp");
    String signature = request.header("X-SOAR-Signature");
    if (ts == null || signature == null) {
      return "it has no X-SOAR-Signature or no X-SOAR-Timestamp, so it was not signed by SOAR";
    }
    if (!ts.strip().matches("\\d{1,12}")) {
      return "its X-SOAR-Timestamp is not a time in seconds";
    }
    ts = ts.strip();
    long off = now - Long.parseLong(ts);
    if (Math.abs(off) > WINDOW_SECONDS) {
      return "its timestamp is "
          + Math.abs(off)
          + " s "
          + (off > 0 ? "behind" : "ahead of")
          + " this server's clock (at most "
          + WINDOW_SECONDS
          + " s): check the clocks, or SOAR sent it again much later";
    }
    byte[] mac;
    try {
      Mac m = Mac.getInstance("HmacSHA256");
      m.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
      m.update((ts + ".").getBytes(StandardCharsets.UTF_8));
      mac = m.doFinal(request.body() == null ? new byte[0] : request.body());
    } catch (GeneralSecurityException e) {
      return "its signature could not be checked: " + Why.of(e);
    }
    byte[] expected =
        ("sha256=" + HexFormat.of().formatHex(mac)).getBytes(StandardCharsets.US_ASCII);
    byte[] given =
        signature.strip().toLowerCase(java.util.Locale.ROOT).getBytes(StandardCharsets.UTF_8);
    return MessageDigest.isEqual(expected, given) ? null : WRONG_SIGNATURE;
  }

  /** Why a post whose signature does not match is refused. */
  static final String WRONG_SIGNATURE =
      "its signature does not match the signing secret: check that the secret holds the caller's"
          + " current signing secret (SOAR: Edit bot → Remote callers → Copy signing secret)";

  /**
   * The node log's line for refused posts: the first at once, then at most one in {@link
   * SoarBotIn#LOG_EVERY_SECONDS}, with a count of those in between, so a caller with a wrong
   * secret cannot fill the log.
   */
  static final class Refusals {
    private boolean logged;
    private long lastLogged;
    private int unlogged;

    void note(com.modcron.node.Logger log, long now, String why, String secretName) {
      String line;
      synchronized (this) {
        if (logged && now - lastLogged < LOG_EVERY_SECONDS) {
          unlogged++;
          return;
        }
        line =
            "A post was refused (401), checked with the secret '"
                + secretName
                + "': "
                + why
                + (unlogged == 0 ? "" : " (" + unlogged + " more refused since the last line)");
        logged = true;
        lastLogged = now;
        unlogged = 0;
      }
      log.warn(line);
    }
  }

  /** At most one line about refused posts in this many seconds. */
  static final long LOG_EVERY_SECONDS = 10;

  /** Adds the seq to those seen; false if it was there already. */
  static boolean firstTime(Context ctx, long seq) {
    boolean[] fresh = {false};
    ctx.update(
        SEEN,
        old -> {
          fresh[0] = true;
          ArrayNode seqs = Support.F.arrayNode();
          if (old != null && old.isArray()) {
            for (JsonNode s : old) {
              if (s.asLong() == seq) {
                fresh[0] = false;
                return old;
              }
              seqs.add(s.asLong());
            }
          }
          seqs.add(seq);
          while (seqs.size() > KEEP_SEQS) {
            seqs.remove(0);
          }
          return seqs;
        });
    return fresh[0];
  }

  private static void forget(Context ctx, long seq) {
    ctx.update(
        SEEN,
        old -> {
          ArrayNode seqs = Support.F.arrayNode();
          if (old != null && old.isArray()) {
            for (JsonNode s : old) {
              if (s.asLong() != seq) {
                seqs.add(s.asLong());
              }
            }
          }
          return seqs;
        });
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    if (hook != null) {
      hook.close();
      hook = null;
    }
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (Support.blank(c.path()) || !c.path().strip().startsWith("/")) {
      problems.add(Problem.error("path", "A path starting with / is required."));
    }
    if (Support.blank(c.signingSecret())) {
      problems.add(
          Problem.error(
              "signingSecret", "Name the secret that holds the caller's signing secret."));
    } else if (!draft.secretExists(c.signingSecret().strip())) {
      problems.add(Problem.warning("signingSecret", "There is no secret with this name yet."));
    }
    return problems;
  }
}
