package com.modcron.nodes.soar;

import com.modcron.kit.Why;
import com.modcron.node.HttpReply;
import com.modcron.node.Logger;
import com.modcron.node.Overloaded;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * What an inbound trigger answers its caller when the engine refuses an emit because the flow is
 * backed up ({@link Overloaded}): 503 with {@code Retry-After} and the code {@code flow-busy}, so a
 * caller can tell it from a stopped or disabled trigger ("Unavailable."). The body never says which
 * node is backed up (the endpoints are public); the node log does, at most once in ten seconds per
 * node, with a count of the refusals in between.
 */
final class FlowBusy {

  static final String CODE = "flow-busy";
  static final String RETRY_AFTER_SECONDS = "5";
  private static final String BODY =
      "{\"error\":{\"code\":\""
          + CODE
          + "\",\"message\":\"The flow is not taking messages now; try again later.\"}}";
  static final long LOG_EVERY_NANOS = TimeUnit.SECONDS.toNanos(10);

  private final LongSupplier nanos;
  private long lastLogged;
  private boolean logged;
  private int unlogged;

  FlowBusy() {
    this(System::nanoTime);
  }

  FlowBusy(LongSupplier nanos) {
    this.nanos = nanos;
  }

  /** The answer: 503, {@code Retry-After: 5}, the {@code flow-busy} JSON error. */
  static HttpReply reply() {
    return new HttpReply(
        503,
        Map.of("Content-Type", "application/json", "Retry-After", RETRY_AFTER_SECONDS),
        BODY.getBytes(StandardCharsets.UTF_8));
  }

  /** Writes the full reason as one warn line, unless one was written in the last ten seconds. */
  void note(Logger log, Overloaded e) {
    String line;
    synchronized (this) {
      long now = nanos.getAsLong();
      if (logged && now - lastLogged < LOG_EVERY_NANOS) {
        unlogged++;
        return;
      }
      line =
          "A message was refused, the flow is backed up: "
              + Why.of(e)
              + (unlogged == 0 ? "" : " (" + unlogged + " more refused since the last line)");
      logged = true;
      lastLogged = now;
      unlogged = 0;
    }
    log.warn(line);
  }

  /** Notes it and returns the answer. */
  HttpReply answer(Logger log, Overloaded e) {
    note(log, e);
    return reply();
  }
}
