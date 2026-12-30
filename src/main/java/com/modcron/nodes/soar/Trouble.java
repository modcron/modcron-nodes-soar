package com.modcron.nodes.soar;

import com.modcron.kit.CallFailed;
import com.modcron.node.NodeError;
import java.time.Duration;

/**
 * What a trigger does after a call to SOAR that failed, by the kind of failure. Only a refused key
 * can end the trying, and only for a trigger that polls at a short interval ({@link SoarPoller}):
 * more tries with it can do harm (a server or a proxy in front of it may lock the caller out).
 * Everything else is tried again for ever, with the node's alarm raised, so a trigger comes back
 * by itself whatever the cause was.
 */
enum Trouble {
  /** No connection, or no whole answer: it costs little to try, so it is tried often. */
  UNREACHABLE(Duration.ofMinutes(1)),

  /**
   * Something answered, but not with what was asked for: throttling, a 5xx, a web page, an empty
   * answer. SOAR, or what is in front of it, is busy or starting.
   */
  NOT_NOW(Duration.ofMinutes(15)),

  /** A person must change something (a missing group, a capability switched off, no rights). */
  OPERATOR(Duration.ofMinutes(5)),

  /** SOAR refused the key (401). */
  SIGN_IN(Duration.ofMinutes(1));

  /**
   * The fewest refusals after which a trigger that polls at an interval may stop trying (see
   * {@link ReleasedSpan}).
   */
  static final int REFUSALS_TO_STOP = 5;

  /** The longest wait between two tries. */
  final Duration most;

  Trouble(Duration most) {
    this.most = most;
  }

  /**
   * The wait after the {@code tries}-th failure in a row: 2, 4, 8 ... seconds, at most {@link
   * #most}. A longer Retry-After (null: none) is obeyed, up to the longest wait there is.
   */
  Duration wait(int tries, Duration retryAfter) {
    Duration w = Duration.ofSeconds(1L << Math.min(Math.max(tries, 1), 20));
    if (w.compareTo(most) > 0) {
      w = most;
    }
    if (retryAfter != null && retryAfter.compareTo(w) > 0) {
      w = retryAfter.compareTo(NOT_NOW.most) > 0 ? NOT_NOW.most : retryAfter;
    }
    return w;
  }

  /** The kind of an error status. */
  static Trouble ofStatus(int status) {
    return switch (status) {
      case 401 -> SIGN_IN;
      case 408, 409, 423, 425, 429 -> NOT_NOW;
      default -> status >= 400 && status < 500 ? OPERATOR : NOT_NOW;
    };
  }

  /** The kind of a failed call, never read from its words. */
  static Trouble of(Exception e) {
    if (e instanceof OddAnswer) {
      return NOT_NOW;
    }
    if (e instanceof SoarException s) {
      return ofStatus(s.status());
    }
    if (e instanceof CallFailed f) {
      return switch (f.kind()) {
        case UNREACHABLE, NO_ANSWER, CERTIFICATE -> UNREACHABLE;
        case NOT_JSON, THROTTLED, UNAVAILABLE -> NOT_NOW;
        case NOT_ON_SERVICE, TOO_LARGE, STOPPED -> OPERATOR;
        case SIGN_IN_REFUSED, REFUSED -> ofStatus(f.status());
      };
    }
    // SoarClient keeps a call that was not made, or lost its answer, as the cause.
    for (Throwable t = e; t != null && t.getCause() != t; t = t.getCause()) {
      if (t instanceof tools.jackson.core.JacksonException) {
        return NOT_NOW; // an answer that is no JSON: not SOAR's
      }
      if (t instanceof SoarClient.Unsent || t instanceof SoarClient.Lost) {
        return UNREACHABLE;
      }
    }
    return OPERATOR;
  }

  /** The Retry-After of a failed call, or null. */
  static Duration retryAfter(NodeError e) {
    return e instanceof CallFailed f ? f.retryAfter() : e instanceof OddAnswer o ? o.retryAfter() : null;
  }
}
