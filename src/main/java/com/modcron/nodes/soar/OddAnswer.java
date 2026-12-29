package com.modcron.nodes.soar;

import com.modcron.kit.CallFailed;
import com.modcron.kit.KitAnswer;
import com.modcron.node.NodeError;
import java.time.Duration;
import tools.jackson.databind.JsonNode;

/**
 * An answer that is no error by its status but is not what SOAR answers: empty, a redirect, a web
 * page, or JSON without the fields SOAR always sends. A proxy in front of SOAR can send these while
 * SOAR is away. Taken for SOAR's word, an empty answer would read as "nothing there".
 */
final class OddAnswer extends NodeError {
  private static final long serialVersionUID = 1L;

  private final Duration retryAfter;

  /**
   * @param without what SOAR's answer always has, such as "its events"
   * @param shape what came instead
   */
  OddAnswer(String without, String shape, Duration retryAfter) {
    super("SOAR, or something in front of it, answered without " + without + " (" + shape + ")");
    this.retryAfter = retryAfter;
  }

  Duration retryAfter() {
    return retryAfter;
  }

  /**
   * SOAR's JSON object from an answer, which must have the array {@code list} (and {@code cursor}
   * when asked for, as a page of events has).
   */
  static JsonNode object(KitAnswer a, String without, String list, boolean cursor)
      throws OddAnswer, CallFailed {
    Duration after = seconds(a.header("Retry-After"));
    if (a.status() < 200 || a.status() >= 300 || a.size() == 0) {
      throw new OddAnswer(without, "HTTP " + a.status() + (a.size() == 0 ? ", empty" : ""), after);
    }
    if (Integration.isPage(a)) {
      throw new OddAnswer(without, "a web page, HTTP " + a.status(), after);
    }
    JsonNode j;
    try {
      j = a.json();
    } catch (CallFailed f) {
      if (f.kind() != CallFailed.Kind.NOT_JSON) {
        throw f;
      }
      throw new OddAnswer(without, "not JSON, HTTP " + a.status(), after);
    }
    String missing = missing(j, list, cursor);
    if (missing != null) {
      throw new OddAnswer(without, missing + ", HTTP " + a.status(), after);
    }
    return j;
  }

  /** What an answer lacks to be SOAR's, in words, or null when it has it all. */
  static String missing(JsonNode j, String list, boolean cursor) {
    if (j == null || !j.isObject()) {
      return "JSON that is not an object";
    }
    if (cursor && !j.path("ok").asBoolean(false)) {
      return "JSON without ok";
    }
    if (cursor && !isCursor(j.path("cursor"))) {
      return "JSON without a cursor";
    }
    return j.path(list).isArray() ? null : "JSON without " + list;
  }

  /** Whether this can be SOAR's cursor, which the plugin passes back as it came. */
  static boolean isCursor(JsonNode c) {
    return c.isNumber() || (c.isString() && !c.asString().isBlank());
  }

  private static Duration seconds(String header) {
    return header != null && header.strip().matches("\\d{1,6}")
        ? Duration.ofSeconds(Long.parseLong(header.strip()))
        : null;
  }
}
