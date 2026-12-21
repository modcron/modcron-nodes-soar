package com.modcron.nodes.soar;

import com.modcron.node.NodeHost;
import java.lang.reflect.Method;

/**
 * A node's status line ({@code NodeHost.statusText}, Node API 0.10): a short text shown beside
 * the node in Operate and Monitor, not an alarm. This plugin needs Node API 0.7, which has none,
 * so the method is looked up once on the running engine's host and called where it exists; an
 * engine without it shows nothing, and the node's log has the same words.
 */
final class StatusLine {
  private StatusLine() {}

  /** Looked up once: the host's statusText(String), or null when the engine has none. */
  private static volatile Method method;

  private static volatile boolean looked;

  /** Shows the words as the node's status line (null clears it), where the engine has one. */
  static void show(NodeHost<?> host, String words) {
    Method m = lookup(host);
    if (m == null) {
      return;
    }
    try {
      m.invoke(host, words);
    } catch (ReflectiveOperationException | RuntimeException e) {
      // the log has the words
    }
  }

  private static Method lookup(NodeHost<?> host) {
    if (!looked) {
      Method m = null;
      try {
        m = NodeHost.class.getMethod("statusText", String.class);
      } catch (NoSuchMethodException older) {
        // Node API before 0.10: the log only
      }
      method = m;
      looked = true;
    }
    return method;
  }

  /** Tests only: looks the method up again. */
  static void forget() {
    looked = false;
    method = null;
  }
}
