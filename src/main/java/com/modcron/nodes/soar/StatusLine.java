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

  /** What a node says about itself and, apart from it, what a note says: the note shows first. */
  private static final java.util.Map<NodeHost<?>, String[]> WORDS =
      java.util.Collections.synchronizedMap(new java.util.WeakHashMap<>());

  /** The event node's own state ("Starting…", "Listening"; null: none): shown unless a note is. */
  static void state(NodeHost<?> host, String words) {
    set(host, 0, words);
  }

  /** A note that shows instead of the state while there is one (null: the state shows again). */
  static void note(NodeHost<?> host, String words) {
    set(host, 1, words);
  }

  /** The node stopped: neither its state nor a note stays. */
  static void clear(NodeHost<?> host) {
    WORDS.remove(host);
    show(host, null);
  }

  private static void set(NodeHost<?> host, int which, String words) {
    String shown;
    synchronized (WORDS) {
      String[] w = WORDS.computeIfAbsent(host, h -> new String[2]);
      w[which] = words;
      shown = w[1] != null ? w[1] : w[0];
    }
    show(host, shown);
  }

  /** Tests only: looks the method up again. */
  static void forget() {
    looked = false;
    method = null;
  }
}
