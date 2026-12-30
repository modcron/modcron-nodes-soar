// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.soar;

import com.modcron.kit.Why;
import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import java.time.Duration;
import java.time.Instant;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * A message sent to a bot whose reply a node waits for, kept in node context while it waits. A stop, a
 * deploy or a plugin update that falls in a pause of that wait puts the Modcron message back into the
 * inbox, and the node handles it again from the start: it then finds this and goes on waiting for the
 * reply, instead of sending the bot the same message a second time.
 *
 * <p>Kept by message id. A message has a new id each time it is delivered to a node, so what is found
 * here always belongs to the same delivery: a message sent again on purpose finds nothing.
 *
 * @param conversation where it was sent: the names of the service and, where there is one, the key
 * @param seq its number in the conversation; 0 while SOAR's answer is lost and it is not known whether
 *     SOAR stored it
 * @param before the last seq of the conversation before it was sent
 * @param answer what SOAR answered, without the replies: those are read again
 * @param at when the wait began, by the engine's clock
 */
record SentMessage(String conversation, long seq, long before, ObjectNode answer, Instant at) {

  /** The node context key, before the message id. */
  static final String KEY = "sent:";

  /** How long it is kept for a message that did not come back (a reset, a hard shutdown). */
  static final Duration KEPT = Duration.ofDays(7);

  /** What was sent for this message before its node was stopped; null if nothing was. */
  static SentMessage of(NodeHost<?> host, Message in) {
    JsonNode kept = host.context(Context.Level.NODE).get(KEY + in.id());
    if (kept == null || !(kept.path("answer") instanceof ObjectNode answer)) {
      return null;
    }
    return new SentMessage(
        kept.path("conversation").asString(""),
        kept.path("seq").asLong(),
        kept.path("before").asLong(),
        answer,
        Instant.ofEpochMilli(kept.path("at").asLong()));
  }

  /** Whether SOAR is known to have the message. */
  boolean stored() {
    return seq > 0;
  }

  /**
   * Keeps it. A full context does not fail the message, as it has been sent: the node waits all the
   * same, and only a stop during this wait would send it again.
   */
  SentMessage keep(NodeHost<?> host, Message in) {
    if (host.simulating()) {
      return this;
    }
    Context node = host.context(Context.Level.NODE);
    forgetOld(host, node);
    ObjectNode kept = Support.F.objectNode();
    // a number: a later value must not be larger than the first, or a full context could refuse it
    kept.put("at", at.toEpochMilli());
    kept.put("conversation", conversation);
    kept.put("seq", seq);
    kept.put("before", before);
    ObjectNode rest = answer.deepCopy();
    rest.remove("replies");
    kept.set("answer", rest);
    try {
      node.set(KEY + in.id(), kept);
    } catch (ContextFull e) {
      host.log()
          .warn(
              "Context is full: that the message was sent"
                  + (stored() ? " (seq " + seq + ")" : "")
                  + " could not be remembered. If this node is stopped or changed while it waits for"
                  + " the reply, the message is sent to the bot again. Free room in the context or"
                  + " raise modcron.context.memory. "
                  + e.getMessage());
    }
    return this;
  }

  static void forget(NodeHost<?> host, Message in) {
    host.context(Context.Level.NODE).delete(KEY + in.id());
  }

  /** Refuses to go on where the node now names another conversation: its replies are not there. */
  void stillIn(String now) throws NodeError {
    if (!conversation.equals(now)) {
      throw new NodeError(
          (stored()
                  ? "The message was sent to the bot (seq " + seq + ")"
                  : "The message may have been sent to the bot")
              + " before this node was stopped, and the node has another service or key now: the reply"
              + " was not waited for, and the message was not sent again");
    }
  }

  /** The error of a wait that failed, which says that the message is with the bot. */
  NodeError waitingFailed(String bot, Throwable e) {
    String why = Why.of(e);
    return !stored() || why.contains("(seq " + seq + ")")
        ? new NodeError(why, e)
        : new NodeError(
            "The message was sent to "
                + bot
                + " (seq "
                + seq
                + "), but waiting for its reply failed: "
                + why,
            e);
  }

  /**
   * Lets go of what belongs to messages that did not come back. Not as the node starts: after a long
   * stop a message that still waits in the inbox would lose it just before it is handled again.
   */
  private static void forgetOld(NodeHost<?> host, Context node) {
    long before = host.now().minus(KEPT).toEpochMilli();
    for (String k : node.keys()) {
      if (k.startsWith(KEY)) {
        JsonNode kept = node.get(k);
        if (kept != null && kept.path("at").asLong(0) < before) {
          node.delete(k);
        }
      }
    }
  }
}
