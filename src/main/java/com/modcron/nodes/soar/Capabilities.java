package com.modcron.nodes.soar;

import java.util.List;

/**
 * The capabilities SOAR 1.1.0 offers an integration, as its {@code GET /capabilities} lists them:
 * for the suggestions and help texts shown when SOAR cannot be asked, and for the title a 403
 * names. Never used to call SOAR: a node calls a capability only with the method and path SOAR's
 * own {@code /capabilities} gives for it. A capability not listed here is named by its id. A test
 * checks this list against SOAR's recorded answer.
 */
final class Capabilities {
  private Capabilities() {}

  /** One capability: its id, target (instance, bot or group), title, method and path. */
  record Capability(
      String id, String target, String title, String description, String method, String path) {}

  static final List<Capability> KNOWN =
      List.of(
          new Capability(
              "instance.list-bots",
              "instance",
              "List bots",
              "All bots (not terminated) with team, host, state and whether they are busy; for"
                  + " dropdowns.",
              "GET",
              "/bots"),
          new Capability(
              "instance.list-groups",
              "instance",
              "List groups",
              "All groups (chat, announce and log) with their mode and members; for dropdowns.",
              "GET",
              "/groups"),
          new Capability(
              "instance.file",
              "instance",
              "Download a file",
              "A file attached to a message (the attachment urls in message answers point here).",
              "GET",
              "/files/{fileId}"),
          new Capability(
              "bot.message",
              "bot",
              "Send a message to a bot",
              "Posts a message to a bot as the given sender and, with ?wait=N, returns the bot's"
                  + " reply (until its turn has ended, or until=first). Body {text, sender,"
                  + " attachments?}: a human or bot name sends as that principal in its"
                  + " conversation with the bot; any other name is an external sender.",
              "POST",
              "/bots/{bot}/messages"),
          new Capability(
              "bot.messages",
              "bot",
              "Read a bot conversation",
              "The messages of a sender's conversation with a bot after ?after=<seq>&sender=<name>;"
                  + " with ?wait=N it holds until the bot answers and its turn has ended (the"
                  + " turn-end signal is turnEnded / botBusy).",
              "GET",
              "/bots/{bot}/messages"),
          new Capability(
              "group.message",
              "group",
              "Send a message to a group",
              "Posts a message to a group (log groups too) as the given sender. Body {text, sender,"
                  + " attachments?}: a human or bot name sends as that principal (a bot must be"
                  + " allowed to post there), any other name is an external sender.",
              "POST",
              "/groups/{group}/messages"),
          action(
              "bot.start",
              "/bots/{bot}/actions/start",
              "Start a bot",
              "Starts the bot's process on its host."),
          action(
              "bot.stop",
              "/bots/{bot}/actions/stop",
              "Stop a bot",
              "Stops the bot's process; it stays stopped until started."),
          action(
              "bot.restart",
              "/bots/{bot}/actions/restart",
              "Restart a bot",
              "Stops and starts the bot's process."),
          action(
              "bot.abort",
              "/bots/{bot}/actions/abort",
              "Abort the current turn",
              "Interrupts the turn the bot is working on; the work of that turn is lost."),
          action(
              "bot.compact",
              "/bots/{bot}/actions/compact",
              "Compact the context",
              "Summarises the bot's conversation to free context; the detail is lost."),
          action(
              "bot.reset",
              "/bots/{bot}/actions/reset",
              "Reset the context",
              "Starts a new session: the bot forgets the conversation (its memories and files"
                  + " stay)."),
          action(
              "bot.clear-queue",
              "/bots/{bot}/actions/clear-queue",
              "Clear the Pi queue",
              "Drops the steering and follow-up messages queued inside the bot's Pi."),
          action(
              "instance.pause-all",
              "/instance/actions/pause-all",
              "Pause all",
              "Stops all deliveries to bots (messages are still accepted and queued): the big"
                  + " Pause button."),
          action(
              "instance.resume-all",
              "/instance/actions/resume-all",
              "Resume all",
              "Resumes deliveries to bots after Pause all."));

  /** An action as SOAR lists it: a POST to the path SOAR gives. */
  private static Capability action(String id, String path, String title, String description) {
    return new Capability(id, id.substring(0, id.indexOf('.')), title, description, "POST", path);
  }

  /** The capability with this id, or null. */
  static Capability of(String id) {
    for (Capability c : KNOWN) {
      if (c.id().equals(id)) {
        return c;
      }
    }
    return null;
  }

  /**
   * Titles of capabilities a later SOAR adds, as SOAR shows them in Settings → Modcron; not in
   * {@link #KNOWN}, which is SOAR 1.1.0's list.
   */
  static final java.util.Map<String, String> LATER_TITLES =
      java.util.Map.of(
          "events.group-messages", "Group messages (events)",
          "events.datatables", "Datatable changes (events)",
          "datatable.read", "Read datatables",
          "datatable.write", "Write datatable records",
          "datatable.delete", "Delete datatable records",
          "events.bot-outbound", "Messages to its addresses (events)",
          "addresses.manage", "Manage its addresses");

  /** The title of a capability, or its id when it is not one known here. */
  static String title(String id) {
    Capability c = of(id);
    return c != null ? c.title() : LATER_TITLES.getOrDefault(id, id);
  }
}
