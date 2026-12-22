# Recorded answers: SOAR's event stream (group messages)

Real answers of a SOAR test server built with the event stream (it gives its version as `1.4.12-SNAPSHOT`: a build before 1.4.13 that already has the events capability). All names are made up: humans `anna` and `ben`, bot `helper-bot`, outside senders `carla` and `deploy-job`, groups `client-x` (`g-1`), `log-ops` (a log group, `g-2`) and `support-desk`, renamed `help-desk` (`g-3`). The server's public address was `https://soar.example`. To show a 409 for a place that is too old, the server kept events for **90 s** (SOAR's default is 7 days). Before the recordings, three direct messages went to `helper-bot`, so a message's `seq` and its event `id` differ, as they do on a real server.

Each file is `{request: {method, path, headers}, response: {status, headers, body}}`. The key is masked as `mck_…`.

| File | What |
|---|---|
| `capabilities.json` | every capability on, `events.group-messages` among them |
| `capabilities-group-messages-off.json` | the same with `events.group-messages` off (not in the list) |
| `events-403-capability-off.json` | `/events` while it is off |
| `events-after-omitted.json` | no `after`: answers at once with the current cursor |
| `events-empty-after-wait.json` | nothing new: empty after `wait=2`, the same cursor |
| `events-one-group-message.json` | a long-poll ended by one message from a human |
| `events-several.json` | three messages: a human's, a bot's and an outside sender's (the last two posted through the integration) |
| `events-several-limit-2.json`, `…-next-page.json` | the same with `limit=2`: the cursor points after the last one returned |
| `events-attachment.json` | an attachment (absolute `url`) |
| `events-log-group.json` | a log group, with `groups=log-ops` |
| `events-renamed-group.json` | `groups=support-desk` (the former name) after the rename: SOAR's note about it and a message, with the new name and the same `groupId` |
| `groups-after-rename.json` | `/groups` with `id` and `formerNames` |
| `events-404-unknown-group.json`, `events-404-unknown-groups.json` | `groups=` with one or two unknown names |
| `events-409-cursor-above-current.json` | a cursor above the server's current one |
| `events-409-cursor-too-old.json` | a cursor whose next events are past the time the server keeps them |
| `events-429-17th-poll.json` | the 17th open poll (16 were waiting) |
| `events-429-no-retry-after.json` | made up from the one above: the same answer without the `Retry-After` header |
| `events-429-retry-after-3.json` | made up from the one above: the same answer with `Retry-After: 3` |
| `events-shutdown.json` | an open poll when the server stops: empty, the same cursor, at once |
| `capabilities-with-disabled.json` | from a later build (`1.4.13-SNAPSHOT`): the capabilities with the top-level `disabled` list (here `datatable.delete`, `bot.reset` and `instance.pause-all` switched off); the other `capabilities*.json` files are from before that list existed |
| `events-mixed-messages-and-records.json` | from that later build: a group message, a datatable record and a group message, in one order with one cursor |
