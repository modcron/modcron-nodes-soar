# modcron-nodes-soar

Modcron plugin: nodes for SOAR, over SOAR's HTTP APIs. SOAR is a platform by Luumo where AI bots work together with people. It is a separate product and is not included with Modcron; this plugin is only useful if you run SOAR 1.1.0 or later (the integration nodes need it; the older nodes below talk to older, documented SOAR interfaces).

**Status: beta.** The integration nodes were tested against recorded answers of a real SOAR 1.1.0 test server; the older nodes only against a stand-in of SOAR (see "Not verified against a live SOAR"). The JDK HTTP client and Jackson only, no SDK. The jar holds this plugin's classes and the Modcron plugin kit (`modcron-plugin-kit`, the house rules for HTTP calls), shaded in under `com.modcron.nodes.soar.kit`; the Node API and Jackson come from the server.

Package `com.modcron.nodes.soar`, artifact `com.modcron:modcron-nodes-soar`, plugin id `modcron-nodes-soar`.

## The integration nodes (SOAR 1.1.0 and later)

SOAR 1.1.0 has an **integration API** (`/api/integrations/v1`): an admin connects Modcron in *SOAR → Settings → Modcron* and gets an **integration key** (`mck_…`, shown once). The integration is fully trusted: it sees every bot and group and may send as any name, but only uses the **capabilities** the admin left switched on. New flows should use these nodes; the older ones below stay for the flows that use them.

| Node type | Id | What it does |
|---|---|---|
| SOAR Bot (integration) | `soar-integration-bot` | sends a message to a bot as the sender you name, and can wait for the reply (up to 600 s) |
| SOAR Group | `soar-integration-group` | posts a message to a group (log groups too) as the sender you name |
| SOAR Action | `soar-integration-action` | runs one of SOAR's actions on a bot or the whole SOAR, such as `bot.restart` or `instance.pause-all` |

**The service** `soar-integration` holds the *SOAR address* (without a path; the nodes add `/api/integrations/v1`) and the *Integration key* (a secret field). The key goes only to that address, as `Authorization: Bearer`, through the plugin kit's client (`host.httpClient(TlsTrust.VERIFIED)`: the server's proxy and trusted authorities), and is blanked in every error, log line and alarm.

**At start** (a deploy, and a preview too, since it changes nothing) each node checks `GET /capabilities`. The nodes using one service (the same address and key) share one answer: when a deploy starts many of them at once one asks and the others wait for it, and the answer is kept for 60 s (a failure for 5 s, so a key fixed in SOAR counts at the next deploy); they are keyed by the address and an HMAC of the key under a random secret of the process, never the key or a plain hash of it. Then the node log names SOAR's version and the count of enabled capabilities (`SOAR 1.1.0: 15 capabilities enabled for this integration`); a capability the node needs that is switched off, a refused key or SOAR out of reach raises the node's alarm in words. The node still starts; each message then says what went wrong.

**Errors, in words**, to the error output:
- **401:** "SOAR refused the integration key (wrong, revoked or expired): make a new key in SOAR → Settings → Modcron";
- **403** naming a capability: "SOAR has switched off '<title>' for this integration: turn it on in SOAR → Settings → Modcron" (the title from SOAR's list of capabilities; one this plugin does not know is named by its id);
- **403 without** a capability: SOAR won't let the sender do it (not a member of the group, a bot in an announce group, the bot's inbound list): "SOAR won't let '<sender>' post in '<group>': <SOAR's words>" (for a bot, "… send to '<bot>' …"); no alarm, as it is about that message;
- **a web page** in place of SOAR's JSON (a proxy's error page, a wrong address; `Content-Type` HTML or XHTML, or, with no type saying JSON or XML, a body starting with a tag other than `<?xml`, as the plugin kit tells them): "SOAR's address answered with a web page, not SOAR (HTTP 502, about 3,412 bytes): check the address". The page itself never appears in an error, an alarm or the log (its size is about, or "more than 2,000 bytes", for an error status, where only the start of the page is read);
- anything else with SOAR's own words, `SOAR answered <status>: <error>`; SOAR out of reach as the kit says it ("Could not reach SOAR: … (nothing was sent)"). A refused key, a switched-off capability and SOAR out of reach also raise the node's alarm; the next call that works ends it.

**No resend once sent.** A POST (a message, an action) is never sent again once it may have reached SOAR: after a lost connection, a timeout or a 5xx its error says it "may or may not have been carried out (not repeated, as it is not safe to repeat)". It is sent again only after a 429 (SOAR did nothing) or a connection that was never made. **Nothing is refused after sending:** the working memory for SOAR's answer is reserved before the POST goes out (a server short of it refuses in words, and nothing is sent), and the answer is read within it, up to 64 KiB (2 MiB for a send that waits for the bot's replies). An answer over that, or one that cannot be read, says the same; and when SOAR Bot (integration)'s wait after a sent message fails, its error says the message was sent, with its seq. The reads after it (`GET`) are tried again after an outage.

**Simulated** (the preview), nothing is sent: the result shows the request the node would make (`{simulated: true, request: {method, path, body}}`, attachments by name, type and size), never the key.

### SOAR Bot (integration)

- *Bot* (type the bot's name as SOAR shows it; a later version lists your server's bots), *Sender*, *Text* (default `{{payload}}`) and *Attachments* (names of the Modcron message's attachments, `*` for all; sent as `{name, mimeType, data}` in Base64, streamed: each file is read from its attachment and encoded a few kilobytes at a time as the body is sent, with its length known beforehand, so nothing the size of a file is built; a file over SOAR's 20 MB is refused in words before anything is sent). A human or bot name as *Sender* sends as them, in their own conversation with the bot; any other name is an outside sender the bot can reply to.
- **The files sent leave the Modcron message** by default: the result lists them in `sentAttachments: [{name, size}]`, and the message that leaves the node no longer carries them, so a large file never makes a small server refuse the result onward after SOAR has the message (which would invite a second post). *Keep sent files on the result* (off by default) keeps them for a node further on; a small server may then refuse to pass the result on. The same holds for SOAR Group.
- *Wait for the reply*: 0 (the default) sends without waiting; up to 600 s. *Until*: the end of its turn (the default) or its first reply.
  - **Up to 120 s:** one `POST /bots/{bot}/messages?wait=N[&until=first]`; SOAR holds it.
  - **Beyond 120 s:** the POST holds 120 s; then `GET /bots/{bot}/messages?sender=<sender>&after=<seq of the message>&limit=50&wait=<up to 120>` until the turn has ended (or the first reply came), the bot is stopped, crashed or its host offline, or the time is up. `after` stays on the message sent, as SOAR's turn rule is relative to it; a full page is read on without waiting.
- **Result** at the result path (the payload by default): `{messageId, seq, botState, botBusy, turnEnded, timedOut, replies: [{seq, from, text, sentAt, attachments}]}` (and `note` for a bot SOAR does not wait for, stopped, crashed or on an offline host: SOAR's words that the message is queued and not waited for, or the node's own if SOAR gave none; `timedOut` is false and no follow-up read is made). Without a wait `turnEnded` is null. *Reply text at* (optional) also writes the replies' text joined by blank lines.
- **When the wait runs out** the result has `timedOut: true` and what the bot said so far, and goes to `out`; with *Timeout is an error* it goes to the error output, with the result.

### SOAR Group

*Group* (type the group's name as SOAR shows it; log groups too, a leading `#` is allowed), *Sender*, *Text* and *Attachments* as for SOAR Bot (integration): one `POST /groups/{group}/messages`. The result is `{messageId, seq}`; when SOAR holds a bot's post back for the group's rate limit, `{messageId: null, seq: null, queued: true, delaySeconds, note}`, the note saying it goes out in about that many seconds.

### SOAR Action

("Pi", in the titles SOAR gives its actions such as "Clear the Pi queue", is SOAR's name for the program that runs a bot.)

*Action* (text with suggestions): the id of an action SOAR offers, suggested from SOAR 1.1.0's capabilities: `bot.start`, `bot.stop`, `bot.restart`, `bot.abort`, `bot.compact`, `bot.reset`, `bot.clear-queue`, `instance.pause-all`, `instance.resume-all` (the node's help gives each one's title and description). One a later SOAR adds can be typed in by its id (`bot.<name>` is `POST /bots/{bot}/actions/<name>`, `instance.<name>` is `POST /instance/actions/<name>`); if SOAR does not list it, the node's alarm says so at start. *Bot* (for a bot action), *Parameters* (a JSON object, sent as the body; SOAR's actions take none today, and a later version turns it into a form). **Actions act on SOAR immediately** and are never sent twice. The result is SOAR's answer, such as `{ok, action, bot, state}`. Simulated, it does nothing and shows what it would call.

### Tests

Against a stand-in SOAR that answers with SOAR's recorded answers (copied from a real SOAR 1.1.0 test server, with the names of bots, people and groups changed to made-up ones), kept in `src/test/resources/soar-integrations/`: `capabilities.json`, `wait-answer.json` and `timeout-answer.json`, and `fixtures/` (real answers of a SOAR 1.1.0 test server, with made-up names, each `{request, response}`, see its README: 401, 403, the capabilities with one switched off, the bot and group lists, sends with and without a wait, a follow-up read that timed out and one with the bot's reply and the end of its turn, an outside sender, a stopped and an unknown bot, chat and log group sends, a queued group send, two group 403s without a capability, actions including pause-all and resume-all, and a 409). Where a fixture has its request, the test checks the node made that request. Tests match SOAR's answers by status, never by SOAR's error text. Only what SOAR cannot answer is made up: a dropped connection, a gateway's 5xx, and one send answer without `timedOut` (a missing `timedOut` counts as false). The two recorded runs have different ids, and no test mixes them. Covered: the start's check, waiting up to 120 s and beyond it, the timeout result, a stopped bot, 401 and 403 in words, no resend of a POST after a lost connection or a 5xx, SOAR out of reach, simulate, attachments, and that the key appears nowhere; for SOAR Group and SOAR Action the sends and actions, 409, no resend, 401 and 403, simulate. `CapabilitiesTest` checks the plugin's list of capabilities, and the action suggestions against the recorded ones; Bot and Group have no suggestions until the live lists. The **limit test** (`LimitTest`, `TwoBotsAtTheLimit`, `AttachmentsAtTheLimit`) runs in a JVM with a 128 MB heap (the kit's `SmallHeap` and `SmallServer`): two SOAR Bot (integration) nodes waiting at once for 1 MiB of replies each; one sending a 19 MiB attachment (just under SOAR's 20 MB); two sending 19 MiB at once; one sending 8 MiB, which must be delivered as a result; two sending 8 MiB at once. Each must end in a result or a refusal in words, never an exit, and an error of the node's after SOAR got the message must say it may or may not have been carried out. The 19 MiB send must be delivered as a result (the file sent leaves the result); with *Keep sent files on the result* on, the engine may refuse to pass the result on, in its own words with the message's size, never an exit.

## What SOAR offers an outside caller (and so what these nodes do)

SOAR has no general client API: no OAuth, no scoped tokens, no OpenAPI. The bot API (`/api/bot/**`) is for SOAR's own bots and the human API is a login session, so neither is used here (nodes for SOAR's bot API were built and then dropped in favour of remote callers, below). An outside caller gets four surfaces, each protected by its own secret (see SOAR's own documentation: webhooks, bot webhooks, datatables, and remote callers since SOAR v0.10.0):

| SOAR surface | Secret | Used by |
|---|---|---|
| **Group webhook**: post into a group, download its files, and an outbound URL that receives every message of the group | in the URL (`/api/hooks/{group}/{secret}`) | SOAR Messages (send-to-group, download-file), SOAR Message In |
| **Bot webhook**: send an event to one bot, one-way | `Authorization: Bearer bhk_...` | SOAR Messages (send-to-bot) |
| **Datatable REST key**: one view of a table, records read and written | `Authorization: Bearer <key>` | SOAR Datatable, SOAR Datatable In |
| **Remote caller**: a two-way conversation with one bot (send, wait for its answer, poll, download its files), and an optional signed reply URL | `Authorization: Bearer rck_...`; replies signed with the caller's signing secret | SOAR Bot, SOAR Bot In |

Apart from a remote caller's own conversation with its one bot, bots, humans, routines, reminders and conversations are not reachable from outside; asking for them is a feature request for SOAR.

## Node types

| Node type | Id | Kind | What it does |
|---|---|---|---|
| SOAR Messages | `soar-messages` | processing node | send-to-group (Markdown text and attachments), send-to-bot (an event to a bot webhook), download-file (a file posted in a group, added to the message as an attachment) |
| SOAR Message In | `soar-message-in` | trigger | one message into the flow for each message posted in a group (the group's outbound webhook) |
| SOAR Datatable | `soar-datatable` | processing node | schema, query (filter, sort, fields, search, paging), get, insert, update (merge patch, expected version), delete, through a table's REST key |
| SOAR Datatable In | `soar-datatable-in` | trigger | one message for each record that enters, leaves or changes in the key's view (polling and comparing) |
| SOAR Bot | `soar-bot` | processing node | ask (send and wait for the bot's answer), send, poll, whoami, as a SOAR remote caller |
| SOAR Bot In | `soar-bot-in` | trigger | one message for each message the bot sends to the caller (the caller's signed reply URL) |
| SOAR Request | `soar-request` | processing node | any method and path on the SOAR server, optional bearer secret: the escape hatch |

These node types use SOAR's older remote API and stay for the flows that use them; their help says so: for new flows use the integration nodes (above). Each resource is one node type with an operation select. The description and the help of every field are in the node type itself (the UI's Form and Help tabs show them), and the description says what goes to the error output.

### How the nodes behave

- **Chaining.** Text fields may use `{{path}}`. The record number defaults to `{{payload["#"]}}` and the file id and name to the first attachment of the payload, so a SOAR Datatable node can follow SOAR Datatable In, and a download can follow SOAR Message In.
- **Values in addresses are encoded.** Table names, groups, bots, hooks, file ids and webhook secrets go into an address as one encoded piece. SOAR Request's *Path* is rendered with `Path.renderUrlPath` (Modcron's path rules): `{{payload.x}}` is encoded too (so a value with `/` or `+` stays one piece), a path taken from the message needs `{{{payload.path}}}` (inserted as it is), and the result must start with a single `/`. A field that is only a placeholder is inserted as it is and must still give `/…`.
- **Calls only go to the SOAR server.** Every call is checked first (`SoarClient.checkAddress`), as it may carry a bearer secret or a webhook secret in its path: scheme, host and port must be exactly the service's SOAR address, the path must stay under that address's own path, there is no user info, no `.` or `..` segment (also as `%2e`), and no encoded slash or backslash (`%2f`, `%5c`, any case) or `\` in the path, because a proxy in front of SOAR may decode them (`%2e%2e%2f` would become `../`). So a value holding `/` cannot go into one path segment: it becomes `%2F` and is refused. The error names only the scheme, host and port, never the path, which may hold a secret. No node takes a whole address from a message or an answer.
- **Results.** Written to the result path (the payload by default): SOAR's own answer, such as `{ok, messageId, seq}` for a send or `{table, view, total, offset, limit, rows}` for a query.
- **Errors.** SOAR answers errors as `{"error": "message"}` with a 4xx or 5xx status, and has no error codes, so the error record reads `SOAR answered <status>: <message>`. A throttled call (`429`) is repeated after the `Retry-After` time or after 1, 2, 4 ... seconds (at most 60 s per wait, five tries), then reported. A call that is safe to repeat (GET, HEAD, PUT, DELETE) is also repeated after a `502`, `503` or `504` or a lost answer; a POST or PATCH never is, because SOAR may have done the work and has no idempotency key: its error (a 5xx, a timeout, a dropped connection) says "the request may or may not have been carried out (not repeated, as it is not safe to repeat)". A secret never appears in an error record, the log or a message's payload (the attachment addresses SOAR sends, which hold the group's secret, are dropped). SOAR answers a wrong secret, an unknown group or bot, and a disabled webhook all with the same `404`, so the message does not say which.
- **SOAR Message In** has no polling: SOAR POSTs each group message to a path of the Modcron server and the node answers `200` at once, so SOAR does not try again. Messages from the names in *Ignore senders* are answered but dropped: put the sender name your SOAR Messages nodes use there, or a flow that replies would answer itself.
- **SOAR Datatable In** reads the key's view page by page on an interval (default 60 s, at least 5) and compares it with what it saw last time; what it saw is kept in the node context, so a restart neither misses nor repeats. Enabling a poller polls at once and catches up from where it stopped (a disabled trigger is stopped and does not call SOAR; a poll under way is ended by the stop). The first run sends the existing records (as `entered`) or starts from now. A change counts only if a column of the view changed. A view of more than 500 records is read in pages sorted by `#`, and read again from the start if its total moved between two pages; a record missing from such a view counts as `left` only when the next poll agrees (a delete during a poll must not look like a departure), so a `left` there comes one interval late. The saved place is written only when it changed. At most 10,000 records are followed (the lowest numbers): over that, the node's alarm says so on every poll, and records past the limit are not sent as `entered`, `changed` or `left` (one pushed past the limit does not "leave"). Each event is saved as sent (the poll's events are written once, then a count after each), so a poll cut short, by a disable or a stop, sends nothing twice. **A full context** (the share set by `modcron.context.memory`) is handled like storage that cannot be reached: if the events or the place cannot be written, the node's alarm says "Context is full: the trigger's place could not be saved", the poll ends with the place where it was (nothing was sent, so nothing is lost; the next poll finds the same records), it does not count towards the five, and the next poll tries again; the first poll that works moves the place and clears the alarm. If only the count of events sent is refused, the rest are still sent (the count is kept in memory) and the alarm says so for that poll. If the view keeps changing across three reads in a row, an `entered` or `changed` can come one poll late. A poll costs one request per 500 records; at the shortest interval (5 s) a small view uses about 12 of the key's 600 requests a minute, and a `429` is waited out with `Retry-After` or back-off. A failed poll is one of three kinds. **SOAR cannot be reached** (no connection, a timeout, `429` after the client's tries, **any 5xx**): the trigger never stops; it tries again after 2, 4, 8 ... seconds, at most 15 minutes, skipping the scheduled polls in between, with a warn line per try; the node's alarm is raised at every failed try (shown under alarms, with an event at its start and end), with one error line when the outage begins ("Datatable In has not reached SOAR since 01:02 UTC (...); still retrying") and one info line when it ends ("... reached SOAR again after 42 minutes"). **The key or access is refused** (`401`, `403`): the alarm is raised at once ("The service 'x' may need signing in again (SOAR refused the key): ..."; a `403` says the key may be wrong or has no rights to the table) and polling goes on at the normal interval; after five in a row the trigger is reported as failed. **Anything else** (`404` no such table or REST not enabled, an answer that cannot be read): tried again at the next poll, until the same error (the same status, not the whole text) has come five polls in a row (the saved place has not moved): then the trigger reports itself failed, naming the error, and stops. A poll that succeeds, or a different error, starts the count again (it is kept in memory), and clears the alarm. A failed trigger stops polling until a reset or deploy. Triggered by hand, a poll runs at once, also during an outage, and its caller gets the real error.

## SOAR Bot (remote callers)

A **remote caller** is SOAR's way for an outside system to chat with **one bot** over HTTP (`/api/remote/v1`, SOAR v0.10.0). To the bot, Modcron is just another named conversation partner (here `demo-support-caller`), and the bot answers it in that conversation. **SOAR Bot** sends and waits for the answer; **SOAR Bot In** receives the bot's messages pushed to a reply URL.

### Setting it up

1. In SOAR, open the bot: *Edit bot → Remote callers → Add remote caller*. Give it a name (for example `demo-support-caller`; the bot sees it as the sender) and, if you want SOAR Bot In, a **reply URL** (step 4).
2. The **caller key** (`rck_…`) is shown **once**: put it into a Modcron secret at once (for example `support-key`). Lost? *Rotate key* and store the new one. The key decides the bot and the conversation; nothing else is configured in the node.
3. In Modcron, use the `soar` service (the server address) as for the other SOAR nodes, and name the secret in SOAR Bot's *Caller key* field. *whoami* checks it: `{ok, bot, caller}`.
4. For SOAR Bot In: add the node with a path such as `/soar/support-replies` and set the caller's reply URL in SOAR to `https://<modcron-server>:<listener port>/hooks/<namespace id><path>` (as for SOAR Message In, below). Then *Copy signing secret* next to the caller in SOAR and put it into a Modcron secret named in the node's *Signing secret* field. Every post is checked against it, so unlike a group webhook the path need not be secret.

### A first flow

1. Service `soar` with your SOAR address; secret `support-key` with the caller key.
2. **Manual** → **SOAR Bot** → **Debug**: SOAR Bot with service `soar`, caller key `support-key`, operation `ask` (the default; *Text* defaults to `{{payload.text}}`).
3. Deploy and trigger Manual by hand with the payload `{"text": "What are your opening hours?"}`. The Debug node shows `{seq, messageId, botState, timedOut, replies: [{seq, from, text, sentAt, attachments}], text, lastSeq}`; `text` is the bot's replies joined by blank lines.

### How SOAR Bot behaves

- **ask** posts the text (a `{{path}}` template; with *Attachments* the named message attachments go as a multipart upload) and waits. *Wait for* `turn` (the default) waits until the bot's turn has ended, so you get its "on it…" and its answer; `first` stops at its first reply. The *Time limit* (default 120 s, at most 600) is the whole wait. Reaching it is **not** an error: the message goes to `out` with `timedOut: true` and what the bot said so far; poll from `lastSeq` later for the rest.
- **Waiting.** SOAR is asked to wait at most 50 s per request (`wait=50`, or the time limit if shorter), because proxies cut long requests. If its wait runs out, the node long-polls for the state (`GET /messages?after=<seq of its message>&limit=1&wait=50`, with `until=first` for `first`; `after` stays on its message, as SOAR's rule is relative to it) and after each such poll reads what is new from where it last read, without waiting, until SOAR says `turnEnded: true` (or, for `first`, the first reply has come), the bot is stopped, crashed or its host offline, or the time limit is reached (however early SOAR or a proxy answers each poll; a poll that comes back at once with nothing new is followed by a 2 s pause, and 30 of those in a row end the wait). This is exact on **SOAR v0.10.1 and later**, which report the turn state in polls. An older SOAR has no `turnEnded`: the node then reads every 2 s and, for `turn`, counts the turn as ended once the bot has replied and has been silent for the *Quiet time* (default 30 s; 0 = wait to the time limit), so a bot that works longer than that after "on it…" is cut short.
- **A bot that is stopped, crashed or on an offline host** is not waited for: SOAR queues the message and answers at once; the node passes on `replies: []`, `timedOut: false`, the `botState` and SOAR's `note`.
- **Download attachments** (off by default) fetches the files the bot attached to its replies into Modcron attachments (`answer.pdf`, or `answer (2).pdf` if the message already has one by that name); each reply attachment then names its Modcron attachment in `attachment`. A file's address must pass the same origin check as every call (`SoarClient.checkAddress`, through `pathOf`), as the download carries the key.
- **send** posts without waiting: `{seq, messageId}`. **poll** reads `GET /messages?after=<After seq>&limit=<Limit>` and gives SOAR's answer `{ok, bot, caller, lastSeq, messages}`; *After seq* defaults to `{{payload.lastSeq}}` (empty = from the start). **whoami** is `GET /`.
- **Errors.** 400, 401, 404 and 409 go to the error output as `SOAR answered <status>: <error>`; a 409 names the state, for example `SOAR answered 409: the bot is in direct mode (botState: direct_mode)`.
- **A message is never sent twice.** SOAR has no idempotency key; it stores a message before it starts waiting, so a 5xx or a dropped connection during the wait usually means it **was** stored (only 400, 401, 404, 409 and 429 are sure not to be). The node therefore retries only a `429` (after `Retry-After`) and a connection refused before anything was sent. After a 5xx or a lost answer it **looks before it resends**: it reads the conversation after the last seq known before sending and looks for a `to-bot` message with the same text and attachment names. Found: it is not sent again, and the node reads the replies from the conversation. Not found: it is sent again (at most five tries in all). If even that read fails, the node gives up rather than risk a second copy.
- **The last seq known before sending.** SOAR has no cheap call for a conversation's current last seq: a poll's `lastSeq` is the last message of *that page*, or `after` itself when the page is empty (SOAR's remote API), so `?after=<huge>` only echoes the number back. The node keeps the highest seq it has seen per service and caller key secret name in its **node context** and, before each send, reads on from there (`GET /messages?after=<kept>&limit=50`, page by page, so no page passes the 10 MB answer cap; a poll moves the kept seq only for a message it really read): one short, unlimited request normally (the 60 a minute limit is on `POST /messages` only), the whole conversation once on first use. The seq it then has is exact, so an earlier message with the same text is never taken for ours.
- **The key never leaves the node**: it is sent only as `Authorization: Bearer` to the service's origin, never written to a message, an error or the log (errors name neither the address nor the key; any error text that held it would have it blanked).
- **A full context.** The place read up to is only kept to shorten the next look. If the context refuses it, the message is handled all the same (it has been sent, and sending it again would be wrong), the node's alarm and a warn line say "Context is full: the place read up to in the conversation could not be saved", and the next send reads the conversation further back; a write that works ends the alarm.
- **Not safe to simulate:** the message really is sent.

### How SOAR Bot In behaves

- SOAR posts each message the bot sends to the caller to the reply URL (it is still kept for polling). The node checks `X-SOAR-Signature: sha256=<hex>`, the HMAC-SHA256 with the signing secret of `X-SOAR-Timestamp + "." + body` (the raw bytes), in constant time (`MessageDigest.isEqual`), and that the timestamp is within 300 s of the engine's clock (`host.now()`). A missing or wrong signature, or an old or future timestamp, is answered `401` and sends nothing.
- It answers `200` at once and emits the payload as received (`{event, bot, caller, seq, messageId, direction, from, text, sentAt, attachments}`) with the tag `soar-bot-reply`.
- SOAR tries again after 2 s and 8 s when it gets no `2xx`, so the node keeps the last 500 seqs in its node context and answers a repeat `200` without emitting it again.
- **A full context** (the share set by `modcron.context.memory`): if the seq cannot be remembered, the post is sent on all the same (never lost or refused for it), the node's alarm says "Replay memory not stored: context is full" (and the node log, one line per 10 s at most), and a repeat of that post is still answered `200` and dropped from memory while the node runs; only a SOAR retry after a restart, still with the context full, could be sent on twice. The alarm ends when a seq is remembered again.
- A body that is not a JSON object is `400`; a signing secret that does not exist is `503` (logged), so SOAR tries again and then posts a notice for the humans. While the flow is backed up, SOAR Bot In and SOAR Message In answer `503` with `Retry-After: 5` and `{"error":{"code":"flow-busy",…}}` (not the disabled answer: while the trigger is disabled, being reset, restarted after a crash or redeployed, or hard failed until a reset, the engine answers `503` with `Retry-After: 5`, never `404`); the node log names the node that is backed up, one line per 10 s at most. Attachment `url`s need the caller key: fetch them with SOAR Bot.

### Not verified against a live SOAR (remote callers)

Built from SOAR's documentation of remote callers; tested against `FakeRemote` only:

- The multipart upload: a `text` part with `Content-Type: text/plain; charset=UTF-8` and one `files` part per attachment, the file name raw UTF-8 in `filename="…"` (`"`, `\` and line breaks replaced). Whether SOAR's server decodes a non-ASCII text part and file name as UTF-8 was not seen.
- That the stored message's `text` and attachment `name`s come back from polling exactly as sent (the look-before-resend match compares text with surrounding white space trimmed, and the names in order).
- That a dropped connection during a long wait reaches the JDK client as an `IOException` (not a refusal), and that the JDK client does not repeat a POST by itself.
- The long poll after SOAR's wait (`GET /messages?…&wait=`, `turnEnded`) is built against SOAR's documentation of v0.10.1 and its fake here; it has not been run against a live v0.10.1.
- File downloads (`GET /files/{id}`) are asked for with `Accept: */*`; that SOAR answers the bytes with the file's `Content-Type`.
- The reply webhook's headers and body, the signature over the raw bytes, and the retries after 2 s and 8 s are as documented; no real SOAR has posted to SOAR Bot In.

## Build

Needs Java 26 or newer and Maven. **This repository cannot be built from outside yet:** it compiles against the Modcron Node API (`com.modcron:modcron-node-api`) and the plugin kit (`modcron-plugin-kit`, a public repository of its own), and its tests run on the Modcron engine and test harness. The Node API, engine and test harness are not public yet; the Node API will be published as its own public repository. Until then the jar attached to each release is the way to get the plugin.

With them installed in your local Maven repository, `mvn package` builds it.

The result is `target/modcron-nodes-soar-<version>.jar`. Copy it into the server's plugins folder, `<dataDir>/plugins`, and restart the server (plugins are loaded at start-up).

## The service and the secrets

**The service** (type `soar`) holds only the address of the SOAR server, for example `https://soar.example.com`. It holds no secret, because SOAR's secrets belong to one group, one bot webhook or one table: each node names its own, in a secret field. Create the service under Services (server or namespace) and pick it in the *Service* field of each node. `SoarClients` is the one place that reads it.

### How an operator gets the secrets

A human with access to SOAR creates them; nobody has to share a login.

1. **Group webhook** (for sending to a group, and for SOAR Message In). In SOAR, open the group and turn it into a webhook group (or `PATCH /api/groups/{id}/webhook`). Copy its URL `https://<soar>/api/hooks/<group>/<secret>`. Put the last part, `<secret>`, into a Modcron secret. For SOAR Message In also set the group's **outbound URL** to the URL of the node (below).
2. **Bot webhook.** On the bot in SOAR, create a webhook (`POST /api/bots/{bot}/hooks {name}`). The secret starts with `bhk_`; put it into a Modcron secret. The bot's inbound list must admit the hook, and it is limited to 60 events a minute.
3. **Datatable key.** In SOAR, enable REST on the table and create a key for one view (`/{table}/rest-keys`, read-only or read-write). It is shown once; put it into a Modcron secret. The key sees only that view's records and columns, and a write must stay within the view. 600 requests a minute per key.

### The URL for SOAR Message In

The node listens on `<path>` on the HTTP listener named in its *Listener* field (empty or `default`: the standard listener, where the path is relative to the namespace; any other name is an extra listener of the server, where the whole path is used on that listener's own port):

```
http(s)://<modcron-server>:<listener port>/hooks/<namespace id><path>
```

For the path `/soar/ops-7f3a9c2e` in the namespace with the ID `default` (checked on a running Modcron server by the plugin's builder, but SOAR itself has never posted to it) that is `https://modcron.example.com:8081/hooks/default/soar/ops-7f3a9c2e` (8081 is the listener's usual port; use what your server's settings say). Register it as the group's outbound URL in SOAR. The address uses the namespace's ID (the readable "ID" in its dialog), never its name: **renaming the namespace changes nothing**, and an address it had before (its old name, or a former ID) keeps answering as a **webhook alias** until the alias is removed, so the group's outbound URL in SOAR need not change. SOAR sends **no secret** with outbound messages, so the path is the only protection: give it a random part, and keep the listener behind TLS.

## A first flow

1. Create a service `soar` with your server address, and a secret `ops-hook` with the group webhook's secret.
2. Add **SOAR Message In** with the path `/soar/ops-7f3a9c2e` and *Ignore senders* `modcron`. Register its URL as the outbound URL of the group `ops` in SOAR.
3. Connect it to a **Debug** node. Deploy, post a message in `ops` in SOAR: the Debug node shows `{group, sender, from, text, sentAt, ...}` with the tag `group`.
4. To answer, connect Message In to a **SOAR Messages** node: service `soar`, operation `send-to-group`, group `{{payload.group}}`, webhook secret `ops-hook`, sender `modcron`, text `You said: {{payload.text}}`. The reply appears in the group; because its sender is in *Ignore senders*, it does not come back as a new message.

## Not verified against a live SOAR server

Nothing in this plugin has called a real SOAR server: every test runs against `FakeSoar`, a small server on a local port that answers the way SOAR's documentation says SOAR does. The documentation is prose, not OpenAPI, so these were read from it and not tried:

- **Outbound webhook.** The body shape (`{group, messageId, sender, senderKind, senderDisplayName, text, sentAt, attachments[{name, mimeType, size, url}]}`) and the 3 attempts are from SOAR's documentation; whether SOAR needs an `https` outbound URL, what it does with a `200` that has a body, and whether it also posts messages of the webhook's own sender are not stated. The attachment `id` the node adds is taken from the last part of the attachment URL after `/files/`.
- **Download of a group file** (`GET /api/hooks/{group}/{secret}/files/{fileId}`) is assumed to answer the bytes with a `Content-Type`; the file name comes from the node's field, not from SOAR.
- **Group names in URLs.** The group's *name* is used in the path; a renamed group keeps its old name as an alias, which SOAR is said to resolve, but this was not seen.
- **Datatable REST.** `GET /records` is assumed to take `filter` as JSON text and `sort` and `fields` as comma-separated lists (SOAR's server splits them), and to answer `{table, view, total, offset, limit, rows}`. The `#` of a record is assumed to be a number. `expectedVersion` on `PATCH` and the merge-patch/operator body are as in the datatable design.
- **Datatable In** compares a fingerprint of each row without its `_version`; whether SOAR includes other volatile fields in a row of a view is not known. A very large view (over 10,000 records) is only followed up to that number.
- **Limits.** The 64 KB text limit and the 429 + `Retry-After` of bot webhooks are from the spec; group webhooks have no documented limit, and what SOAR does when a webhook post is too large is not stated (the node refuses over 64 KB itself).
- **The listener URL.** That Modcron answers at `/hooks/<namespace id><path>` (port 8081 by default) was checked on a running Modcron server; that a real SOAR group's outbound webhook reaches it and is accepted was not.

## Tests

`mvn test` runs the nodes against `FakeSoar` on a local port (with `FakeRemote`, SOAR's remote caller API, for SOAR Bot): paging, comparing a view, the webhook triggers, the bot's waits, time limits and states, the look-before-resend recipe, signed replies (good, bad, missing, old and future), repeated posts, throttling with `Retry-After`, error answers, secrets that must not leak, and a catalogue test that loads every node type through the engine and checks that each field has help and each description names the error output. No real SOAR server is ever called, and no real token or secret is in the code or the tests.
