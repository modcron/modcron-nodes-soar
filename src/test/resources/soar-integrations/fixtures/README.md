# Modcron integration API: recorded fixtures

Real answers of a SOAR v1.1.0 test server with demo data (the names are made up; no bot ever replied unless said), integration `modcron-test`.
Shape per file: `{request:{method,path,query,body}, response:{status,body}}`. All calls (except `401-*`) carry `Authorization: Bearer mck_…redacted`
(the header is not stored in the files). Ids like `m63`/seq values come from this one run. The fake daemon never replies, so every `?wait` times out.

| File | Call | Status |
|---|---|---|
| 401-missing-key | GET /bots, no Authorization header | 401 |
| 401-wrong-key | GET /bots, wrong `mck_` key | 401 |
| 403-capability-disabled | POST /bots/demo-bot/actions/compact with `bot.compact` off | 403 `{ok,error,capability}` |
| capabilities | GET /capabilities (all enabled) | 200 |
| capabilities-compact-disabled | GET /capabilities with `bot.compact` off (it is missing) | 200 |
| list-bots | GET /bots | 200 |
| list-groups | GET /groups (incl. log group `log-demo-deploys`) | 200 |
| bot-message-send | POST /bots/demo-bot/messages (sender demo-user, no wait) | 200 |
| bot-messages-wait-timeout | GET /bots/demo-bot/messages?sender=demo-user&after=63&wait=5 (follow-up, times out) | 200 `timedOut:true` |
| bot-message-send-wait | POST /bots/demo-bot/messages?wait=3 | 200 `timedOut:true, replies:[]` |
| bot-message-external-sender | POST /bots/demo-sage/messages, sender `demo-uptime-monitor` | 200 |
| bot-message-stopped-bot | POST /bots/demo-keeper/messages?wait=3 (bot stopped: queued, not waited for) | 200 with `note` |
| bot-message-unknown-bot | POST /bots/nobody/messages | 404 |
| group-message-chat | POST /groups/demo-ops-alerts/messages | 200 |
| group-message-log | POST /groups/log-demo-deploys/messages (sender `demo-ci-runner`) | 200 |
| action-compact / action-restart | POST /bots/demo-bot/actions/{compact,restart} | 200 |
| action-compact-reenabled | same, after switching `bot.compact` back on | 200 |
| action-compact-bot-not-online | POST /bots/demo-keeper/actions/compact (stopped) | 409 |

## Added in a second run (a second test server, same v1.1.0 and demo data; ids differ from the table above)

Here a bot **did** reply: demo-bot answered with its bot token (`POST /api/bot/messages {to: demo-user}`), and the demo data's fake daemon had already
reported demo-bot idle, so the turn counted as ended 1.5 s later. Seqs: demo-user's message 63, demo-bot's reply 64. Group posts in `demo-ops-alerts` start at seq 65.

| File | Call | Status |
|---|---|---|
| bot-message-send-wait-before-reply | POST /bots/demo-bot/messages?wait=2 (demo-bot has not answered yet) | 200 `timedOut:true, replies:[]` |
| bot-messages-wait-turn-ended | GET /bots/demo-bot/messages?sender=demo-user&after=63&wait=5, after demo-bot's reply: **the bot node's main path** | 200 `turnEnded:true, timedOut:false`, 1 message `direction:"from-bot"`, `lastSeq` 64 (key `timedOut` present even when false) |
| 403-group-sender-not-member | POST /groups/demo-design-chat/messages, sender `demo-bot` (a bot that is not a member) | 403 `{ok:false, error}` (no `capability` key: not a disabled capability) |
| 403-group-announce-bot-sender | POST /groups/demo-announcements/messages, sender `demo-bot` (bot, member of an announce group) | 403 `{ok:false, error}`, long advice text |
| group-message-queued | POST /groups/demo-ops-alerts/messages, sender `demo-bot`, the 21st bot post within a minute (group limit 20/min) | 200 `{ok, group, queued:true, delaySeconds}`, **no `messageId` / `seq`** |
| instance-pause-all | POST /instance/actions/pause-all | 200 `{ok, action, paused:true}` |
| instance-resume-all | POST /instance/actions/resume-all | 200 `{ok, action, paused:false}` |
