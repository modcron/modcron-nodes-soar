# Recorded answers: Integration addresses and `bot.outbound` events

Real answers of a SOAR test server built with Integration addresses (it gives its version as `1.4.13-SNAPSHOT`; the capabilities say `since: "1.4.14"`). All names are made up: integrations `modcron` (the one under test), `relay` (a second integration, which must not see or use modcron's addresses) and `pager`; addresses `ticket-intake` and `ops-pager-test` (modcron's) and `on-call` (pager's, added by an admin); humans `anna` (admin) and `ben`; bots `helper-bot` and `triage-bot`; group `client-x` (`g-1`). The server's public address was `https://soar.example`.

Each file is `{request, response}`. Keys are masked as `mck_… (<integration>)`. On this fresh server every message happened to be an event, so `id` and `seq` are equal in most events; in general they are not (dedupe on `id`).

| File | What |
|---|---|
| `capabilities.json` | all on, with `events.bot-outbound` and `addresses.manage` |
| `capabilities-addresses-manage-off.json` | `addresses.manage` off: listed in `disabled` |
| `capabilities-addresses-read-under-events.json` | **made up** from the file above: `events.bot-outbound` also lists `GET /events` and `GET /addresses` among its `endpoints` and the feature `list-addresses`, as SOAR 1.4.15 does (the integration may read its own addresses without Manage its addresses) |
| `addresses-list-empty.json`, `addresses-list.json` | `GET /addresses`: own only |
| `addresses-register.json` | `POST /addresses` → 201 |
| `addresses-register-again.json` | the same name again → 200 (already its own) |
| `addresses-409-human.json`, `addresses-409-group.json`, `addresses-409-other-integrations.json` | taken: a human's name, a group's name, another integration's address |
| `addresses-400-bad-name.json` | not a name |
| `addresses-403-manage-off.json` | `GET /addresses` with `addresses.manage` off |
| `addresses-deactivate.json`, `addresses-patch-reactivate.json` | deactivate (`DELETE`) and switch on again (`PATCH`); for reference: the plugin never deactivates |
| `addresses-404-other-integrations.json` | `PATCH` of another integration's address |
| `events-bot-outbound.json`, `events-bot-outbound-attachment.json` | a bot's message to an address, without and with an attachment |
| `events-bot-outbound-names-filter.json`, `events-bot-outbound-all-names.json` | `names=ticket-intake` and every own address |
| `events-404-unknown-name.json`, `events-404-unknown-names.json` | `names=` with unknown addresses |
| `events-404-other-integrations-name.json`, `events-other-integration-sees-nothing.json` | another integration cannot ask for or see modcron's address |
| `events-mixed-group-and-bot-outbound.json` | a group message, a `bot.outbound` and a group message: one order, one cursor |
| `events-group-only-skips-bot-outbound.json` | `types=group.message` leaves them out |
| `events-names-deactivated-still-own.json` | a deactivated address is still a valid `names=` entry |
| `events-own-answer-is-no-event.json` | the integration's own answer under the address is no event |
| `events-replay-after-offline.json` | an integration that was away gets the event from its cursor |
| `events-403-bot-outbound-off.json` | `events.bot-outbound` off |
| `answer-bot-message-sender-address.json` | the answer: `bot.message` with `sender` = the address |
| `answer-409-other-integrations-address.json`, `answer-409-deactivated.json` | an answer refused: another integration's address, a deactivated one |
| `answer-403-inbound-list.json` | the bot's inbound list refuses the answer |
