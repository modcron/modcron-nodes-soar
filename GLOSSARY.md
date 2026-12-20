# Glossary

**SOAR (earlier API) group** — The palette group below "SOAR" that holds the seven earlier nodes (SOAR Bot, SOAR Bot In, SOAR Messages, SOAR Message In, SOAR Datatable, SOAR Datatable In, SOAR Request). "Earlier" means the SOAR API before the current one; the nodes keep working. New flows use the integration nodes in the "SOAR" group. Only the palette differs: flows and saved nodes are unchanged.
_Avoid_: old, older, legacy, deprecated

**Event stream** — SOAR's feed of what happened (`GET /events`), read by long-poll from a cursor. Every event has an `id`, its place in the stream; a group message's `seq` is its place in its conversation, a different number. SOAR delivers at least once and keeps events for a limited time (7 days unless set otherwise in SOAR).
_Avoid_: feed, subscription

**Shared poll** — The one long-poll of the event stream that all event triggers using the same integration service on one server share (SOAR allows 16 open polls per key). It keeps no place of its own and ends when the last trigger stops.
_Avoid_: connection pool, multiplexer

**Saved place** — Where one event trigger stands in the event stream, kept in its node context and saved after each message the flow took: SOAR's cursor (`after`, kept as SOAR sent it) and the id of the last event it took or skipped (`lastId`). Versioned (`v`); a newer version is refused, never guessed.
_Avoid_: offset, bookmark, checkpoint

**Gap** — Events a trigger could not receive: its saved place is older than SOAR keeps events, or above SOAR's current position (SOAR restored from a backup). The trigger goes on from SOAR's current position, and its alarm stays until the node is reset or its flow deployed.
_Avoid_: hole, data loss
