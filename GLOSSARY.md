# Glossary

**SOAR (earlier API) group** — The palette group below "SOAR" that holds the seven earlier nodes (SOAR Bot, SOAR Bot In, SOAR Messages, SOAR Message In, SOAR Datatable, SOAR Datatable In, SOAR Request). "Earlier" means the SOAR API before the current one; the nodes keep working. New flows use the integration nodes in the "SOAR" group. Only the palette differs: flows and saved nodes are unchanged.
_Avoid_: old, older, legacy, deprecated

**Event stream** — SOAR's own word: its list of what happened (`GET /events`), read by long-poll from a cursor. Every event has an `id`, its place in the stream; a group message's `seq` is its place in its conversation, a different number. SOAR delivers at least once and keeps events for a limited time (7 days unless set otherwise in SOAR). The SOAR Group In nodes of one service on a server share one poll of it; each node keeps where it stopped reading (context key `streamPosition`: SOAR's cursor `after` as SOAR sent it, and `lastId`, the id of the last event it took or skipped), saved after each message the flow took. When the stream cannot be read from there (older than SOAR keeps, or SOAR restored from a backup) the events in between are missed: the node goes on from SOAR's current position and its alarm says so until a person resets the node or its flow is deployed.
_Avoid_: feed, subscription, offset, checkpoint
