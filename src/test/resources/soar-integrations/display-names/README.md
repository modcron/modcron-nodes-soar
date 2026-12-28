# Recorded answers: display names on events

Real answers of a SOAR test server whose events carry display names, with made-up names: the human `anna` (display name "Anna Berg"), the group `client-x`, the table `orders` and the integration `flow-runner`. Each file is `{request, response}`, the key masked.

| File | What |
|---|---|
| `capabilities.json` | the feature `display-names` on `events.group-messages` and `events.datatables` |
| `events-group-message-human-sender.json` | a group message from a human, with `senderDisplayName` |
| `events-datatable-record-human-by.json` | a record inserted by a human, with `byDisplayName` |
| `events-datatable-record-integration-by.json` | a record inserted through the integration: `byDisplayName` is null |

Tests also change one field of a recorded event, for the cases without a recording; those answers are made up.
