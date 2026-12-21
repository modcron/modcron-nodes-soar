# Recorded answers: SOAR's datatable events and datatable calls

Real answers of a SOAR test server with the event stream and datatable access (it gives its version as `1.4.13-SNAPSHOT`). All names are made up: humans `anna` and `ben`, bot `helper-bot`, outside sender `carla`, group `client-x` (`g-1`), and table `orders` with the fields `title`, `status` (open or done), `amount` and `pin` (a password field) and the views `Open` (status is not done) and `Done` (status is done). The server kept events for **90 s**, so the 409 for a place that is too old is real (SOAR's default is 7 days).

Each file is `{request, response}`. The key is masked as `mck_…`.

| File | What |
|---|---|
| `capabilities.json` | every capability on: `events.datatables`, `datatable.read`, `datatable.write` (both with `endpoints`) and `datatable.delete` (`destructive`) |
| `capabilities-with-disabled.json` | the capabilities with the top-level `disabled` list (here `datatable.delete`, `bot.reset` and `instance.pause-all` switched off); the other `capabilities*.json` files are from before that list existed |
| `capabilities-datatables-off.json` | the four datatable capabilities off |
| `events-dt-403-capability-off.json`, `datatables-403-{read,write,delete}-off.json` | 403 for each |
| `datatables-list.json`, `datatables-table.json` | the list of tables, and one table's fields and views |
| `datatables-insert.json` | 2 records inserted with `sender: anna` (the password masked in the answer) |
| `events-dt-inserted.json` | their 2 `inserted` events |
| `datatables-records-filter.json`, `…-view.json`, `…-fields-unmasked.json` | records by a filter and sort, by the `Open` view, and with `fields=title,pin` (the password shown) |
| `datatables-record.json` | one record with its `version` |
| `datatables-update-operators.json`, `events-dt-updated.json` | an update with `$inc` and `$set` and `expectedVersion`, `sender: helper-bot`; then its event with `before` and `after` |
| `datatables-update-409-conflict.json` | an old `expectedVersion`: 409 with `current` |
| `datatables-delete.json`, `events-dt-deleted.json` | a record to the trash (`sender=carla`); then its event (`after: null`, `before` the last state) |
| `datatables-restore.json`, `events-dt-restored.json` | back from the trash |
| `events-dt-two-views.json` | `tables=orders:Open,orders:Done`: one change that matches both views differently (`Open: left`, `Done: entered`), then a change inside `Done` (`updated`), then an insert (`Open: entered`) |
| `events-dt-view-and-table.json` | the same changes with `tables=orders:Open,orders`: the plain table entry adds the change itself |
| `events-mixed-messages-and-records.json` | a group message, a record and a group message, in one order with one cursor |
| `events-dt-404-unknown-table.json`, `events-dt-404-unknown-view-and-table.json` | 404 with `unknown` |
| `datatables-404-table.json`, `datatables-404-record.json`, `datatables-400-bad-filter.json` | errors of the calls |
| `events-dt-409-cursor-too-old.json` | a place whose next event (a record) is past the time the server keeps events |
| `events-dt-star-and-view.json` | from a later build: `tables=*,orders:Open`, every table plus the view's matching (a second table `tickets`; one name in the two files above changed to `ben`) |
| `events-dt-star-and-plain-table.json` | `tables=orders,*`: both entries appear for a change to `orders` |
| `events-dt-star-404-unknown-table.json` | `tables=*,invoices`: 404 for the unknown table next to `*` |

**Made up from these:** the capabilities with `events.datatables` listing the feature `tables-wildcard` (SOAR 1.4.14 adds `features` to every capability), until SOAR's own recording of it comes.
