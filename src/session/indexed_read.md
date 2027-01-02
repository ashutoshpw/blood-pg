# Snapshot-scoped indexed equality read

`indexed_read.read_equal` is a read-only session slice over the merged
`row_scheduler.Scheduler`, `shared_owner.Owner`, and `storage.int4_index` APIs.
Each call invokes exactly one `Scheduler.scan`. It copies only that scan's
visible `Row` values into a bounded temporary `int4_heap.Heap`, builds the
existing equality index for the requested column, and returns matching rows in
the scan's stable RowId order. Duplicate row values remain duplicated in the
result. No RowId or VersionId is returned or inferred from a row value.

The returned `Transition` always contains the scheduler and event vector from
that scan. A scheduler error is wrapped without replacing its typed error. An
empty match set is a successful empty vector. If the defensive heap row bound
or relation check fails, the scheduler transition and events are still
returned. The current scheduler's owner bound is at most
`storage.int4_heap.MAX_ROWS`, so `ScanRowsTooLarge` is defensive; it is tested
through the internal scan-completion helper because a valid public scheduler
cannot produce an oversized scan.

This module does not add SQL parsing or dispatch, change binding plans, or
encode protocol responses. The next SQL adapter must bind the supported
column/equality literal, call `read_equal` with the active scheduler and
session handle, preserve the returned scheduler transition, then project and
encode the row values using the existing wire layer. Existing
`concurrent_binding` does not yet expose this equality plan. The module is
auto-discovered by the existing `bloodpg.session` package; no package
registration change was needed.

## Tests and limits

The focused tests use real scheduler fixtures. For each equality assertion,
the expected scan and `read_equal` start from cloned copies of the same
scheduler state and session handle. The tests compare the complete returned
scheduler and event vector to the independent `Scheduler.scan` branch, then
compare row values to an independently filtered scan result. This rejects a
lookup that returns its unadvanced input scheduler.

Coverage includes both columns, repeated row values, duplicate first-column
keys when the low-level scheduler permits them, second-column lookup across
different first-column keys, signed int4 extrema, no matches, private updates
and rollback, failed and fenced sessions, and the defensive capacity path
including state/event retention. Isolation checks assert exact post-commit
Read Committed and Repeatable Read result rows. Repeatable Read's first
indexed lookup is a no-match for a value introduced by the later commit; its
empty result pins the pre-commit snapshot.

The index is rebuilt for each call and is not retained across statements. This
is a bounded correctness slice, not an online index-maintenance strategy, SQL
adapter integration, benchmark, or M4 completion claim.

## Provenance

The implementation uses only the merged original BloodPG APIs in
`row_scheduler`, `shared_owner`, `int4_heap`, and `int4_index`, plus the pinned
Blood standard library. The index and adapter code are original BloodPG; no
PostgreSQL or pgrust source, fixtures, tests, translations, external data, or
pending-branch imports were used. The pinned project toolchain is Blood 0.0.26.

## Local checks

From the repository root:

```sh
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test src/session/indexed_read_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release src/session/indexed_read_tests.blood --show-output
BLOOD="$HOME/.blood/blood" scripts/check
```

## Evidence

Environment: Linux x86-64, Blood 0.0.26 (`#9278c48e`, store vintage
`#33f2e756`).

- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check` passed.
- The focused normal and release commands above each passed 6/6 tests.
- `blood guide std` and `blood map --in src/session --sig --all` were used to
  verify the pinned standard library and exposed module signatures. The map
  confirms `read_equal` takes a scheduler, session handle, int4 column and
  equality value, and returns a scheduler transition of row values.
- `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check` passed.
  The workspace ran 395/395 Blood tests. The offline oracle, multi-session,
  transaction, process-ledger, Linux file, publication, repair, socket,
  interruption, restart, and benchmark contract checks passed. `PG_BIN` was
  unset, so live PostgreSQL reference schedules and their candidate comparisons
  did not run. The gate's final `git diff --check` passed.

No live BloodPG SQL equality dispatch, online index maintenance, performance
measurement, production endpoint, or M4 completion claim was tested or made.
