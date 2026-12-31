# Pending candidate image

`Owner.pending_candidate` and `Scheduler.pending_candidate` expose one exact
in-memory preflight as a detached row image. Both APIs require the current
owner-issued publication token and reject fenced state. Export is repeatable
and does not resolve the token, change owner or scheduler state, alter locks,
or wake waiters.

## Image contract

`PendingCandidate` carries the exact token and fixed relation OID, plus two
bounded lists of `CandidateRow` values:

- `rows` contains the candidate's current live rows after the pending write
  set.
- `committed_baseline` contains the current live rows from committed owner
  state immediately before that write set.

Each list is in ascending RowId allocation order. SQL values, keys, and heap
positions do not affect ordering. Rows carry actual owner-issued RowIds and
the original two-int4 values. Deleted rows, superseded versions, and writes
from other active transactions are absent. A returned row has no VersionId;
the export never exposes internal row-version records. The owner bounds each
list to `storage.int4_heap.MAX_ROWS` (506) live rows.

The exact pending token succeeds. A stale token after resolution returns
`StalePublicationToken`; a different token in the same book returns
`MismatchedPublicationToken`; a foreign book returns `WrongBook`; no pending
token is reported as stale by the owner and `PublicationNotPending` by the
scheduler. These failed reads do not fence or mutate an otherwise healthy
state. An already fenced owner or scheduler returns its fence error.

If owner resolution succeeds but scheduler terminal cleanup fails, the
scheduler keeps the pre-resolution owner, token, and lock state, sets its
global fence, returns the original cleanup error, and emits only
`PublicationFenced`. It emits no terminal-success or wake event. This bounded
slice defines no recovery path for that fence. Every later `resolve` call
returns the same fenced scheduler with `OwnerFenced` and no events, without
re-entering owner resolution.

## Manual testing guide

Run the following from the repository root with the pinned Blood 0.0.26
binary. The focused command exercises the candidate API and the private
namespace scheduler failure setup. The full command runs the uncached offline
repository checks; leaving `PG_BIN` empty skips live PostgreSQL schedules.

```sh
BLOOD=/home/ashutosh/.blood/blood
BLOOD_NO_VERDICT_CACHE=1 "$BLOOD" test src/session/pending_candidate_tests.blood src/session/pending_candidate_internal_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 "$BLOOD" test --release src/session/pending_candidate_tests.blood src/session/pending_candidate_internal_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 "$BLOOD" check
"$BLOOD" map --in src/session --sig --all
BLOOD="$BLOOD" BLOOD_NO_VERDICT_CACHE=1 PG_BIN= scripts/check
git diff --check
```

The tests cover stable RowId order under permuted row values and updates,
owner-level deletion, exclusion of another transaction's private insert,
reverse-order disjoint commits, exact and repeated export, wrong and replayed
tokens, no pending candidate after a no-op, fenced rejection, and successful
resolve after repeated export. Scheduler tests also check pending disconnect
retains active lock state. A private test corrupts only a waiter association
inside test setup, so `finish_terminal` fails after owner resolution; it checks
the original error, preserved lock state, global fence, and sole
`PublicationFenced` event. Retry tests exercise committed,
definitely-not-published, and uncertain outcomes after a fence and require the
exact same scheduler, token, and locks with no retry events. There is no
production fault-injection hook.

## Local verification

On 2026-12-31, Linux x86-64 with Blood 0.0.26 (`#9278c48e`, store vintage
`#33f2e756`):

- The focused candidate tests passed 6/6 in normal and release mode.
- The full normal and release Blood suites each passed 320/320 tests.
- `blood check`, `blood map --in src/session --sig --all`, and
  `git diff --check` passed.
- Uncached `BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 PG_BIN= scripts/check`
  passed. Its offline checks included 19 PostgreSQL multi-session controls,
  12 oracle fixtures, 3 extended exchanges, 20 transaction queries, 44
  protocol regressions, transaction/process-ledger checks, Linux file and
  publication checks, process interruption and recovery checks, and 31
  benchmark contract tests.

`PG_BIN` was empty, so live PostgreSQL schedules were not run. These checks do
not establish disk durability, real concurrent-client behavior, or a
production publication contract.

## Limits and provenance

This is simulated in-memory publication. It adds no disk publisher, receipt,
SQL path, socket path, M3 storage behavior, durable commit acknowledgment, or
recovery contract. It does not claim PostgreSQL conformance, filesystem
durability, performance, or production readiness.

The code is original BloodPG code using the existing shared owner, scheduler,
visibility, row-lock, and int4 heap interfaces. Blood 0.0.26 `Vec`, `Option`,
and `Result` signatures were checked with `blood guide std` and
`blood map --in src/session --sig --all`. No pgrust code, fixtures, tests,
translations, external data, or pending-branch imports were used.
