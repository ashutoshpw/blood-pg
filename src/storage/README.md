# M1 storage model

This package is a pure Blood state machine for append, WAL flush, acknowledgment,
page flush, crash and reopen. It does not open files or make a durability claim.

## Local commands

From this directory:

```sh
"$HOME/.blood/blood" check
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --show-output --slowest 10
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release --show-output --slowest 10
```

From the repository root, run the complete local gate with the pinned compiler:

```sh
BLOOD="$HOME/.blood/blood" scripts/check
```

## Model and evidence

- `wal` and buffer pages are volatile process state. `stable_wal` and
  `stable_pages` are the modeled state retained by a crash. A flush that
  succeeds copies the full modeled prefix or page image.
- `acknowledge(tx)` succeeds only when the transaction's write and commit are
  in stable WAL. Page flush additionally requires the page's write record and
  commit record to be stable. A failed flush fences the process until reopen.
- Reopen starts from stable pages and replays committed writes whose record LSN
  is newer than the page LSN. The same replay can run again before page flush.
  The `acked` vector is an external test ledger preserved across simulated
  restarts so acknowledgment invariants can be checked. On every reopen, a
  stable transaction with writes but no commit or abort is classified as
  aborted. Its ID stays reserved from commit, acknowledgment, and write reuse;
  new transaction IDs remain usable.
- The bounded trace test enumerates every action sequence of lengths 0 through
  5 over 10 actions: 111,111 traces, including invalid orderings. It checks the
  WAL prefix, page LSN, commit, and acknowledgment invariants after each step.
- WAL-sync failure tests enumerate each whole-record stable prefix for a second
  transaction (old stable prefix, data only, and data plus commit). The first
  acknowledged transaction remains present; the in-flight second transaction
  is absent unless its commit record is in the stable prefix.
- Page-sync failures cover unchanged, complete despite reported failure, and a
  torn page. Reopen redoes the first two from WAL and rejects the torn page.
  Regressions cover stable incomplete transactions, same-ID writes to another
  page, failed WAL sync with a write-only prefix, stable-prefix preservation,
  fresh transaction IDs, abort, multiple pages, repeated recovery, unsupported
  operations, and WAL-before-page gating.

Latest local evidence on 2026-12-30: Blood 0.0.26 `check` passed. Both uncached
commands above executed 9 tests, all passed. From the repository root,
`BLOOD="$HOME/.blood/blood" scripts/check` passed and reported 9 storage tests
passed; the other M1 packages remain marked planned only in this base.

## Limits and open contracts

This model uses whole WAL records and logical page values. It does not model
byte encoding, checksums, partial WAL records, actual short I/O, sync syscalls,
filesystem or directory persistence, concurrent writers, group commit,
checkpoints, WAL retention, visibility, undo, or physical page layout. Page
flush is deliberately allowed only after commit WAL is stable, which avoids
modeling pre-commit dirty-page undo. A torn page is rejected because this
package has no full-page image or page-repair format. These bounds are not
evidence of filesystem, device, process-kill, or power-loss durability.

The next dependency is an integration-reviewed VFS fault adapter that can
exercise byte-level writes, barriers, and recovery without changing this model's
claims. The parent integration owner owns that adapter and shared evidence.

## Provenance

The model and tests are original Blood code for this package. The package
skeleton was created with Blood 0.0.26 `blood new --lib`. Blood standard-library
signatures were checked with `blood guide std`, and the exported API was checked
with `blood map --sig`. The compiler is `blood 0.0.26 (#9278c48e, store vintage
#33f2e756)`.

PostgreSQL 18.6 source at `/tmp/bpg-ref/postgresql-18.6` was inspected read-only
for behavioral context: `src/backend/access/transam/xact.c` around
`RecordTransactionCommit` (lines 1498-1508) flushes WAL before publishing
transaction status, and `src/backend/access/transam/xlog.c` defines
`XLogFlush` (line 2780). Its `COPYRIGHT` records the PostgreSQL License. No
PostgreSQL or pgrust code, fixtures, or generated translations were copied into
this package.
