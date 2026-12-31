# Bounded transaction and tuple visibility prerequisite

This original pure Blood module models runtime transaction status and visibility
for the bounded int4 engine. It does not modify the SQL executor, heap payload,
WAL format, publication simulator, or recovery path.

## Model

A Book belongs to one BookId lifetime. Runtime transaction IDs (RuntimeXid)
are allocated in begin order and start at 1. PublicationOrder is a distinct
caller-supplied logical visibility stamp. A changed transaction receives its
stamp only after successful publication. Orders must be positive and strictly
increase across changed transactions; gaps are valid. The type and value are
not WAL transaction IDs.

A Snapshot can only be made by capture_snapshot or select_snapshot. It
records the active other IDs, greatest allocated runtime ID, and latest
published-change order observed at capture. Transaction-scope selection returns
the retained snapshot unchanged. Statement-scope selection captures a fresh
snapshot. The owner must still be active and both book ID and owner must match
when a snapshot is reused or checked.

Tuple versions carry an inserting command reference and an optional deleting
command reference. For the owner transaction, an insert is visible when
cmin < current_command_id, and a delete takes effect when
cmax < current_command_id. For other transactions, a change is visible only
when its runtime ID is at or below the snapshot's ID horizon, it was not active
at capture, and it has a published change order at or below the snapshot's
publication horizon. Aborted inserts stay invisible; aborted deletes do not
hide their prior version. A tuple that names an unknown transaction or a
committed unchanged transaction is rejected as inconsistent input.

finish_unchanged takes no publication order. Read-only and net-unchanged
transactions do not receive invented WAL receipts or advance the visibility
horizon. abort also leaves the horizon unchanged.

The book retains all status entries and is bounded to a caller-selected
capacity no larger than 1,024. begin reserves one entry for the transaction;
it fails with HistoryFull before adding an ID when capacity is exhausted.
Runtime ID allocation reserves u64::MAX as the exhausted next-ID marker and
never wraps. next_command_id rejects incrementing u64::MAX. Publication
orders are supplied, not incremented; zero and non-increasing values fail.
Transitions validate before producing a replacement book, so a failed
operation cannot publish a partially updated value.

The book ID must be unique for the entire lifetime of any retained snapshots.
The owning process must choose a new ID when it replaces or resets a book.
This pure module cannot generate or globally verify that identity.

## External publication boundary

The module does not validate storage receipts. A future shared owner must
validate the successful durable receipt against its proposed change, reserve
transaction-history capacity and preflight the publication order before durable
publish, then record the change only after publication succeeds. Snapshot
capture and commit publication must be serialized by that owner so the book's
captured active IDs and order horizon describe one coherent point. An uncertain
publication must fence the owner until it resolves the durable outcome; the
visibility module does not resolve or retry uncertain writes.

The existing bounded WAL writer is a single-writer simulator. This model adds
no concurrency, isolation-level, lock, durability, or multi-writer claim.

## API

- Book.new(book_id, capacity) creates a bounded status book.
- begin(book) returns a new book and a unique runtime ID.
- validate_published_change(book, xid, order) preflights a changed commit.
- record_published_change(book, xid, order) records a confirmed changed commit.
- finish_unchanged(book, xid) completes without a publication stamp.
- abort(book, xid) completes as aborted without advancing publication order.
- capture_snapshot(book, owner) captures an immutable snapshot.
- select_snapshot(book, owner, Statement) refreshes at statement scope;
  Transaction { retained } reuses a saved snapshot.
- tuple_visible(book, snapshot, current_command_id, tuple) returns a checked
  visibility result.

Status lookup is a linear scan over the bounded Vec; no map or external
dependency is needed. The API is a prerequisite model and is not wired into
TransactionEngine.

## Focused tests

visibility_tests.blood covers own command order, committed and aborted
inserts/deletes, out-of-order commit versus runtime begin order, transactions
active at capture that commit later, statement refresh versus retained
transaction snapshots, read-only completion, wrong book/owner, finished owners,
unknown and malformed tuple references, counter and capacity bounds, invalid
publication order, and failure atomicity. It also checks unchanged creator and
deleter references before active-set, ID-horizon, and insert-visibility
shortcuts can hide them.

## Verification

Commands requested for this slice:

~~~sh
"$HOME/.blood/blood" check
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test src/session/visibility_tests.blood
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release src/session/visibility_tests.blood
"$HOME/.blood/blood" map --in src/session --sig --all
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check
git diff --check
~~~

## Results

Environment: Linux x86-64, Blood 0.0.26 (#9278c48e, store vintage #33f2e756).

- `blood check` passed.
- The uncached focused target passed 14/14 tests in normal mode and 14/14 in
  release mode.
- `blood map --in src/session --sig --all` passed and showed the visibility
  module's exported API.
- `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check` passed
  236 Blood tests plus the workspace and local Linux checks. It ran without
  `PG_BIN`, so live PostgreSQL comparisons were not part of this result.
- Standalone `git diff --check` and staged `git diff --cached --check` passed
  for the three-file change.

## Provenance

The visibility model, tests, and notes are original BloodPG work. The
transaction and snapshot rules follow the project's architecture contract and
the PostgreSQL 18.6 behavioral reference named in ADR 0001. No PostgreSQL or
pgrust code, fixtures, or translations were copied. The implementation uses
only the Blood 0.0.26 standard Vec, Option, and Result APIs verified with
blood guide std; project signatures were inspected with blood map.
