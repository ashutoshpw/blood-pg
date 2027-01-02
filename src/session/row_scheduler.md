# Fixed relation transaction scheduler

`row_scheduler.blood` joins the merged `shared_owner` and `row_locks` state
machines for one catalog-validated two-int4 relation. `Scheduler` is the one
state value threaded through each transition. The shared owner holds all row,
version, snapshot, and write-set state; the lock book holds only row locks and
wait requests. Session records retain an in-flight statement's original row,
statement context, predicate, assignment, and exact wait token.

This is a deterministic model integration. It does not execute SQL, start
threads, model client sockets, publish WAL, perform file I/O, or establish
durability or real concurrent-connection behavior.

## Fixed descriptor and seed

`Scheduler.new` creates an unconstrained owner. The opt-in
`Scheduler.new_with_unique_int4_column` selects one of the descriptor's int4
columns for prepare-time uniqueness. Both constructors share catalog
validation and lock-book construction, and retrieve the fixed descriptor from
a one-entry `int4_catalog.Catalog` before creating either runtime book. The
descriptor cannot be replaced and there is no DDL API. `Scheduler.seed`
accepts one batch of at most `shared_owner.MAX_WRITE_SET` rows. It gets stable
identities from `Owner.insert` and installs the owner, lock book, and IDs only
after the complete seed transaction succeeds. Unconstrained seeds preserve
duplicates. A constrained owner's duplicate candidate rejects the whole seed
transition, so a valid retry starts from the original scheduler state.

`Scheduler.row_key` accepts only an ID retained from that successful seed. It
asks the owner for the fixed relation target and then creates a book-scoped
lock key. Values, ordinals, and heap positions are never lock identities.

## Public operations

- `begin` creates an explicit-isolation owner transaction and registers its
  owner-issued xid with the matching lock book. Read Uncommitted maps to Read
  Committed. Repeatable Read captures its snapshot at the first statement.
  Serializable is rejected before either book changes.
- `read` and `scan` each start one statement and read through the owner. Read
  Committed refreshes at the next statement; Repeatable Read reuses the first
  statement's transaction snapshot. Neither can observe another transaction's
  private write set.
- `update_where` accepts one optional equality for each int4 field and one
  column-specific assignment. It checks the original statement-visible row
  before requesting its row lock. An immediate grant and a woken grant both
  call `Owner.recheck_after_wait` with the original statement context and row.
  The owner rechecks only that stable target. A matching update applies its
  assignment to the latest target value, preserving the other field.
- A blocked update returns the exact wait token, blocker, key, and ticket, and
  emits `Event.Blocked`. Once a lock is handed off,
  `Event.WakePendingRecheck` makes the wake observable. `resume` and
  `cancel_wait` require the same session and exact token. A wake is not
  accepted until `resume` rechecks the original target and predicate. A
  Repeatable Read version conflict rejects the handoff, emits
  `Event.RecheckConflict`, passes the key to the next FIFO waiter, and leaves
  the conflicting session failed until rollback or disconnect.
- `commit` prepares the write set. No-change commits clean up immediately. A
  changed write set returns the owner's exact in-memory publication token and
  retains every lock. `resolve` releases locks and emits wakes only after the
  owner reports Committed or DefinitelyNotPublished. Uncertain or mismatched
  outcomes fence the scheduler and retain the publication token and locks. On
  a scheduler constructed with a unique int4 column, the owner checks the
  merged live candidate during prepare. A duplicate returns the full typed
  owner `UniqueViolation`, fails that transaction, and creates no publication
  token. Its row locks remain held until rollback or disconnect.
- `pending_candidate` returns a detached candidate and committed baseline only
  for the scheduler's exact pending token. It does not consume the token,
  change locks, or wake waiters. Wrong, stale, absent, and fenced requests
  return errors without changing scheduler state.
- `rollback` aborts an active or failed transaction and cleans up its waits
  and locks. `disconnect` does the same cleanup with a distinct terminal
  event. A session in a failed state remains unable to read, update, commit,
  or cancel until rollback or disconnect. A deadlock victim's write set and
  locks are aborted immediately while its failed session state remains until
  rollback or disconnect.

`Scheduler.observe` reports tracked, active, waiting, pending-recheck, failed,
and publication-pending sessions, their per-session statuses, lock and queue
counts, wait edges, the fixed seed count, and the global fence. Waiting and
pending-recheck sessions are included in `active_sessions`; the failed and
publication-pending counts are separate. Terminal session records are removed
after cleanup, while terminal outcomes are returned and emitted as events.

## State and failure rules

Owner-issued xids are registered in increasing order. Lock identities bind the
same `BookId`, fixed relation OID, and stable `RowId`. The lock book provides
FIFO queues, a deterministic greatest-xid cycle victim, and one pending
recheck per waiter. Disjoint row writes stay in separate owner write sets;
prepare applies each write set to the current committed versions so a later
disjoint commit does not replace another transaction's change.

Each public operation computes against replacement values. Preflight errors,
stale tokens, wrong-session tokens, and queue-capacity errors return the input
scheduler without a partial owner or lock transition. Owner write conflicts
and `WriteAlreadyStaged` failures during an update put that transaction in the
failed state. Rollback then removes its private write set and releases its
locks. In particular, a second update of a row already staged by the same
transaction is a statement failure; it cannot publish the earlier write until
the whole transaction is rolled back. Ticket, xid, version, snapshot-history,
write-set, row, and version bounds remain checked by their owning modules;
counters do not wrap.

A pending publication blocks new statements and lock transitions that could
hand a key to another waiter. Matching definite resolution updates the owner
first and then finishes the publisher's lock transaction. Mismatched and
uncertain outcomes do not release locks or wake waiters. The publication token
is an in-memory owner token, not a WAL record, storage receipt, or durable
commit acknowledgment. A prepare-time unique conflict also leaves publication
order untouched; a later successful commit receives the next available order.

If the owner resolves but `finish_terminal` then fails, the scheduler restores
the pre-resolution owner and lock state, sets its global fence, returns the
original cleanup error, and emits only `PublicationFenced`. It does not emit a
terminal-success or wake event. This preserves the publication token and
pre-resolution locks for review; there is no recovery path in this model.
Every later `resolve` on a fenced scheduler returns
`Error.Owner { error: OwnerFenced }`, with the exact scheduler value and no
events. It does not re-enter owner resolution for any requested outcome.

## Limits and exclusions

- One fixed relation, seeded once with at most 64 rows. `Scheduler.new` keeps
  duplicate values. The explicit unique constructor can constrain one int4
  column. There is no runtime insert, delete, DDL, index, second unique column,
  or catalog-mutation operation. Uniqueness is checked at in-memory prepare
  time; the scheduler adds no unique-key lock or wait path.
- The merged row-lock book caps live transactions at 16, live keys at 512,
  and queued requests at 16. Callers may configure smaller limits. Owner
  snapshot-history, row-version, and write-set bounds remain in force.
- The owner allows one staged write intent per stable row in a transaction;
  updating that same row again fails the transaction with `StatementError`.
  Rollback discards its earlier staged writes. Writes to separate rows are
  supported within the owner write-set bound.
- Scheduler calls are deterministic value transitions. They report waits and
  wakes; they do not block or schedule threads.
- Serializable is unsupported. Isolation behavior is limited to the explicit
  Read Committed and Repeatable Read snapshot/recheck paths described above.
- The unique-column option is not wired to SQL DDL or the SQL adapter. It makes
  no SQLSTATE, PostgreSQL conformance, WAL publication, crash recovery,
  durability, performance, or production database claim.

## Focused checks

Run with the pinned Blood 0.0.26 toolchain:

```sh
/home/ashutosh/.blood/blood test src/session/row_scheduler_tests.blood --show-output
/home/ashutosh/.blood/blood test --release src/session/row_scheduler_tests.blood --show-output
/home/ashutosh/.blood/blood check
/home/ashutosh/.blood/blood map --in src/session --sig --all
PG_BIN= BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 scripts/check
git diff --check
```

The focused suite checks descriptor and seed validation; both opt-in unique
columns and default duplicate preservation; atomic duplicate-seed rejection
and valid retry; overlapping equal unique updates with commit, rollback, and
definite nonpublication outcomes; full owner violation fields;
failed-transaction state; no conflict publication token/order consumption;
lock retention until rollback or disconnect; waiter wake and predicate
recheck; and the uncertain publication fence. It also checks unsupported
isolation;
Read Uncommitted aliasing; disjoint commits; field preservation; no dirty
reads; exact blocker, key, ticket, and wake tokens; commit and rollback
predicate rechecks; Repeatable Read conflict failure; failed-state blocking;
FIFO handoff after a Repeatable Read conflict; repeat-write failure and atomic
rollback; deadlock victim cleanup; queued and pending cancellation and
disconnect; stale and cross-session tokens; queue and active-session capacity;
no-match lock avoidance; terminal cleanup; and fencing on uncertain or
mismatched publication outcomes. `tests/pg_multisession` remains a separate
PostgreSQL reference and is not evidence that this model implements SQL.

## Local results

On 2026-12-31 with Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`), the
focused scheduler suite passed 21/21 tests in normal mode and 21/21 in release
mode. `blood check`, `blood map --in src/session/row_scheduler.blood --sig --all`, and
`git diff --check` passed. The uncached `scripts/check` passed 296 Blood tests,
19 offline multi-session controls, the 12 offline oracle fixtures, 3 extended
exchanges, 20 transaction checks, 44 protocol regressions, local Linux and
process checks, and 31 benchmark contract checks. `PG_BIN` was empty, so live
PostgreSQL schedules were not run in this command. No performance trial was
run.

### Unique-column scheduler integration on 2027-01-02

This slice starts from verified main `d3033bfd42983bbcf86d041574b89dc5d44947ce`
(`#185`). The explicit unique scheduler constructor delegates to the merged
`Owner.new_with_unique_int4_column` API. Tests seed duplicate values on either
column, preserve duplicates through the default constructor, reject an
invalid constrained seed without changing scheduler state, and retry a valid
seed with row IDs starting at 1. Two transactions update different rows to
the same value. A committed winner makes the later prepare return the complete
typed owner violation and leave that failed transaction's row lock in place;
both rollback and disconnect release it and safely wake an existing row
waiter. After recheck, the waiter commits at publication order 3 following
the winner at order 2, showing that the failed prepare reserved neither a
token nor an order. Separate traces cover an earlier rollback and
`DefinitelyNotPublished` before the competing commit. Fresh observer scans
check final rows. An uncertain resolution fences the scheduler while
retaining the pending token and row waiter.

On Linux x86-64, Python 3.14.5, and pinned Blood 0.0.26 (`#9278c48e`, store
vintage `#33f2e756`), these commands passed:

```sh
/home/ashutosh/.blood/blood test src/session/row_scheduler_tests.blood --show-output
/home/ashutosh/.blood/blood test --release src/session/row_scheduler_tests.blood --show-output
/home/ashutosh/.blood/blood check
/home/ashutosh/.blood/blood map --in src/session --sig --all
PG_BIN= BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 scripts/check
git diff --check
```

The focused scheduler tests passed 25/25 in normal and release mode. The full
offline check passed 411/411 Blood tests and all enabled offline controls.
`PG_BIN` was empty, so this run did not execute live PostgreSQL reference
schedules. No performance trial ran. The model tests do not establish SQL
constraint semantics, SQLSTATE behavior, live connection scheduling, storage
publication, or durability.

**Next dependency:** connect a reviewed SQL/catalog unique definition to this
opt-in owner setting, then use the M4 concurrent clients to test equal inserts
and conflicting updates against commit and abort outcomes. This slice does
not establish SQL error mapping, unique-key waits, timing, indexes, or recovery.

## Provenance

This is original BloodPG code using Blood 0.0.26 `Vec`, `Option`, and `Result`
and the merged BloodPG owner, lock, visibility, catalog, and heap APIs. The
Blood standard guide and `blood map --sig` were used to check the signatures,
including `Owner.new_with_unique_int4_column` and the shared scheduler
constructors.
No PostgreSQL implementation, pgrust code, fixtures, generated translations,
third-party packages, production data, or secrets are included.
