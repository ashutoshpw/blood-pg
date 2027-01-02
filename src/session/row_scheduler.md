# Fixed relation transaction scheduler

`row_scheduler.blood` joins the merged `shared_owner` and `row_locks` state
machines for one catalog-validated two-int4 relation. `Scheduler` is the one
state value threaded through each transition. The shared owner holds all row,
version, snapshot, write-set, and invisible insert-identity reservation state;
the lock book holds stable-row locks, optional unique-int4 reservations, and
wait requests. Session records retain typed update or insert state, its
statement context, wait kind, and exact wait token.

This is a deterministic model integration. It does not execute SQL, start
threads, model client sockets, publish WAL, perform file I/O, or establish
durability or real concurrent-connection behavior.

## Fixed descriptor and seed

`Scheduler.new` creates an unconstrained owner. The opt-in
`Scheduler.new_with_unique_int4_column` enables the owner's prepare-time
uniqueness backstop only. The separate
`Scheduler.new_with_unique_int4_waits` selects one int4 column for both that
backstop and pre-stage value-reservation waits for updates and runtime
inserts. All constructors share catalog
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
Runtime insert IDs come from an owner-issued reservation and do not extend the
seed-only `row_key`, `read`, or `update_where` mapping.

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
  before requesting its stable-row lock. An immediate grant and every woken
  grant call `Owner.recheck_after_wait` with the original statement context
  and row. The owner rechecks only that stable target. A matching update
  applies its assignment to the latest target value, preserving the other
  field. In unique-wait mode it then reserves the exact destination int4 value
  before staging. A value conflict can follow an earlier row wait; the row
  lock stays held while the statement waits on the reservation.
- `insert` stages immediately in default and prepare-only modes, preserving
  their existing owner semantics. In unique-wait mode it first obtains an
  owner-issued RowId and VersionId reservation without adding a write intent,
  then reserves the configured column/value key. A blocked insert returns that
  typed RowId with its wait token, blocker, key, and ticket. An immediate grant
  and `resume_insert` validate latest committed heads merged with the
  transaction's own writes before staging. A duplicate returns the owner's
  typed `UniqueViolation` with the existing row ID and the reserved
  owner-issued attempted row ID. The insert becomes failed and stages no row.
  `resume_insert` accepts insert tokens only; `resume` accepts update tokens
  only. A wrong-kind token leaves scheduler state unchanged.
- A stable-row wait returns the exact token, blocker, tagged lock key, and
  ticket, and emits `Event.Blocked`. In unique-wait mode the existing
  `UpdateResult.Waiting` and `Event.Blocked` carry the lock book's tagged
  `RowKey`; `row_locks.as_unique_int4_reservation` identifies a value key and
  returns its typed column and value. Once a lock is handed off,
  `Event.WakePendingRecheck` makes the wake observable. `resume` and
  `cancel_wait` require the same session and exact current token. A row wake
  rechecks the original target and predicate before it can request a value
  reservation. A value wake rechecks the target and predicate, then validates
  the proposed replacement against current committed heads plus that
  transaction's own writes before staging. Duplicate values return the
  typed owner `UniqueViolation` from `resume`; a failed transaction retains
  its stable-row lock until rollback or disconnect. A Repeatable Read version
  conflict rejects the handoff, emits
  `Event.RecheckConflict`, passes the key to the next FIFO waiter, and leaves
  the conflicting session failed until rollback or disconnect.
- Insert handoffs use the same unique reservation key and bounded FIFO queue.
  A successful `resume_insert` emits `Event.RecheckAccepted`; a duplicate
  emits `Event.RecheckRejected` and passes the key to the next waiter. For an
  insert, the event's RowId is the owner-issued attempted row identity.
  Cancellation releases the owner reservation and queue entry; the reserved
  IDs remain consumed and are never reused. Rollback and disconnect clear any
  remaining reservation with the transaction.
- `commit` prepares the write set. No-change commits clean up immediately. A
  changed write set returns the owner's exact in-memory publication token and
  retains every lock. `resolve` releases locks and emits wakes only after the
  owner reports Committed or DefinitelyNotPublished. Uncertain or mismatched
  outcomes fence the scheduler and retain the publication token and locks. On
  a scheduler constructed with a unique int4 column, the owner checks the
  merged live candidate during prepare. A duplicate returns the full typed
  owner `UniqueViolation`, fails that transaction, and creates no publication
  token. Its locks remain held until rollback or disconnect. The prepare-time
  check remains the final uniqueness backstop after any successful wait and
  staging.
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

Owner-issued xids are registered in increasing order. Stable-row identities
bind the `BookId`, fixed relation OID, and stable `RowId`; unique reservations
bind that same book and relation, the constrained column, and exact signed
int4 value. The lock book provides FIFO queues, a deterministic greatest-xid
cycle victim, and one pending recheck per waiter. Disjoint row writes stay in separate owner write sets;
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
  duplicate values. The prepare-only constructor checks the merged candidate
  at prepare time. The wait constructor reserves an update destination after
  the stable-row lock, or reserves a runtime insert's unique value before
  staging. Both retain the owner's prepare check. Runtime inserts are
  supported, but point access through the original seed-only row mapping,
  delete, DDL, indexes, a second unique column, and catalog mutation remain
  outside this slice.
- The merged row-lock book caps live transactions at 16, live keys at 512,
  and queued requests at 16. Callers may configure smaller limits. Owner
  snapshot-history, row-version, and write-set bounds remain in force.
- The owner allows one staged write intent per stable row in a transaction;
  updating that same row again fails the transaction with `StatementError`.
  Rollback discards its earlier staged writes. Writes to separate rows are
  supported within the owner write-set bound.
- An outstanding insert identity reservation consumes one write-set slot but
  is not a staged write and is invisible to scans. The owner rejects prepare,
  another statement, or another write until that exact reservation is staged
  or released.
- Scheduler calls are deterministic value transitions. They report waits and
  wakes; they do not block or schedule threads.
- Serializable is unsupported. Isolation behavior is limited to the explicit
  Read Committed and Repeatable Read snapshot/recheck paths described above.
- The unique-column option is not wired to SQL DDL or the SQL adapter. It makes
  no SQLSTATE, PostgreSQL conformance, WAL publication, crash recovery,
  durability, performance, or production database claim.
- Unique value reservations cover proposed destination values. An update does
  not reserve its old value while moving away from it. A concurrent update
  that tries to reuse that old value can therefore fail against the currently
  committed head before the first update commits, even when the first update
  later releases the value. Old-value release waits and their PostgreSQL
  timing are outside this slice.

## Focused checks

Run with the pinned Blood 0.0.26 toolchain:

```sh
/home/ashutosh/.blood/blood test src/session/row_scheduler_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood test src/session/row_scheduler_tests.blood src/session/shared_owner_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood test --release src/session/row_scheduler_tests.blood src/session/shared_owner_tests.blood --show-output
/home/ashutosh/.blood/blood check
/home/ashutosh/.blood/blood map --in src/session/row_scheduler.blood --sig --all
/home/ashutosh/.blood/blood map --in src/session/shared_owner.blood --sig --all
PG_BIN= BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 scripts/check
git diff --check
```

The focused suite checks descriptor and seed validation; prepare-only and
wait-enabled unique modes for both columns; default duplicate preservation;
atomic duplicate-seed rejection and valid retry; destination reservation
waits, immediate violations, commit, rollback, definite nonpublication, and
disconnect outcomes; latest-target recheck, including a row wait that becomes
a value wait; disjoint progress; full owner violation fields;
failed-transaction state; no conflict publication token/order consumption;
lock retention until rollback or disconnect; waiter wake and predicate
recheck; and the uncertain publication fence. It also checks unsupported
isolation;
Read Uncommitted aliasing; disjoint commits; field preservation; no dirty
reads; exact blocker, key, ticket, and wake tokens; commit and rollback
predicate rechecks; Repeatable Read conflict failure; failed-state blocking;
FIFO handoff after a Repeatable Read conflict; repeat-write failure and atomic
rollback; deadlock victim cleanup in mixed row/value cycles; queued and pending
cancellation and disconnect; stale and cross-session tokens; lock and wait
queue capacity atomicity; active-session capacity;
no-match lock avoidance; terminal cleanup; and fencing on uncertain or
mismatched publication outcomes. Runtime insert cases cover owner-issued IDs
and invisible queued rows; equal insert values on both columns; commit,
rollback, definite nonpublication, and disconnect handoff; own-write and
immediate conflicts; mixed insert/update waits; disjoint progress; canceled,
stale, wrong-session, and wrong-kind tokens; queue-capacity atomicity; and
uncertain-fence retention. Fresh scans check committed rows rather than
point-reading runtime insert IDs. `tests/pg_multisession` remains a separate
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
and conflicting updates against commit and abort outcomes. The wait constructor
is still a deterministic state transition and does not provide a runtime wait
or PostgreSQL SQLSTATE behavior. Old-value release waits, SQL error mapping,
indexes, and active-session storage recovery remain separate work.

### Destination unique-value wait mode on 2027-01-02

This slice starts from verified main `49c099f95e422a0303d6111a00b64c342b05297a`
on branch `feat/unique-update-waits`. `Scheduler.new` remains unconstrained;
`Scheduler.new_with_unique_int4_column` retains its prepare-only behavior. The
new `Scheduler.new_with_unique_int4_waits` opts into both the existing owner
prepare backstop and exact destination-value reservation in the shared lock
book. Existing `UpdateResult` and `Event` enum shapes remain unchanged: the
shared book's tagged `RowKey` and `as_unique_int4_reservation` accessor expose
the wait target.

The focused normal and release runs each passed 51/51 row-scheduler and
shared-owner tests. The tests cover value waits on both columns; a committed
holder followed by typed `UniqueViolation` at resume; rollback,
DefinitelyNotPublished, and disconnect handoff with only the waiter change
visible; immediate conflicts; disjoint values progressing while a holder is
open; row-to-value wait transition and latest-target recheck; stale and
cancelled tokens; live-key and wait-queue capacity atomicity; a mixed row/value
deadlock; uncertain-publication fencing; and lock cleanup. The shared-owner
check reads latest committed heads merged with the transaction's existing
writes and does not stage the replacement.

On Linux x86-64 with Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`),
these commands passed:

```sh
BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood test src/session/row_scheduler_tests.blood src/session/shared_owner_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood test --release src/session/row_scheduler_tests.blood src/session/shared_owner_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood check
/home/ashutosh/.blood/blood map --in src/session/row_scheduler.blood --sig --all
/home/ashutosh/.blood/blood map --in src/session/shared_owner.blood --sig --all
PG_BIN= BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 scripts/check
git diff --check
```

The repository check passed 427/427 Blood tests, 44 offline oracle checks,
30 offline multi-session checks, enabled Linux storage, process and recovery
controls, and 31 benchmark contract checks. `PG_BIN` was empty, so this run
did not execute live PostgreSQL schedules. The benchmark checks validated
contracts only; no performance trial ran. These results establish neither
live BloodPG connections nor SQL constraint timing, SQLSTATE mapping, storage
publication, crash recovery with active sessions, or durability.

**Next dependency:** connect a reviewed catalog constraint to this opt-in
constructor and add two-client BloodPG/reference schedules. A transaction
reserves its destination value, but does not reserve the old value that its
update releases; the resulting old-value reuse race and its timing remain
outside this slice.

### Runtime unique INSERT waits on 2027-01-02

This slice starts from verified main `db680a3ffee407763a6d834379b2368a2e9f4c65`
and adds runtime `Scheduler.insert` and typed `Scheduler.resume_insert` to the
opt-in unique-wait mode. The default scheduler and prepare-only unique mode
retain their insert behavior. The owner issues RowId and VersionId values in
an invisible reservation that consumes one write-set slot but adds no write
intent. Immediate grants and FIFO handoffs validate latest committed heads
merged with the transaction's writes before staging. A duplicate releases the
reservation, marks the session failed, and leaves no staged insert. Rollback,
definite nonpublication, disconnect, cancellation, and deadlock cleanup clear
reservations while never reusing issued IDs.

The focused normal and release suites each passed 62/62 combined scheduler
and shared-owner tests. They cover the seed `(1,10),(2,20)`, equal insert
values on either column, commit conflict with typed `UniqueViolation`, abort
handoffs that stage and commit only the waiter, fresh scans, own-write and
immediate conflicts, shared INSERT/UPDATE reservations, disjoint progress,
typed token rejection, cancellation, queue-capacity atomicity, and uncertain
publication fencing. A mixed deadlock trace has A reserve destination 99 and
wait on row 2, while B holds row 2 and closes the cycle with an INSERT of 99.
B is selected as victim, its staged row-2 update and reserved insert are
aborted, and A is woken to recheck and commit. A fresh scan contains only A's
updates, with no victim insert or victim write; the final lock, wait, and
session counts are zero. `blood guide std`,
`blood map --in src/session --sig --all`, and `git diff --check` passed.

On Linux x86-64 with Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`)
and PostgreSQL 18.6, the full command below exited 0. It passed 438/438 Blood
tests, all five PostgreSQL multi-session schedules, and all four PostgreSQL
unique-conflict cases, along with the enabled offline, process, Linux, client,
and benchmark-contract checks:

```sh
BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

The PostgreSQL reference confirmed equal INSERT commit returns `23505` and
equal INSERT rollback allows the waiter to insert. Those reference schedules
and the rest of `scripts/check` do not run this scheduler through live SQL or
durable storage. This change remains an in-memory deterministic transition
model; it makes no SQLSTATE, live scheduling, persistence, crash-recovery, or
durability claim.

**Next dependency:** connect the reviewed catalog unique definition to this
opt-in constructor and wire scheduler insert/resume into the concurrent SQL
path. Point access through the original seed-only row mapping, DDL, persisted
index state, old-value update reuse, and benchmark work remain separate.

## Provenance

This is original BloodPG code using Blood 0.0.26 `Vec`, `Option`, and `Result`
and the merged BloodPG owner, lock, visibility, catalog, and heap APIs. The
Blood standard guide and `blood map --sig` were used to check the signatures,
including `Owner.reserve_insert`, `Owner.stage_reserved_insert`,
`Scheduler.insert`, `Scheduler.resume_insert`, and the existing shared
constructors. No PostgreSQL implementation, pgrust code, fixtures, generated
translations, third-party packages, production data, or secrets are included.
