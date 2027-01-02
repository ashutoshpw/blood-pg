# Bounded in-memory shared row owner

shared_owner.blood is an original pure Blood model for two or more active
sessions sharing one fixed int4 relation. A single authoritative Owner value
holds the committed row-version list, the merged visibility.Book, session
snapshots, and each active session's write set. A session handle contains only
its book lifetime and runtime XID; callers cannot submit a copied database or
write set at commit.

## Row identity and visibility

Owner.new requires a nonzero visibility.BookId, one user relation OID at
least storage.int4_catalog.MIN_RELATION_OID, and a visibility history
capacity accepted by visibility.Book.new. Synthetic seed rows are inserted
and committed through the same low-level API as later writes.

Owner.new keeps the original unconstrained behavior, including duplicate
values in either field. Callers may opt into one fixed int4 column with
Owner.new_with_unique_int4_column and storage.int4_heap.Column.First or
Second. This definition belongs to the owner lifetime and cannot be changed
after construction. There is no multi-column or nullable-key behavior in this
model.

RowId and VersionId are separate checked monotone u64 counters scoped to the
BookId lifetime. Both start at 1, reserve u64::MAX as the exhausted next-ID
sentinel, and include BookId in their public values. Rollback may leave gaps;
neither identity is reused. Updating a row retains its RowId and allocates a
new VersionId. The IDs do not come from row values, keys, or heap positions.

SessionHandle and PublicationToken use `priv` fields and expose read-only
getters. Blood permits package-level reads of `priv` fields, but restricts
struct construction, updates, and destructuring to the defining namespace.
Thus callers in another namespace cannot forge either value, while package
code can still read fields directly; the getters are the supported API. Owner
state and its write/version records are also `priv`, so mutation and struct
construction stay inside the owner namespace.

Legacy Owner.begin captures and retains one visibility.Snapshot, preserving
the original API and behavior. Owner.begin_with_isolation starts an explicit
ReadCommitted or RepeatableRead session without capturing a snapshot.
Owner.begin_statement installs the selected snapshot in the transaction
record and returns a private StatementContext bound to the book, xid, and a
checked monotone statement serial. Existing read, scan, insert, update, and
delete methods keep their signatures and use the selected snapshot in that
record. Explicit-isolation sessions must begin a statement before those data
operations; legacy sessions continue to use their begin-time snapshot.

For the scheduler's unique-wait insert path, `Owner.reserve_insert` issues a
typed `InsertReservation` with stable RowId and VersionId values bound to one
book, xid, and statement. It consumes one bounded write-set slot but adds no
write intent, so scans do not show the reserved row. IDs stay consumed after
release or rollback. The ordinary `Owner.insert` API and its behavior remain
available for the default and prepare-only paths.

ReadCommitted captures a new snapshot at each begin_statement. Reads in that
statement continue using that one snapshot. RepeatableRead captures its
transaction snapshot at the first begin_statement, then reuses it. A later
statement context invalidates an earlier context for rechecks. Owner.read and
Owner.scan use visibility.tuple_visible for committed versions, then apply the
owner's private write set for read-your-writes. A session can stage at most one
non-no-op operation per RowId. Repeating a write to the same target returns
WriteAlreadyStaged. A same-value update adds no intent and does not create a
version or publication order.

Owner.scan sorts the collected committed and private RowIds by their monotone
allocation values before reading them. It does not walk counter gaps left by
rollback or deletion.

The future lock contract is (BookId, relation_oid, RowId). A lock holder is
the RuntimeXid in a SessionHandle from that book. VersionId is used to
validate a write base after a future wait; it is not part of the lock target,
so an update keeps the same logical row lock.

## Statement and wake recheck

Owner.recheck_after_wait validates that its observed VisibleRow was visible in
the current statement snapshot before inspecting the current head. This
prevents the wake path from discovering a row absent from the statement's
original view. For ReadCommitted it returns only that target's latest committed
head, or None if the row was deleted. It does not refresh the statement
snapshot, so reads of other rows stay at the original statement horizon. The
executor must evaluate the target predicate against RecheckedRow.visible.

For RepeatableRead, a changed or deleted latest head returns WriteConflict,
including when the lock was granted immediately. This prototype error still
needs SQL-layer mapping to SQLSTATE 40001. update_rechecked and delete_rechecked
validate that the RecheckedRow belongs to the current session and statement,
and that its VersionId is still the authoritative head before staging. Their
private write intents retain the expected version, and Owner.prepare performs
its existing final current-head version check.

The scheduler owns the lock token, original target association, and predicate.
It calls the recheck only after acquiring the matching lock, evaluates the
predicate, and passes the result to row_locks.finish_wake_recheck. A matching
result must be accepted before staging; a nonmatching or deleted target stages
no write and allows the lock queue to hand off. This module does not own or
validate the lock queue.

## Preflight and publication token

Owner.prepare first checks the complete write set against current committed
heads. Any stale base returns a typed WriteConflict before a candidate is
installed. If every base matches, it applies the intents to a detached copy of
the latest owner versions, preserving disjoint commits made after the session
captured its snapshot. For an owner with a unique int4 definition, prepare
then checks every live head in that complete merged candidate. It reads the
candidate's current RowVersion records directly, so an old reader snapshot,
seed-time lookup, or heap position cannot decide the result. Closed historical
versions do not participate. The comparison walks at most
storage.int4_heap.MAX_ROWS live rows after the existing version and row bounds
have passed, with at most MAX_ROWS * (MAX_ROWS - 1) / 2 pair comparisons.

A duplicate returns UniqueViolation with the column, int4 value, and both
typed RowIds. The owner value is unchanged: no publication token or pending
candidate is installed, and the publication order and generation do not
advance. The transaction remains active and can roll back. This check is a
prepare/publication safety invariant only; it does not wait, recheck after a
scheduler wake, or establish SQL constraint timing or SQLSTATE behavior.

`Owner.validate_unique_update_candidate` is a read-only check for the
separate scheduler wait path. It requires the owner's configured unique
column and an owner-issued `RecheckedRow`, verifies that target is still the
current head, validates this transaction's other write bases, and checks the
proposed replacement against latest committed heads merged with the
transaction's existing writes. It returns a typed `UniqueViolation` without
staging the replacement or changing owner counters, versions, snapshots, or
publication order. `Owner.update_rechecked` still stages the write, and
`Owner.prepare` still checks the complete candidate. The owner method does not
acquire a lock or wait for another transaction; the scheduler owns that
ordering. An unconstrained owner returns `UniqueConstraintNotConfigured`.

`Owner.stage_reserved_insert` validates the exact owner-issued reservation and
the transaction's existing write bases, then checks the proposed value against
latest committed heads merged with the transaction's own writes. It installs
the insert intent only after that check succeeds. A duplicate returns the
existing typed `UniqueViolation` using the reserved RowId as the attempted
row's identity and leaves the reservation intact for scheduler cleanup.
`Owner.release_insert_reservation` removes that exact un-staged slot without
reusing its IDs. New statements, other writes, and prepare return
`OutstandingInsertReservations` while a reservation remains, preventing an
unresolved identity from being silently committed or bypassed. `Owner.prepare`
continues to check the complete merged candidate after all reservations have
been staged or released.

A changed candidate enters pending state and returns a model
PublicationToken bound to BookId, RuntimeXid, owner generation, and logical
PublicationOrder. No row or visibility status changes until
Owner.resolve(..., Committed) receives that exact token. A mismatched token
or uncertain outcome fences the owner. DefinitelyNotPublished aborts the
transaction and discards the candidate. A no-op/read-only finish calls
visibility.finish_unchanged and has no token.

`Owner.pending_candidate(owner, token)` is a read-only export for the exact
current pending token. It returns a detached `PendingCandidate` containing the
candidate's current live rows and the corresponding committed baseline. Each
list is sorted by monotone RowId allocation order; row values and SQL keys do
not determine order. The image carries the fixed relation OID and exact token,
and exposes no internal row-version records. A mismatched token, stale token,
missing pending state, or fenced owner returns an error without changing the
owner. Repeated exports remain valid until the caller resolves the exact token.

While a token is pending, the owner refuses new transaction snapshots, new
statements for every isolation level, writes, prepares, and rollbacks. Existing
statement contexts can still read the old committed versions. Legacy and
RepeatableRead sessions must wait to begin another statement even though they
would reuse their retained snapshot. ReadCommitted also waits until publication
resolves before capturing a fresh statement snapshot. This slice models no
int4_delta output, WAL fields, file publication, durable receipt, recovery, or
SQL response eligibility.

## Bounds and limits

- One fixed relation, with storage.int4_heap.Row values and no catalog DDL.
- At most MAX_WRITE_SET (64) staged operations and outstanding insert
  reservations combined per session.
- At most MAX_VERSION_HISTORY (4,096) retained row versions per owner.
- The live row count cannot exceed storage.int4_heap.MAX_ROWS (506).
- The visibility book retains status entries up to its configured capacity,
  at most 1,024; this owner does not prune status history or vacuum versions.
- Legacy Owner.begin sessions retain their begin-time snapshot. Explicit
  ReadCommitted and RepeatableRead sessions model statement and transaction
  snapshot selection respectively. This bounded owner does not claim general
  PostgreSQL isolation conformance or SQL predicate semantics.
- Write-set, visibility-history, live-row, retained-version, and u64
  counter-sentinel bounds have tests. RowCapacity is checked at 506 live rows;
  VersionCapacity is checked at 4,096 retained versions. Insert reservations
  are bounded by the same per-session write-set limit and are not included in
  visible-row scans until staged.
- Lock queues, actual waits and wake scheduling, cancellation, disconnect,
  deadlock handling, SQL predicate evaluation and SQLSTATE mapping, catalog
  changes, durable index state, disk persistence, restart, and stable identity
  reconstruction after reopen are deferred. The opt-in uniqueness check is
  limited to this in-memory fixed-relation owner and does not close M4 step 3.

## Verification

Run from the repository root with the pinned Blood 0.0.26 toolchain:

~~~sh
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test src/session/shared_owner_tests.blood src/session/shared_owner_internal_tests.blood src/session/shared_owner_snapshot_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release src/session/shared_owner_tests.blood src/session/shared_owner_internal_tests.blood src/session/shared_owner_snapshot_tests.blood --show-output
"$HOME/.blood/blood" map --in src/session --sig --all
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check
git diff --check
~~~

The focused tests cover reverse commit order with disjoint inserts and updates,
RowId-ordered scans after reverse commits and with private overlays, same-row
conflict with an unrelated write in the same set, legacy retained snapshots,
explicit ReadCommitted statement refresh and RepeatableRead retention from its
first data statement, target-only current-head recheck, changed and deleted
targets, rows absent from the statement snapshot, stale and foreign statement
contexts, private write visibility, rollback, pending snapshot gating for every
isolation level, preservation of existing reader snapshots during pending
publication, stale and mismatched publication tokens, uncertain and definite
nonpublication, no-op publication order, visibility, write-set, live-row,
retained-version, and counter-sentinel bounds. The generation boundary case
checks committed, definitely-not-published, and uncertain resolution after
retained readers are blocked from taking the generation reserved for resolve.
Capacity failures are followed by reads and rollback checks that preserve
prior state. New unique-owner cases cover each int4 column, duplicate inserts,
signed extrema, default-constructor duplicate controls, overlapping distinct
row updates whose peer commits or definitely does not publish, and equal-value
inserts staged by independently begun transactions before either prepare. The
equal-insert cases resolve the higher RowId first for both columns and cover
commit, definite nonpublication, and explicit rollback. They check exact
column/value/RowId errors, full owner preservation after duplicate failure,
fresh-observer winner rows, rollback, publication-order reuse, update and
delete key reuse while historical versions remain, and uncertain fencing.
The read-only candidate-validation case stages a private update, observes a
later peer commit through the current owner heads, and detects both that new
committed value and the session's own staged value without mutating the owner.
Insert-reservation tests check invisible owner-issued IDs, write-slot and
statement blocking while a reservation is outstanding, latest-head conflicts
through an older Read Committed statement, own-write conflicts on both columns,
and fresh scans after release and rollback.

## Provenance and evidence

The owner and tests are original BloodPG code using the merged
bloodpg.session.visibility and storage.int4_heap APIs plus the pinned Blood
standard Vec, Option, and Result types. blood guide std and
blood map were used to verify the standard signatures and owner API. No
PostgreSQL or pgrust code, fixtures, tests, generated translations, external
data, or pending-branch imports were used.

Environment: Linux x86-64, Blood 0.0.26 (#9278c48e, store vintage #33f2e756).

- blood check passed from the repository root.
- At the pre-uniqueness owner revision, the uncached focused normal and release
  runs each passed 22/22 public
  shared-owner tests, including 11 snapshot/recheck tests, and 2/2 internal
  counter and pending-generation tests.
- The original session-owner `blood map --in src/session --sig --all` passed
  and included the shared-owner
  API, including the additive isolation and recheck signatures; legacy public
  method signatures remain unchanged.
- The unique int4 constructor is additive. `Owner.new` remains unconstrained;
  the owner check reads the detached prepare candidate and reports typed
  RowIds.
- At this implementation revision, the focused normal and release commands
  above each passed 31/31 tests, including the equal-insert schedules for both
  columns and all three peer outcomes.
  `blood check` passed, and
  `blood map src/session/shared_owner.blood --sig --all` confirmed the
  additive constructor and preserved legacy signature.
- The following repository gate exited 0 with PostgreSQL reference checks
  disabled:

  ~~~sh
  PG_BIN= BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 scripts/check
  ~~~

  It passed
  407/407 Blood tests, 44 offline oracle checks, 30 multi-session checks, the
  Linux socket, file, publication, repair, interruption, recovery, and
  capacity controls, and 31 benchmark contract checks. These are local Linux
  checks, not live PostgreSQL or durability evidence.
- At the original shared-owner integration revision, the uncached repository
  scripts/check passed 274 Blood tests, 44 offline
  oracle regressions, 19 PostgreSQL multi-session offline controls, 13
  transaction comparator checks, 31 benchmark contract tests, and the
  configured Linux lock, I/O, publication, repair, socket, interruption, and
  restart checks.
- git diff --check passed.
- Disposable source probes in a sibling namespace confirmed that direct
  construction of PublicationToken and SessionHandle is rejected with
  `privacy_violation`, and direct mutation of Owner.generation is rejected
  with `sealed_field_write`. A positive probe using real owner-issued values
  confirmed package-level direct field reads still compile, matching the Blood
  visibility rule above. Both probes were removed.

The repository check ran without PG_BIN. Its offline oracle checks do not
count as live PostgreSQL comparisons. Host lock, file, and process-interruption
checks do not establish filesystem or hardware durability.
