# Concurrent session adapter

`concurrent_session.blood` is a deterministic SQL adapter for two named peers
that share one `row_scheduler.Scheduler`. It is pure dispatch code. It does not
own a socket, a process loop, a filesystem, or a publication service.

## Fixed scope

The constructor accepts one descriptor and one initial row list. It builds the
SQL binding, seeds it once, and takes the scheduler returned by that seed as the
only live scheduler. The binding remains available for immutable SQL-to-row
plans and result projection. Every later scheduler operation stores its
returned successor in `Shared`; it never restores the scheduler saved inside
the seed binding.

The focused replay uses schema `bloodpg_multisession`, relation
`items(id int4, value int4)`, relation OID `16400`, heap page `1`, and rows
`(1,10)` and `(2,200)`. The schema and schedule SQL follow the repository's
PostgreSQL 18.6 reference in `tests/pg_multisession/README.md`. The descriptor
matches `concurrent_binding_tests.blood`.

## API

- `Shared.new(...)` creates one shared scheduler and both connected peer records.
- `Shared.step(state, session, query)` parses, binds, and performs one SQL step.
  A reply is a complete backend byte sequence using the existing wire encoders.
  A row-lock wait or changed commit returns a token and no bytes.
- `Shared.resume(state, session, token)` resumes only the correlated waiting
  statement and runs the scheduler's predicate recheck. If deadlock cleanup has
  already selected that pending statement's transaction as victim, resuming the
  same token delivers its first SQL error (`40P01`) and clears the peer pending
  marker. A wrong or replayed token remains a typed adapter error.
- `Shared.cancel_wait(...)` is a deterministic control operation with no SQL
  response. The adapter returns a typed refusal from `cancellation_response()`
  because this scope has no PostgreSQL cancellation reply frame.
- `Shared.disconnect(...)` marks one peer gone and asks the scheduler to clean
  up its transaction. While any publication is pending it retains both sides'
  scheduler state; resolution or a later cleanup transition decides ownership.
- `Shared.observe`, `Shared.session_status`, and `Shared.session_xid` expose
  read-only scheduler and peer observations for tests.

The SQL subset supports `BEGIN` at Read Uncommitted, Read Committed, or
Repeatable Read, `COMMIT`, `ROLLBACK`, one-column key equality reads, one-column
second/value equality reads without `ORDER BY`, ordered two-column scans, and
the bound conditional int4 `UPDATE` forms. Read Uncommitted uses the scheduler's
Read Committed visibility policy. A Repeatable Read write
conflict returns `40001` and ReadyForQuery `E`. A deadlock victim's first SQL
error returns `40P01` and ReadyForQuery `E`, whether the victim is the current
request or an earlier waiter resumed by its exact token. The scheduler has
already discarded the victim's write set and released its locks; the adapter
retains the failed transaction state until rollback. A later statement in that
failed block returns `25P02`; `COMMIT` in the failed block performs rollback and
emits the `ROLLBACK` tag with ReadyForQuery `I`. Supported statements are
rejected before binding when the block has failed, including missing-key
`SELECT` and `UPDATE` forms.

Unsupported SQL or a binding refusal returns a typed adapter error. This
bounded layer does not encode those cases as SQL ErrorResponse frames or mark
the transaction failed for them.

If an implicit statement has already opened a transaction when a scheduler or
result-encoding error occurs, the adapter attempts rollback and clears the peer
handle before returning the typed error. Focused resource controls cover lock
table and active-transaction capacity refusals. The two-peer fixture cannot
fill a positive wait queue with multiple waiters, so it does not claim direct
queue-capacity coverage.

For second/value equality, the adapter passes the current scheduler to
`indexed_read.read_equal` exactly once. It stores that transition's scheduler
and events before handling its result. The indexed read builds its lookup from
the rows in that one statement scan, so private writes participate and a
Repeatable Read no-match can establish the first transaction snapshot. Results
preserve scan order and duplicate rows. Any `ORDER BY` on this form is refused
as a typed binding error before an implicit transaction begins.

## Publication boundary

A changed explicit `COMMIT` and a changed implicit `UPDATE` return
`PendingPublication` without a success response. The deferred response retains
the original peer and command tag, so an implicit update resolves to `UPDATE n`
and not `COMMIT`.

`consume_publication_resolution` is private to this namespace. The focused
tests explicitly call `Scheduler.resolve` with a simulated outcome and pass
that exact transition to the consumer. `Committed` releases the saved response;
`DefinitelyNotPublished` returns a typed `PublicationAborted` with no success
bytes; `Uncertain` preserves the scheduler fence and returns a typed error.
There is no public resolver shortcut and no durable or live publication claim.
This consumer is the common transition handoff that a future certified
publisher in the same namespace can use.

## Focused evidence

`concurrent_session_tests.blood` uses one seeded `Shared` value to replay the
five reference schedules in order. It sends all six fixture reset pairs as
twelve SQL `UPDATE` statements through the same adapter. The tests check:

- disjoint writes while the other transaction remains open;
- exact blocked token, waiter/blocker xids, wake, and predicate-recheck events
  after holder commit and rollback;
- no dirty reads at Read Uncommitted and Read Committed, and retained
  Repeatable Read snapshots with `40001`, failed-block `25P02`, and rollback;
- both deadlock victim orderings, first `40P01`, failed-block `25P02`, exact
  token rejection and replay, victim rollback, survivor predicate recheck,
  publication resolution, aborted-write exclusion, and final lock cleanup;
- sourced relation descriptors, row values, command tags, and `I`, `T`, and `E`
  ReadyForQuery bytes;
- second-column equality through `Shared.step`: exact zero, one, and multiple
  row replies, repeated projected values, both configured projections, int4
  extrema, private updates and rollback, Read Committed refresh, and a
  Repeatable Read snapshot retained after its initial no-match;
- explicit refusal of ordering on the second-column equality form and the
  unchanged first-key no-match response;
- withheld implicit-update and explicit-commit replies until simulated
  resolution, including explicit abort, uncertainty, token mismatch, publisher
  disconnect, wait cancellation, stale tokens, and disconnect cleanup.

Run the focused checks from the repository root:

```sh
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test src/session/concurrent_session_tests.blood
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release src/session/concurrent_session_tests.blood
```

## Local run record

On 2026-12-31 with Blood 0.0.26, the focused test file passed 6/6 cases in
default and release builds. The uncached default and release suites each passed
341/341 Blood tests. The full `scripts/check` run with
`PG_BIN=/tmp/bpg-ref/pg/bin` passed, including 19 multi-session offline
controls, 3 lifecycle controls, and all 5 live PostgreSQL 18.6 reference
schedules. Those five live schedules exercised only PostgreSQL; the shared
Blood adapter evidence above is in-memory simulation.

The signature inventory was checked with `blood guide std` and
`blood map src/session/concurrent_session.blood
src/session/concurrent_session_tests.blood`. The `indexed_read.read_equal`
signature was checked with `blood map --sig`; `blood check` passed after the
adapter and tests were added.

## Second-column equality extension on 2027-01-02

On Linux 5.15.0-198-generic x86-64 with Python 3.14.5 and Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`), the focused binding suite passed
13/13 and the focused shared-session suite passed 12/12 in both normal and
release builds. `blood check` and the `blood map --sig` signature inventory
passed. The wire cases call `Shared.step` and compare complete sourced
RowDescription, DataRow, CommandComplete, and ReadyForQuery byte sequences.
The new form uses the one-scan indexed read from merged #179; it does not
change parser or wire code.

The full gate
`PG_BIN= BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 scripts/check`
exited 0. It passed 400/400 Blood tests, 12 oracle fixtures, 3 extended
exchanges, 20 transaction response checks, 44 protocol regressions, 28
multi-session offline checks, and the Linux/process checks. `PG_BIN` was empty,
so this run did not execute live PostgreSQL schedules. The local scheduler and
wire tests exercise only the deterministic in-memory adapter.

The result is limited to this in-memory fixed-relation scheduler adapter. It
does not establish the live socket path, PostgreSQL execution of the new form,
persistent index maintenance, or performance.

These are deterministic in-memory adapter tests. PostgreSQL reference results,
transport behavior, certified publication, filesystem durability, crash
recovery, and live concurrency remain separate evidence gates.

## Provenance

The implementation is original Blood code. No external engine code, generated
translations, or third-party fixtures are used. The fixture and SQL schedule
come from the repository's M4 plan and `tests/pg_multisession/README.md`; the
descriptor values match the existing `concurrent_binding_tests.blood` fixture.

## Named unique UPDATE adapter on 2027-01-02

`Shared.new_with_unique_int4_waits(...)` accepts one
`UniqueInt4ConstraintConfig` and delegates validation, scheduler creation, and
seeding to the merged #193 `Binding.new_with_unique_int4_waits(...)` path. Both
constructors share the same one-time seed handoff. `Shared.new(...)` continues
to use the unconstrained binding, so repeated values remain legal there.

The existing parsed UPDATE path recognizes a scheduler
`Owner.UniqueViolation` only when its typed int4 column matches the validated
constraint metadata retained by `SeededBinding`. It uses that metadata's
constraint name with the #192 wire `UniqueViolation` encoder, which emits the
stable SQLSTATE `23505` error fields and constraint-name field. Other scheduler
errors and nonmatching owner errors stay typed adapter errors. An explicit
statement returns the first conflict with ReadyForQuery `E`; the next supported
statement returns `25P02`, and failed `COMMIT` performs rollback with the
`ROLLBACK` tag and ReadyForQuery `I`. An implicit UPDATE rolls back and returns
the named `23505` with ReadyForQuery `I`.

Waiting UPDATEs retain their exact peer token. If a row-lock wake rechecks and
then blocks on a unique-value reservation, `Shared.resume` stores the new token
and carries forward whether the original statement was implicit. The old token
is rejected, retryable not-ready errors retain the current token, and a
terminal unique violation clears the peer pending marker. No reply is returned
while waiting or while an implicit successful update awaits simulated
publication.

The focused tests use `unique_items(id, value)` with the named constraint
`unique_items_value_key`. They check an immediate conflict, a blocked conflict
after the holder commits, a successful blocked update after holder rollback,
and a row-wait to value-wait token replacement. They compare the full literal
`23505` frame and ReadyForQuery status, require `25P02` and failed-COMMIT
cleanup, and verify fresh observer rows plus empty locks and pending state
after terminal completion. A separate `Shared.new` schedule confirms duplicate
update values remain allowed.

On Linux x86-64 with Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`),
`BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood test
src/session/concurrent_session_tests.blood` and the same command with
`--release` each passed 18/18. `blood guide std` and
`blood map src/session/concurrent_session.blood --sig --kind fn --limit 100`
verified the standard-library reference and the constructor signature. The
full command
`PG_BIN=/tmp/bpg-ref/pg/bin BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 scripts/check`
exited 0. It passed 449/449 Blood tests, the five PostgreSQL multi-session
schedules, and the four PostgreSQL unique reference schedules. The PostgreSQL
cases are reference evidence only; the new `Shared` schedules are deterministic
in-memory adapter evidence.

## Limits and next dependencies

This remains a pure in-memory, fixed-relation adapter with two named peers. The
option covers one named unique int4 column on the supplied descriptor. It does
not add SQL DDL, persistent catalog metadata, INSERT binding, a new parser form,
socket routing, durable index maintenance, or restart/recovery semantics. The
simulated publication path in these tests is not certified storage publication
or a power-loss guarantee.

The next dependency is transport routing that sends both clients through the
same `Shared` scheduler and resolves deferred writes through the reviewed
certified publication handoff. Persistent constraint definitions and
durability still require their own catalog, index, recovery, and live-process
evidence before these in-memory results can support a database-level claim.
