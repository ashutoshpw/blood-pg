# M4 row scheduler acceptance schedules

## Scope and provenance

These original BloodPG tests exercise the scheduler merged in
`b7035f46ec6121ab7268e3c588b06c6d2b9ff241`. They use only public
`Scheduler` transitions and observations. All row identities and wait
tokens come from the scheduler.

This is deterministic in-memory model evidence. The operations line up with
the fixed order and values of the PostgreSQL 18.6 reference schedules, but
there is no SQL parser, SQL executor, client connection, OS wait, WAL write,
recovery, or SQLSTATE mapping here. PostgreSQL's five schedules remain
reference-only evidence. A green run here establishes only behavior of this
bounded scheduler model.

The fixture matches the reference relation's name and two `int4` columns:
`items(id,value)`, seeded with `(1,10)` and `(2,200)`. The model uses synthetic
relation OID `16400` and heap page ID `1`. It does not encode the reference
schema `bloodpg_multisession` or enforce its primary-key constraint; those
belong to the PostgreSQL oracle. `RowId`s and wait keys come from the actual
scheduler. Fixture reads check the seeded rows through the public scheduler.

The model seed consumes owner runtime XID 1. In the deadlock schedule the
three active sessions then receive actual owner-issued XIDs 2, 3, and 4. Every
positive blocker assertion checks one actual `WaitToken`, its opaque row key,
its waiter and blocker identities, and its exact ticket against the public
wait-edge observation.

## Fixed reference schedules

1. **Disjoint-row control.** A begins Read Committed and stages
   `UPDATE items SET value = 11 WHERE id = 1`. Only after A's update, B begins
   Read Committed and stages `UPDATE items SET value = 201 WHERE id = 2`. B
   commits while A remains open. An observer sees `(1,10),(2,201)`; A then
   rolls back and the final state is `(1,10),(2,201)`. The predicates are
   ID-only, matching the reference operations and begin order.
2. **Predicate recheck after commit.** A stages row 1 to 11 with `id=1`.
   B begins a conditional update matching `(id=1,value=10)` and gets an exact
   wait edge to A. A's commit remains pending and does not wake B until
   explicit `.Committed` resolution. B resumes with `.NoMatch`; final row 1
   is 11.
3. **Predicate recheck after rollback.** A stages row 1 to 11 with `id=1`.
   B waits on `(id=1,value=10)`. A rolls back and wakes B. B rechecks, stages
   20, commits, and leaves row 1 at 20.
4. **No dirty reads.** Run the same held update with requested
   `ReadUncommitted` (value 77) and `ReadCommitted` (value 88). B reads 10
   before A resolves its commit and reads the new value on its next statement.
   Each writer and reader reaches a typed terminal result.
5. **Repeatable Read conflict.** A begins Repeatable Read and reads 10. B
   commits 11. A reads 10 again, then receives the typed
   `TransactionFailed(SerializationConflict)` outcome on its update. A rolls
   back; final row 1 is 11.

A separate model extension begins A then B, stages the same ID-only
predicates on disjoint rows, and commits in reverse begin order. B commits row
2 first while A remains open; A then commits row 1. The final rows are
`(1,11),(2,201)`, which checks that the later publication does not overwrite
the earlier disjoint commit. This extends the PostgreSQL reference disjoint
schedule, where A rolls back.

## Additional owner and scheduler cases

- **Distinct predicates in FIFO order:** A stages row 1 from 10 to 11. B
  queues first with `id=1 AND value=10`; C queues behind B with `id=1`. After
  A commits, B wakes first and rechecks to `NoMatch`. B's rejection hands the
  row to C, which wakes, rechecks, stages value 30, and commits. The test
  checks each wait's token, row key, waiter, blocker, and ticket, the strict
  wake order, exact recheck outcomes, final rows, and clean terminal state.
- **Atomic multi-row rollback:** A stages updates to both rows. B queues on
  row 1, while an observer still sees the original pair. A rolls back. B
  rechecks and stages an update, then B also rolls back. Final state remains
  `(1,10),(2,200)`; neither transaction publishes a change.
- **Queued and pending cancellation:** A holds row 1 while B, C, and D queue
  in FIFO order. Cancel B while queued; assert the exact updated edges and
  tickets for C and D. Roll A back, cancel C after its wake becomes pending,
  and require D's handoff. Resuming the cancelled B or C token returns the
  typed stale-token error without changing the scheduler. D resumes and rolls
  back. Counts return to zero.
- **Disconnect:** A holds row 1 while B, C, and D queue. Disconnect C while
  queued, then disconnect A. B receives a pending wake. Disconnect B while
  pending; D receives the next pending wake. D rechecks the old committed row
  and rolls back. All four terminal outcomes are checked and final rows remain
  unchanged.
- **Deadlock with a feeder:** With post-seed XIDs A=2, B=3, C=4, A holds row
  1 and B holds row 2. A queues on row 2. C queues behind A on row 2 before
  B requests row 1; assert `A→B` and `C→A`, including exact tickets, before
  cycle closure. B's row-1 request closes `A↔B` and returns B as the victim,
  even though C has a larger XID. B's write set is aborted, A receives the
  handoff, and C remains waiting behind A. A publishes row 2 as 211; C's own
  saved predicate for value 200 rechecks as `.NoMatch`. Final rows are
  `(1,11),(2,211)` with no cycle or leaked session/lock state.
- **Queue exhaustion:** Configure one queued request. After A holds row 1
  and B waits, C receives typed `WaitQueueFull`. The returned scheduler equals
  its pre-call state. A releases, B rechecks and commits, and C rolls back;
  all counts drain to zero.
- **Uncertain publication:** A's changed commit returns a pending token while
  B waits. An uncertain resolution fences the scheduler, emits
  `PublicationFenced`, retains A's lock and B's exact edge, and emits no wake.
  B's resume and A's rollback both return `OwnerFenced` without changing the
  scheduler. This is an unresolved model fence, not a recovery result.

The fixed relation has no runtime DDL or catalog mutation API, so catalog
changes across snapshots remain untested. Publication tokens are
in-memory only. Process interruption, clean reopen, and durable file-image
recovery need separate evidence.

## Verification

Run from the repository root with Blood 0.0.26 and `PG_BIN` set to the
directory containing the PostgreSQL 18.6 binaries.

```sh
export BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1
"$BLOOD" test src/session/row_schedule_cases.blood
"$BLOOD" test --release src/session/row_schedule_cases.blood
"$BLOOD" test --release
PG_BIN="${PG_BIN:?set PG_BIN for the live reference}" scripts/check
```

On 2026-12-31, the tests added in `ad9b70f` passed on Linux x86-64 with
Blood 0.0.26 and Python 3.14.5. Both focused runs passed 13/13 cases.
The default and release suites each passed 309/309 tests. The default
suite runs as part of `scripts/check`, which also passed 19 offline
multi-session checks, three lifecycle controls and five live PostgreSQL
18.6 reference schedules. Only PostgreSQL ran the live SQL schedules.
