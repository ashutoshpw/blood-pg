# Bounded exclusive row-lock queue prerequisite

`row_locks.blood` is a pure, bounded Blood state machine for one in-memory
visibility-book lifetime. It tracks exclusive holders, FIFO wait requests,
explicit wake handoffs, predicate-recheck acknowledgments, cancellation,
deadlock observation, and transaction cleanup. It does not schedule or block
threads, execute SQL, alter storage, publish WAL, or establish concurrent SQL
behavior.

## Identity and lifetime

`TxnRef` combines `visibility.BookId` and `visibility.RuntimeXid`. The owner
creates one `row_locks.Book` with the same nonzero `BookId`, registers each
visibility xid immediately after begin, and calls `finish_transaction` only
after a known terminal outcome. Xids registered in a book must strictly
increase; a finished xid cannot be registered again. The lock module does not
allocate xids or inspect the private visibility status table, so owner
coordination must keep both books' lifecycle transitions aligned.

`RelationId` and `StableRowId` are distinct opaque types and both carry the
book scope. Their numeric values must be nonzero. A `RowKey` can only be made
from relation and row identities in the same book. Owners must retain a row ID
across updates and must not reuse it while an old transaction, snapshot, or
request could still refer to it. Heap positions and column values are not lock
identities.

The current int4 heap has no stable row ID and compacts after delete. This
module therefore takes row identity from its caller and does not integrate with
that heap or claim that existing rows can already be locked safely.

## Bounds

`Book.new(book_id, limits)` requires positive limits no greater than:

| Resource | Prototype maximum |
|---|---:|
| Active transactions | 16 |
| Distinct live row keys | 512 |
| Requests still in FIFO queues | 16 |

There is at most one queued or pending-recheck request per xid. Ticket values
increase monotonically from 1. Xid, ticket, and resource exhaustion return
typed errors; operations validate before changing the returned replacement
book. A failure leaves its input book unchanged.

## API and transitions

- `TxnRef.new`, `RelationId.new`, and `StableRowId.new` reject zero or exhausted
  identity values. `runtime_xid`, `transaction_book_id`, `wait_key`,
  `wait_transaction`, and `wait_ticket` expose typed owner-routing information
  while the row and relation identity fields remain opaque. `RowKey.new`
  rejects mixed book scopes.
- `Book.new` creates an empty bounded lock book. `register_transaction` adds
  visibility xids in begin order and rejects stale, repeated, foreign, or
  exhausted identities.
- `acquire_exclusive(book, xid, key)` grants an unheld key, returns an
  idempotent same-owner result for a ready holder, or appends a wait token to
  that key's FIFO queue. A blocked result reports the immediate blocker and a
  deterministic deadlock victim if a cycle exists. It does not block the
  caller. A holder awaiting predicate recheck cannot reacquire or bypass that
  state.
- `wait_edges` exposes current wait-for edges in lock-entry order and then FIFO
  order per key. The queue head's blocker is the current holder;
  later waiters are blocked by their preceding waiter. Removing or handing off
  a request recomputes these edges from the queue. `deadlock_victim` selects
  the greatest xid among cycle members and excludes acyclic feeders. The owner
  must report the victim as aborted and call `finish_transaction` to release
  its locks and queue request.
- `finish_wake_recheck` accepts or rejects a handoff. The wake token holds the
  exclusive key in a pending state, but it is not usable until the owner has
  refreshed the row and checked the statement predicate. The module records
  only the owner's boolean result and cannot verify SQL or isolation semantics.
  A false result passes the key to the next FIFO waiter or removes the unused
  key. A handoff keeps its token valid for one recheck. Tokens fail after
  acceptance, cancellation, or transaction finish.
- `cancel_wait` removes one queued request or releases one pending-recheck
  handoff and returns any next wake. An already accepted lock remains held.
- `finish_transaction` removes the transaction's queued or pending request,
  releases every key it holds, and returns at most one handoff per released
  key. It is the same lock cleanup for commit, abort, and disconnect. The owner
  must not release locks while publication outcome is uncertain; it must fence
  sessions until that outcome is resolved.
- `active_count`, `live_key_count`, and `queued_request_count` make state
  observable to deterministic tests and an eventual owner adapter.

Wake events are values for the owner to deliver. There is no timer, timeout,
worker, scheduler, or wall-clock wait in this model.

## Focused tests

`row_locks_tests.blood` checks identity and scope rejection, monotonically
registered xids, bounded capacities and failure atomicity, exclusive and
reentrant acquisition, distinct stable row IDs, FIFO order, current blocker
updates, mandatory pending recheck, false-recheck handoff, queued and pending
cancellation, stale-token rejection, queued/held transaction cleanup, a
multi-key deadlock victim release, cycle-only victim choice, active, queue,
and key exhaustion, and atomic wait-ticket exhaustion without wraparound.

Run the slice with the pinned Blood 0.0.26 toolchain:

```sh
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test src/session/row_locks_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release src/session/row_locks_tests.blood --show-output
"$HOME/.blood/blood" check
"$HOME/.blood/blood" map --in src/session --sig --all
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check
git diff --check
```

## Provenance and limits

The state machine, tests, and this note are original BloodPG work. The module
uses the merged `bloodpg.session.visibility` identity types and Blood 0.0.26
standard `Vec`, `Option`, and `Result` APIs. Blood signatures were checked with
`blood guide std` and `blood map`. No PostgreSQL or pgrust code, fixtures, or
translations were copied; no external or user data was used.

This module provides no stable row-ID allocator, MVCC versions, index or
predicate evaluation, SQLSTATE mapping, shared transaction owner, write-set
merge, scheduler, storage integration, WAL behavior, recovery, or durability
claim. Those remain owner/integration dependencies for later M4 steps. The
prototype capacities are local bounds, not a throughput or production claim.

## Local results

Environment: Linux x86-64, Blood 0.0.26 (`#9278c48e`, store vintage
`#33f2e756`). The focused target passed 11/11 tests in normal mode and 11/11
in release mode. `blood check` and `blood map --in src/session --sig --all`
passed. The requested `scripts/check` passed 251 Blood tests, offline oracle
checks (12 fixtures, 3 extended exchanges, 20 transaction queries, and 44
protocol regressions), local Linux process and recovery checks, and 31
benchmark contract tests. `PG_BIN` was not set, so live PostgreSQL comparisons
were not part of this run. No performance trial was run.
