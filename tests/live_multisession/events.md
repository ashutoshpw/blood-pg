# Live multi-session event contract

`events.py` defines a bounded version 1 decoder and incremental validator for
the future Blood probe's third inherited private AF_UNIX stream. The stream
records only fixed test identities and state transitions. It contains no SQL,
row values, backend frames, cancellation data, or user information.

This module validates the sideband contract only. It does not start Blood,
drive SQL, receive PostgreSQL wire replies, compare SQL outcomes, or prove that
a live owner emitted truthful events. The [matched response comparator](../matched_multisession/README.md)
remains a separate check for the 47 scheduled SQL results.

## Framing and fields

The stream is a SOCK_STREAM byte stream. Each frame has a four-byte unsigned
big-endian body length followed by exactly that many body bytes. The length
excludes its prefix. Version 1 accepts only the exact body size for each known
kind, from 32 through 92 bytes. A stream is capped at 8,192 bytes and must end
with one `RUN_END` frame followed immediately by EOF.

`EventDecoder.feed` checks each input's remaining byte budget before
normalizing a memoryview. It counts `memoryview.nbytes` so typed views include
their full byte size. Contiguous views are appended as byte views; strided
views are copied only after the remaining budget check. `decode_stream` uses
the same bounded path, and the socket reader requests at most 4,096 bytes per
read.

Every body begins with this 24-byte header:

| Offset | Size | Field |
|---:|---:|---|
| 0 | 2 | `version`, exactly `1` |
| 2 | 1 | `kind` |
| 3 | 1 | `actor_peer`: `0` none, `1` A, `2` B |
| 4 | 1 | `other_peer`: `0` none, `1` A, `2` B |
| 5 | 1 | Kind-specific value; zero when unused |
| 6 | 2 | Reserved, exactly zero |
| 8 | 8 | `event_seq`, starts at one and increments by one per frame |
| 16 | 4 | `actor_query_ordinal` |
| 20 | 4 | `other_query_ordinal` |

All fields are unsigned big-endian integers. Query ordinals count fully parsed
post-startup simple Query messages (`Q`) per physical connection. Startup and
Terminate do not count. A separate process-global transport ticket is assigned
to every accepted Query; tickets strictly increase in global dispatch order.
That ticket namespace is independent of the row-lock wait-ticket namespace.
Their numeric values may happen to be equal.

| Kind | ID | Body size | Payload after header |
|---|---:|---:|---|
| `QUERY_DISPATCH` | 1 | 32 | `actor_transport_ticket:u64` |
| `TXN_BEGIN` | 2 | 48 | `actor_book_id:u64, actor_xid:u64, actor_transport_ticket:u64` |
| `BLOCKED` | 3 | 92 | Pair payload |
| `TXN_TERMINAL` | 4 | 92 | Pair payload; value 1 committed, 2 aborted, 3 disconnected |
| `WAKE_PENDING_RECHECK` | 5 | 92 | Pair payload; value zero |
| `RECHECK_RESULT` | 6 | 92 | Pair payload; value 1 accepted, 2 rejected |
| `REPLY_READY` | 7 | 92 | Pair payload; value 1 Ready `I`, 2 Ready `T`, 3 Ready `E` |
| `RUN_END` | 8 | 32 | `records_before_end:u64` |

The 68-byte pair payload is, in order:

```text
actor_book_id:u64
actor_xid:u64
other_book_id:u64
other_xid:u64
relation_oid:u32
stable_row_id:u64
wait_ticket:u64
actor_transport_ticket:u64
other_transport_ticket:u64
```

For `BLOCKED`, actor B is the waiter and other A is the holder. Its query
ordinals and transport tickets identify B's predicate UPDATE and A's row-1
UPDATE. For `TXN_TERMINAL` and `WAKE_PENDING_RECHECK`, actor A is the release
query and other B is the blocked query. For `RECHECK_RESULT` and
`REPLY_READY`, actor B is the blocked query and other A is the release query.
All pair records repeat the same book/xid pair, relation and stable row key,
wait ticket, and the two stage-relevant transport tickets.

Unused fields must be zero. `QUERY_DISPATCH` and `TXN_BEGIN` have no other peer
or other query ordinal. `RUN_END` has no peers or query ordinals and value
zero. Pair records require two distinct physical peers and nonzero identities,
row key, wait ticket, and transport tickets. `RUN_END.records_before_end`
must equal `event_seq - 1`; the decoder rejects trailing bytes in the same read
and any later bytes. EOF before `RUN_END`, or EOF in a prefix or body, fails.

## Fixed schedule mapping

The event run contains 59 `QUERY_DISPATCH` records, 12 explicit `TXN_BEGIN`
records, two each of `BLOCKED`, `TXN_TERMINAL`, `WAKE_PENDING_RECHECK`,
`RECHECK_RESULT`, and `REPLY_READY`, then one `RUN_END`: 82 records total.
Only the two blocked B replies receive `REPLY_READY`; only the two holder
releases receive `TXN_TERMINAL`.

The candidate uses A for the six two-statement row reset pairs. This matches
the `reset_pair` ownership in the pushed in-memory adapter test. The seven
logical observer verification reads map to physical B as required by the
matched comparator.

| A ordinals | Fixed operations |
|---|---|
| 1–2 | reset pair 1, row 1 then row 2 |
| 3–5 | disjoint A begin, update row 1, rollback |
| 6–7 | reset pair 2 |
| 8–10 | commit recheck A begin, update row 1, commit |
| 11–12 | reset pair 3 |
| 13–15 | rollback recheck A begin, update row 1, rollback |
| 16–17 | reset pair 4 |
| 18–20 | Read Uncommitted A begin, update, commit |
| 21–22 | reset pair 5 |
| 23–25 | Read Committed A begin, update, commit |
| 26–27 | reset pair 6 |
| 28–32 | Repeatable Read A begin, initial read, snapshot read, conflict UPDATE, literal `ROLLBACK` |

| B ordinals | Fixed operations |
|---|---|
| 1–5 | disjoint B begin, row-2 update, commit, verify during A, verify final |
| 6–9 | commit recheck B begin, predicate UPDATE, commit, verify final |
| 10–13 | rollback recheck B begin, predicate UPDATE, commit, verify final |
| 14–18 | Read Uncommitted B begin, pre-read, post-read, commit, verify final |
| 19–23 | Read Committed B begin, pre-read, post-read, commit, verify final |
| 24–27 | Repeatable Read B begin, update, commit, verify final |

The global dispatch plan in `EXPECTED_DISPATCHES` orders B's predicate UPDATE
before A's matching commit or rollback. The controller must wait for the
corresponding `BLOCKED` record before it sends that A release. In particular,
A ordinal 32 is the comparator's `repeatable_read_conflict.a_rollback` and must
send SQL `ROLLBACK`; there is no extra failed-block probe.

## Incremental controller contract

`EventDecoder.feed()` accepts arbitrary stream fragments and emits only
complete frames. One absolute monotonic deadline must cover each awaited
milestone, including both the length prefix and body. A partial read or activity
on another socket must not renew that deadline. The caller must poll the A, B,
and event descriptors together so a partial event record cannot starve either
client. `read_event_stream()` provides a bounded one-shot EOF/deadline helper
for offline checks; a live controller uses `EventDecoder` and
`EventValidator` incrementally so it can release A after `BLOCKED`.

`EventValidator.accept()` checks every record in event sequence order and
checks the `QUERY_DISPATCH` subsequence against the fixed global plan. It
returns `progress.authorized_release` only after a fully matched `BLOCKED`
record proves B's waiter xid, A's holder xid, the shared book, exact row key,
and both relevant query tickets. The key for this fixture is relation OID
`16400`, stable row ID `1`.

The driver calls `mark_release_sent(operation)` only after it has fully written
the authorized A Query packet. A holder release dispatch without that call or
without the validated B blocker fails. The commit case then requires the
matching committed terminal, wake, rejected predicate recheck, and B Ready `T`.
The rollback case requires the matching aborted terminal, wake, accepted
predicate recheck, and B Ready `T`.

The driver calls `observe_waiter_bytes()` on the first byte of the B waiter
response. It fails if any such byte arrives before A's release was fully sent.
Post-release response bytes may arrive before the sideband records due to
independent socket scheduling; the driver retains them and does not pass them
to the SQL comparator until `REPLY_READY` and the whole matching event chain
have validated. It then validates the actual backend bytes with the separate
SQL comparator and calls `accept_waiter_response()`. The validator does not
inspect or normalize backend wire bytes.

## Negative test coverage

`test_events.py` synthesizes offline records and checks the parser and state
machine. It covers byte-at-a-time fragmentation, coalesced frames, exact kind
lengths, zeroed unused fields, bad version/reserved/peer values, truncated
prefix and body, overlong stream, event sequence gaps, missing or trailing
`RUN_END`, EOF/deadline handling, typed and strided memoryview byte-budget
checks, allocation bounds for oversized views, dispatch ordinal/order drift,
reused xids, mixed books, wrong blocker, wrong key, invalid or reused wait
ticket, wrong terminal outcome, wake before terminal, wrong recheck result,
wrong Ready status, early waiter bytes, and both valid RC commit/reject and
rollback/accept chains. It also checks that numerical equality between a
transport ticket and wait ticket is accepted.

These are synthetic decoder and validator tests. They do not execute SQL, run
the Blood probe, prove an actual lock wait, establish PostgreSQL equivalence,
or provide live concurrency evidence.

## Manual checks

From the repository root, run the focused offline suite:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_*.py' -v
```

Run the existing full project check with the pinned Blood tool and local
PostgreSQL 18.6 binaries:

```sh
BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
git diff --check
```

## Integration prerequisites and provenance

The current scheduler's `Blocked` event carries an opaque `RowKey`. The live
probe needs read-only RowKey accessors for relation OID and stable row ID, or a
typed Blocked event that exposes them. The probe also needs a third inherited
descriptor, a bounded serialized event writer, query ordinals, and a distinct
transport ticket in its pending-request state. It must retain the A holder
query context and A release query context through definite publication
resolution so terminal/wake records carry the correct transport correlation.
These are integration prerequisites, not implemented here.

The operation map follows this repository's `tests/matched_multisession`
contract and the pushed adapter commit `5c7e61263455bc7e54d983d306602d4974a08a3d`.
The fixture descriptor and stable row identity follow the original BloodPG
concurrent adapter tests. This work adds no PostgreSQL or pgrust code, fixtures,
third-party packages, generated translations, production endpoints, user data,
or secrets. PostgreSQL 18.6 remains the behavior authority for the separate
response comparator; this sideband module makes no engine-conformance claim.

## Recorded validation

The base commit `05e41cb04f6e84a7beef9bc5958dde3707c5558b` does not contain
this event suite. Independent focused reruns on archived commit snapshots
passed 18/18 on `17b7722347b1a8dd74c9a7c9feb75a0ddfe50b83` and 20/20 on
`43c5770cf86577bc7537ae61c5b641451b178bdc`. The focused suite was also rerun
in the current working tree, based on `43c5770`, after the documentation edit:
20/20 passed.

The original uncached Blood default and release runs each passed 348/348;
`blood guide std` and `blood map --in src/session --sig --all` passed. These
commands and the first full `scripts/check` ran in the implementation working
tree with the event files added over base `05e41cb` and before commit
`17b7722`. The later full `scripts/check` ran with the memoryview fix present
in a working tree based on `17b7722`, before that fix was committed as
`43c5770`. Both full checks exited zero with 348 Blood checks, 44 Oracle
checks, 19 offline multi-session controls, three multi-session lifecycle
controls, all five PostgreSQL reference schedules, Linux/process checks, and
31 benchmark contract checks. The local PostgreSQL 18.6 binaries were at
`/tmp/bpg-ref/pg/bin`.

The focused command is run separately because this task is limited to these
three files and does not modify the parent-owned `scripts/check` integration.
The live PostgreSQL schedules in the full check are reference evidence only.
No live Blood multi-session probe consumed this event stream, so the new event
contract has offline parser/state-machine evidence only.
