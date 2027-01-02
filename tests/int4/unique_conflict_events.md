# Unique-conflict v3 event recorder

This slice adds a bounded test-only event stream for one two-peer SQL `UPDATE`
that waits on a unique int4 value reservation. The tests execute
`concurrent_session.Shared.step` and `Shared.resume` directly, pass their actual
scheduler events to the recorder, and use the `wal_publish.Simulator` for the
commit path. The slice prepares a future socket controller contract. It does
not implement a socket controller or alter engine code.

## Fixed schedule

The shared relation is `bloodpg_multisession.unique_items`, relation OID
`16401`, with the unique constraint `unique_items_value_key` on its second
column, `value`. The in-memory fixture starts with `(1,10)` and `(2,20)`. The
normal schedule uses book ID `45329`; negative cases use separate book IDs.
Each peer has its own one-based Query ordinal. Transport tickets are global
across peers and are distinct from scheduler wait tickets.

| Transport ticket | Peer ordinal | SQL |
|---:|:---:|---|
| 1 | A1 | `BEGIN ISOLATION LEVEL READ COMMITTED` |
| 2 | A2 | `UPDATE bloodpg_multisession.unique_items SET value = 99 WHERE id = 1` |
| 3 | B1 | `BEGIN ISOLATION LEVEL READ COMMITTED` |
| 4 | B2 | `UPDATE bloodpg_multisession.unique_items SET value = 99 WHERE id = 2` |
| 5 | A3 | `COMMIT` or `ROLLBACK` |

Peer A owns the first update and is the holder. Peer B owns the second update
and waits on the typed reservation for second-column value `99`. The test
records the actual `Blocked` event and requires the event key and `WaitToken`
to both identify the same `UniqueInt4ReservationKey`. It rejects a stable
row-only `RowKey`. The blocked event has no fabricated row identity. The
recheck event carries the actual scheduler RowId, which is `2` in this fixture.

On commit, `Shared.step` returns a pending publication token. The test does not
resume B at that point. It prepares the actual Shared publication bytes,
submits them to the in-memory WAL simulator, resolves Shared with the returned
receipt, and records the actual terminal and wake events. Only then does
`Shared.resume` return B's actual rejected recheck and unique-violation reply
(`23505`, Ready `E`).

On rollback, the actual terminal-aborted and wake events precede A's rollback
reply. `Shared.resume` then returns B's accepted recheck and `UPDATE 1` reply,
Ready `T`. In both outcomes, the recorder requires the holder reply before the
waiter recheck and reply.

## Frame format

The stream is a sequence of frames. Each frame starts with a four-byte
unsigned big-endian body length. The length excludes this prefix. The body
starts with this 24-byte header; all multi-byte fields are unsigned
big-endian:

| Header offset | Size | Field |
|---:|---:|---|
| 0 | 2 | Version, exactly `3` |
| 2 | 1 | Kind |
| 3 | 1 | Actor peer: `0` none, `1` A, `2` B |
| 4 | 1 | Other peer: `0` none, `1` A, `2` B |
| 5 | 1 | Kind-specific value |
| 6 | 2 | Reserved, zero |
| 8 | 8 | Event sequence, starts at 1 and increases by 1 |
| 16 | 4 | Actor's physical Query ordinal |
| 20 | 4 | Other peer's physical Query ordinal |

Body sizes below include the 24-byte header and exclude the four-byte prefix.

| Kind | ID | Body bytes | Payload after the header |
|---|---:|---:|---|
| `QUERY_DISPATCH` | 1 | 32 | Global transport ticket `u64` |
| `TXN_BEGIN` | 2 | 48 | Book ID, runtime XID, and begin transport ticket (`u64` each) |
| `BLOCKED` | 3 | 76 | 52-byte unique-wait payload |
| `PUBLICATION_COMMITTED` | 4 | 64 | Book ID, holder XID, WAL transaction ID, terminal LSN, and WAL end (`u64` each) |
| `TXN_TERMINAL` | 5 | 76 | 52-byte unique-wait payload; value `1` committed, `2` aborted |
| `WAKE_PENDING_RECHECK` | 6 | 76 | 52-byte unique-wait payload |
| `RECHECK_RESULT` | 7 | 84 | 52-byte unique-wait payload plus actual RowId `u64`; value `1` accepted, `2` rejected |
| `REPLY_READY` | 8 | 40 | Transport ticket `u64`, first backend message class byte, five SQLSTATE bytes, two zero bytes |
| `RUN_END` | 9 | 40 | Prior record count `u64`, outcome byte, seven zero bytes |

The 52-byte unique-wait payload is always waiter first, holder second:

```text
waiter_book_id:u64, waiter_xid:u64,
holder_book_id:u64, holder_xid:u64,
relation_oid:u32, column:u8, reserved_zero[3],
signed_int4_value:u32be_twos_complement, wait_ticket:u64
```

The encoded value is the exact signed int4 key from the typed reservation;
its wire representation is the u32 big-endian two's-complement bit pattern.
Column `1` is `First`, and `2` is `Second`. The wait ticket comes from the
actual `WaitToken`. The payload does not conflate it with any transport ticket.
`RECHECK_RESULT` appends the actual row ID after the wait ticket.

`REPLY_READY` stores Ready status in the header value: `1` for `I`, `2` for
`T`, and `3` for `E`. Its class byte is `C` for a command reply or `E` for an
error. Successful replies contain five zero SQLSTATE bytes; the rejected
unique update contains the actual ASCII bytes `23505`.

The header's actor and ordinal fields point back to the fixed Query dispatches.
For `BLOCKED`, B2 is actor and A2 is other. Publication, terminal, wake, and
the holder's A3 reply use A3 as actor and B2 as other. The recheck and waiter's
B2 reply use B2 as actor and A3 as other. Each dispatch and each reply also
contains its global transport ticket in its payload.

Each explicit `BEGIN` dispatch must be followed immediately by its `TXN_BEGIN`
record. No reply may be recorded while that begin's transaction identity is
pending. A reply payload is parsed as exactly one `CommandComplete` (`C`) or
one `ErrorResponse` (`E`), followed by exactly one `ReadyForQuery` (`Z`). An
unknown or extra backend frame, malformed message length, malformed command
tag, or malformed error response rejects the reply without changing recorder
state.

## Exact record order and bounds

Both outcomes begin with these ten records: A1 dispatch, A1 begin, A1 reply,
A2 dispatch, A2 reply, B1 dispatch, B1 begin, B1 reply, B2 dispatch, then the
actual B2 `BLOCKED` event. A3 dispatch is record 11.

For commit, records 12 through 18 are publication receipt, holder terminal,
waiter wake, holder reply, waiter recheck, waiter reply, and run end. The
stream contains 18 records and 944 bytes including all frame prefixes.

For rollback, records 12 through 17 are holder terminal, waiter wake, holder
reply, waiter recheck, waiter reply, and run end. The stream contains 17
records and 876 bytes including prefixes.

The recorder caps a stream at 1,024 bytes, a body at 84 bytes, dispatches at
5, explicit begins at 2, wait chains at 1, and records at 18. It validates
record order and capacity before advancing sequence, record count, or stream
bytes. `RUN_END` contains the exact prior record count and the release outcome.

The future socket reader must reject any version other than 3, nonzero
reserved bytes, unknown kind, wrong body length for the kind, sequence gaps,
invalid fixed dispatch/peer ordinals, mismatched identities, more than 1,024
total bytes, more than 18 records, and any event-order violation. It must
read complete prefixes and bodies from the byte stream and fail on truncation.
After the expected `RUN_END`, it must require EOF and reject trailing bytes.
The socket writer must serialize complete frames, handle partial writes, and
fail closed on any write error. It must forward only events and replies
returned by the actual Shared operations. In particular, a pending publication
cannot be reported as a terminal or used to resume the waiter.

## Negative controls and evidence limits

The tests reject a reply before either A1 or B1 has its `TXN_BEGIN`, an unknown
backend frame between command and Ready, an extra frame after Ready, malformed
Ready length, empty command tag, and an error reply without SQLSTATE. Each
malformed reply leaves recorder state unchanged. Other negatives cover a
foreign/stale transaction event, a wrong blocker identity, a mismatched wait
ticket, a stable row-only key, a different unique reservation value, a stale
resume token, a wake before terminal, a recheck before release, an omitted
wake, incomplete run end, and commit success while publication is pending.
Small stream capacity and an extra dispatch fail without changing recorder
state.

The suite proves the recorder against deterministic in-memory `Shared` state
and the WAL byte simulator. The commit receipt is not a Linux filesystem
publication receipt. The tests do not exercise a real socket, transport
partial writes, two live BloodPG connections, PostgreSQL equivalence,
durability, recovery with active sessions, or performance. PostgreSQL checks
run by `scripts/check` remain reference-only.

The recorder and tests use original BloodPG source and project-owned fixture
types. `blood guide std` and `blood map` were used to check the standard byte
writer and the `Shared`, scheduler event, wait-token, and typed reservation
signatures. No pgrust source, fixture, or generated translation is used.

## Verification

Run the focused tests in normal and release mode, followed by the project
gate:

```sh
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --offline \
  tests/int4/unique_conflict_events_tests.blood
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release --offline \
  tests/int4/unique_conflict_events_tests.blood
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
git diff --check
```

On 2027-01-02 with Blood 0.0.26 (`9278c48e`, store `33f2e756`), the focused
test passed 9/9 in normal and release mode. The PG-enabled project gate was
rerun after these decoder and begin-order checks were added and exited 0; its
workspace Blood run passed 458/458. The gate completed the PostgreSQL 18.6
reference and existing multi-session checks. PostgreSQL schedules are
reference-only and do not prove live BloodPG behavior for this unique wait.
