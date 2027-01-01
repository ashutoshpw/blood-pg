# Live holder-disconnect event contract

`holder_disconnect_events.py` defines an independent bounded version 3 decoder
and incremental validator for a future BloodPG holder-disconnect probe. It
validates fixed test identities and sideband state transitions. It does not
start Blood, drive SQL, inspect backend protocol frames, or prove that a live
owner emitted truthful events.

The caller must select `expected_method="terminate"` or
`expected_method="socket-close"` when constructing `EventValidator`. The
validator rejects a `HOLDER_DISCONNECTED` event whose recorded cause does not
match that selection.

## Framing and payloads

The sideband is a `SOCK_STREAM` byte stream. Each frame has a four-byte
unsigned big-endian body length followed by exactly that many body bytes. The
length excludes its prefix. Version 3 keeps the 24-byte v2 common header and
the 8,192-byte total stream limit. Known bodies are exactly 32, 40, 48, 64, or
92 bytes. A complete stream ends with one `RUN_END` frame and then EOF.

| Offset | Size | Header field |
|---:|---:|---|
| 0 | 2 | `version`, exactly `3` |
| 2 | 1 | `kind` |
| 3 | 1 | `actor_peer`: `0` none, `1` A, `2` B |
| 4 | 1 | `other_peer`: `0` none, `1` A, `2` B |
| 5 | 1 | Kind-specific value |
| 6 | 2 | Reserved, exactly zero |
| 8 | 8 | `event_seq`, starts at one and increments by one |
| 16 | 4 | `actor_query_ordinal` |
| 20 | 4 | `other_query_ordinal` |

All multi-byte values are big-endian. Query ordinals count fully parsed
post-startup simple Query messages per physical connection. Terminate and EOF
do not count. Transport tickets are process-global and strictly increase in
dispatch order; they are separate from lock wait tickets.

| Kind | ID | Body bytes | Payload after the header |
|---|---:|---:|---|
| `QUERY_DISPATCH` | 1 | 32 | actor transport ticket `u64` |
| `TXN_BEGIN` | 2 | 48 | actor book ID, XID, transport ticket (`u64` each) |
| `BLOCKED` | 3 | 92 | waiter-first pair payload |
| `WAKE_PENDING_RECHECK` | 5 | 92 | same pair payload as `BLOCKED` |
| `RECHECK_RESULT` | 6 | 92 | same pair payload; value 1 accepted, 2 rejected |
| `REPLY_READY` | 7 | 40 | transport ticket `u64`, first backend class byte, five SQLSTATE bytes, two reserved zero bytes |
| `RUN_END` | 8 | 40 | prior record count `u64`, final certified WAL end `u64` |
| `PUBLICATION_COMMITTED` | 10 | 64 | book ID, XID, WAL transaction ID, terminal LSN, certified end (`u64` each) |
| `HOLDER_DISCONNECTED` | 11 | 40 | holder book ID and XID (`u64` each) |
| `COMMITTED_BASELINE` | 12 | 48 | baseline certified end `u64`, then four signed big-endian int4 values |

The pair payload is:

```text
waiter_book:u64, waiter_xid:u64,
holder_book:u64, holder_xid:u64,
relation_oid:u32, stable_row_id:u64,
wait_ticket:u64, waiter_transport_ticket:u64, holder_transport_ticket:u64
```

The baseline int4s are `(id1, value1, id2, value2)`. The fixed payload is
`8304, 1, 10, 2, 200`. Unused payload fields, reserved header bytes, and
reserved `REPLY_READY` bytes must be zero. `REPLY_READY.value` is 1 for Ready
`I`, 2 for Ready `T`, and 3 for Ready `E`. Kind 7 keeps the v2 error encoding
with backend class `E` and a five-byte SQLSTATE; this fixed schedule has no
failed-block response, so the chronology validator rejects such a reply here.

## Fixed schedule

The run has 21 events: six dispatches, two begins, one blocked edge, one
holder-disconnect event, one wake, one accepted recheck, six reply records,
one committed baseline, one publication receipt, and one run end. The body
bytes total 996; with 21 four-byte prefixes the complete stream is 1,080
bytes.

| Seq | Event | Fixed identity or operation |
|---:|---|---|
| 1 | `QUERY_DISPATCH` | A1: `BEGIN ISOLATION LEVEL READ COMMITTED` |
| 2 | `TXN_BEGIN` | A1; actual book and XID |
| 3 | `REPLY_READY` | A1: command complete, Ready `T` |
| 4 | `QUERY_DISPATCH` | A2: `UPDATE bloodpg_multisession.items SET value = 11 WHERE id = 1` |
| 5 | `REPLY_READY` | A2: command complete, Ready `T` |
| 6 | `QUERY_DISPATCH` | B1: `BEGIN ISOLATION LEVEL READ COMMITTED` |
| 7 | `TXN_BEGIN` | B1; same book, distinct actual XID |
| 8 | `REPLY_READY` | B1: command complete, Ready `T` |
| 9 | `QUERY_DISPATCH` | B2: `UPDATE bloodpg_multisession.items SET value = 20 WHERE id = 1 AND value = 10` |
| 10 | `BLOCKED` | B2 waiter, A2 holder, relation 16400, stable row 1 |
| 11 | `HOLDER_DISCONNECTED` | A ordinal 2; value 1 Terminate or 2 socket close |
| 12 | `WAKE_PENDING_RECHECK` | Repeat the exact B2/A2 blocked edge |
| 13 | `RECHECK_RESULT` | Repeat the exact edge; value 1 accepted |
| 14 | `REPLY_READY` | B2: command complete, Ready `T` |
| 15 | `COMMITTED_BASELINE` | B ordinal 2; end 8304 and rows `(1,10),(2,200)` |
| 16 | `QUERY_DISPATCH` | B3: `COMMIT` |
| 17 | `PUBLICATION_COMMITTED` | B3; actual resolved publication receipt |
| 18 | `REPLY_READY` | B3: command complete, Ready `I` |
| 19 | `QUERY_DISPATCH` | B4: `SELECT id, value FROM bloodpg_multisession.items ORDER BY id` |
| 20 | `REPLY_READY` | B4: RowDescription, Ready `I` |
| 21 | `RUN_END` | `records_before_end=20`; end 12472 |

There is no Query dispatch for either Terminate or EOF. A's last client-visible
status is Ready `T`; the holder gets no response after disconnect. B's update
reply precedes the baseline check, and B3 is not dispatched until that check
has been recorded. The publication receipt precedes B3's COMMIT reply. The
stream does not have a separate B-termination event, so EOF alone cannot prove
that B sent Terminate.

`BLOCKED`, `WAKE_PENDING_RECHECK`, and `RECHECK_RESULT` all preserve the same
waiter-first B2/A2 edge, including both query ordinals, both transaction
identities, relation, stable row, wait ticket, and transport tickets. The
waiter transport ticket is 4 and holder transport ticket is 2 in this fixed
dispatch order.

## WAL derivation and evidence boundaries

The initial catalog and heap each contribute one 4,136-byte page-image record,
followed by a 32-byte terminal record. The original certified end is therefore
`2 * 4136 + 32 = 8304`. A's update is private and is discarded on disconnect,
so it adds no published WAL. B commits one changed heap image and a terminal:
`8304 + 4136 + 32 = 12472`. The seed terminal is LSN 3; B's image and terminal
are LSNs 4 and 5, so the receipt's WAL transaction ID, terminal LSN, and end
are `(2, 5, 12472)`.

In eventual live mode, the baseline rows must come from the locked committed
control/WAL state. `redo_apply.prepare` validates the certified prefix and
builds the derived data image in memory without applying repair. The current
`linux_files.read_reopen_locked` helper also syncs WAL and control before
reading; if a strictly no-sync snapshot is required, the Blood owner needs a
bounded locked read helper that does not issue those sync calls. Do not use a
SQL observer or recovery repair as the baseline source.

The event payload cannot prove its own provenance. `COMMITTED_BASELINE` values
alone do not prove that the locked control/WAL snapshot was read. The
`HOLDER_DISCONNECTED` value alone does not prove which transport action
occurred. `REPLY_READY` records only the first backend class and Ready status;
it does not contain command tags or final SQL rows. The live controller must
check raw backend responses separately, including `UPDATE 1`, B4's exact rows,
and the selected disconnect action. Offline mutation tests establish only
decoder and validator behavior.

## Incremental use

`EventDecoder.feed(fragment)` is an iterator and yields each complete event
before it parses a later coalesced frame. The caller should pass each yielded
event immediately to `EventValidator.accept`. If a later frame in the same
fragment is invalid, already yielded events remain available to the caller.
Call `feed` again with later fragments; at EOF call both `EventDecoder.finish`
and `EventValidator.finish`. Incomplete prefixes and bodies, missing
`RUN_END`, bytes after `RUN_END`, and streams over 8,192 bytes fail closed.

`EventValidator.progress` exposes the next event and dispatch operation,
validated blocked operations, reply-ready operations, disconnect and baseline
gates, publication state, and final completion. This supports a future
controller without allowing the offline validator to accept SQL bytes.

## Offline mutations and manual checks

`test_holder_disconnect_events.py` covers both expected disconnect methods,
byte-at-a-time fragments, exact body and stream sizes, typed and strided view
budget checks, malformed headers, reserved fields, coalesced failures with a
retained valid prefix, truncation, trailing bytes, dispatch order and tickets,
transaction identity reuse, exact wait-edge repetition, disconnect cause,
baseline values, reply metadata, publication receipt, and final certified end.

From the repository root, run the focused suite:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_holder_disconnect_events.py' -v
```

Run the repository checks with PostgreSQL 18.6 configured:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
git diff --check
```

## Recorded validation

On the implementation branch, the focused command passed all 18 tests. The
uncached `scripts/check` command above exited zero with Blood 0.0.26 and
PostgreSQL 18.6 configured. `git diff --check` passed. These checks cover the
offline v3 contract and existing project gates; they do not run a live
BloodPG holder-disconnect probe or prove the provenance of sideband values.

## Provenance and limits

The Python schema and mutation fixtures are original BloodPG test code and use
only the Python 3.10+ standard library. The fixed SQL and PostgreSQL outcomes
follow this repository's holder-disconnect reference in
`tests/pg_multisession/`, based on PostgreSQL 18.6. No PostgreSQL or pgrust
implementation code, third-party fixtures, generated translations, production
endpoints, user data, or secrets are included. The separate Blood event
producer and live BloodPG disconnect comparison remain outside this validator.
