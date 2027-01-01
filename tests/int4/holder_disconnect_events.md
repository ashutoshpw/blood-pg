# Holder disconnect v3 event recorder

This slice adds a bounded recorder for the holder-disconnect schedule and
focused Blood tests that drive the real in-memory
concurrent_session.Shared.step, Shared.disconnect, and Shared.resume
operations. It records scheduler events, the committed baseline reconstructed
from the WAL simulator, the resolved publication receipt, and the final rows.
The Terminate and socket-close labels both call the same Shared.disconnect
operation; the fixture supplies the label.

The tests cover model behavior. They do not prove live transport behavior,
filesystem durability, process-crash recovery, or equivalence with a running
PostgreSQL server.

## Manual testing guide

From the repository root, run the focused suite in normal and release builds,
then the project check:

    set -eu
    BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --offline \
      tests/int4/holder_disconnect_events_tests.blood
    BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release --offline \
      tests/int4/holder_disconnect_events_tests.blood
    BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
      PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
    git diff --check

The focused suite currently has five cases. The full check includes reference
PostgreSQL schedules; those are reference-only and do not execute this Blood
holder-disconnect stream against PostgreSQL.

## Sideband frame contract

The future probe writes one bounded stream. A frame is a four-byte unsigned
big-endian body length followed by that many body bytes; the length excludes
the prefix. Version 3 keeps the version 2 24-byte header and frame prefix:

| Header offset | Size | Field |
|---:|---:|---|
| 0 | 2 | version, exactly 3 |
| 2 | 1 | kind |
| 3 | 1 | actor: 0 none, 1 A, 2 B |
| 4 | 1 | other actor: 0 none, 1 A, 2 B |
| 5 | 1 | kind-specific value |
| 6 | 2 | reserved, zero |
| 8 | 8 | event sequence, one based and contiguous |
| 16 | 4 | actor physical Query ordinal |
| 20 | 4 | other physical Query ordinal |

All fields are unsigned big-endian. The maximum entire stream, including
prefixes, is 8,192 bytes. The fixed fixture has 21 records and ends at
RUN_END; the test checks that no bytes follow that final frame.

| Kind | Name | Body bytes | Payload after the header |
|---:|---|---:|---|
| 1 | QUERY_DISPATCH | 32 | transport ticket u64 |
| 2 | TXN_BEGIN | 48 | book ID, runtime XID, and transport ticket (u64 each) |
| 3 | BLOCKED | 92 | waiter-first pair payload |
| 5 | WAKE_PENDING_RECHECK | 92 | same pair payload |
| 6 | RECHECK_RESULT | 92 | same pair payload; value 1 means accepted |
| 7 | REPLY_READY | 40 | transport ticket u64, first backend class byte, five SQLSTATE bytes, and two zero bytes |
| 8 | RUN_END | 40 | prior record count u64 and final certified WAL end u64 |
| 10 | PUBLICATION_COMMITTED | 64 | book ID, runtime XID, WAL transaction ID, terminal LSN, certified end (u64 each) |
| 11 | HOLDER_DISCONNECTED | 40 | actual holder book ID and runtime XID (u64 each); value 1 Terminate, 2 socket close |
| 12 | COMMITTED_BASELINE | 48 | original certified WAL end u64, then (id,value) for rows 1 and 2 as four u32 values |

Kinds 1, 2, 3, 5, 6, 7, 8, and 10 retain the version 2 payload layouts and
meanings. The 68-byte pair payload is:

    waiter_book:u64, waiter_xid:u64,
    holder_book:u64, holder_xid:u64,
    relation_oid:u32, stable_row_id:u64,
    wait_ticket:u64, waiter_transport_ticket:u64, holder_transport_ticket:u64

For this fixture, the waiter is B (transport ticket 4, physical ordinal 2),
the holder is A (ticket 2, ordinal 2), relation OID is 16400, and the owner
returns stable row ID 1. The lock wait ticket comes from the actual
WaitToken; it is distinct from transport tickets.

REPLY_READY.value is 1 for Ready I, 2 for Ready T, and 3 for Ready E. Its
first class and status are decoded from actual backend reply bytes. Successful
replies use five zero SQLSTATE bytes. HOLDER_DISCONNECTED.value records the
fixture-requested cause; it is not inferred from a transport event. Shared
returns the same TransactionTerminal(Disconnected) event for both labels.
HOLDER_DISCONNECTED is actor A, other actor zero, and actor ordinal 2.
COMMITTED_BASELINE is actor B, other actor zero, value zero, and actor ordinal
2. Both have other ordinal zero.

## Fixed schedule and event order

The shared relation is bloodpg_multisession.items, OID 16400, seeded with
(1,10) and (2,200). Query ordinals are per physical peer and transport
tickets are global.

| Ticket | Peer ordinal | SQL or fixture action |
|---:|---|---|
| 1 | A1 | BEGIN ISOLATION LEVEL READ COMMITTED |
| 2 | A2 | UPDATE bloodpg_multisession.items SET value = 11 WHERE id = 1 |
| 3 | B1 | BEGIN ISOLATION LEVEL READ COMMITTED |
| 4 | B2 | UPDATE bloodpg_multisession.items SET value = 20 WHERE id = 1 AND value = 10 |
| — | — | After B2 blocks on A2, disconnect A by Terminate or socket EOF |
| 5 | B3 | COMMIT, only after B2's accepted recheck, reply, and baseline record |
| 6 | B4 | SELECT id, value FROM bloodpg_multisession.items ORDER BY id |

The 21 records are written in this order:

1. A1 dispatch, actual begin identity, and successful reply.
2. A2 dispatch and successful UPDATE 1 reply.
3. B1 dispatch, actual begin identity, and successful reply.
4. B2 dispatch and its actual BLOCKED event against A2 on stable row 1.
5. A's actual TransactionTerminal(Disconnected) event, before the actual wake.
6. The actual wake for B2, then Shared.resume with the exact original wait
   token and the accepted row recheck.
7. B2's successful UPDATE 1 reply.
8. The committed baseline from the original certified WAL snapshot: end 8304,
   rows (1,10) and (2,200).
9. B3 dispatch, the actual resolved commit receipt, and the COMMIT reply.
10. B4 dispatch and the final rows (1,20) and (2,200).
11. RUN_END with 20 prior records and final certified end 12472.

The baseline is prepared from the simulator's stable control and WAL bytes
through redo_apply.prepare. The test decodes its projected catalog and heap
image and verifies the original rows before recording them. It does not repair
or write a file. B3 is then prepared against that same certified baseline,
published by wal_publish.Simulator, and resolved through
Shared.resolve_publication before the recorder accepts the real returned
receipt. The expected receipt tuple is WAL transaction ID 2, terminal LSN 5,
certified end 12472.

The exact size is 1,080 bytes:

    6 dispatches × 32 body bytes
    + 2 begins × 48
    + 3 wait-chain records × 92
    + 6 replies × 40
    + 1 disconnect × 40
    + 1 baseline × 48
    + 1 publication × 64
    + 1 run end × 40
    + 21 four-byte frame prefixes
    = 1,080 bytes

The recorder enforces this fixed order, ticket and ordinal identities, actual
wait token and wait ticket, stable row ID, reply status, baseline, publication
receipt, record count, and stream bound. Negative tests reject wrong dispatch,
reply status, terminal outcome, wait ticket, row, wake order, recheck, baseline,
receipt, and incomplete finalization without changing recorder state.

The reopen test calls the WAL simulator's modeled reopen twice and checks the
receipt's certified end and two published slots after each call. This is
simulator coverage only.

## Temporary stream capture

fixture_stream(.Terminate) and fixture_stream(.SocketClose) each return the
complete 1,080-byte stream. For a cross-language decoder, create a private
temporary directory and temporarily add this test to
holder_disconnect_events_tests.blood:

    test "capture holder disconnect fixture streams" {
        provide { std.sys.Host } {
            let .Some(root) = std.sys.Env.var("HOLDER_EVENT_CAPTURE_DIR") else { assert false }
            std.sys.Fs.write(std.path.join(root, "terminate.events"), fixture_stream(.Terminate))?
            std.sys.Fs.write(std.path.join(root, "socket-close.events"), fixture_stream(.SocketClose))?
        }
    }

Run only that test with HOLDER_EVENT_CAPTURE_DIR set to the temporary
directory, then point the Python or other-language decoder at the two files.
If a single archive is useful, tar those files within the same temporary
directory. Remove the temporary test and archive after the cross-language
check; no binary fixture is committed.

## Provenance and limits

The version 2 framing reference is tests/int4/deadlock_events.blood and
tests/int4/deadlock_events.md. Shared context types come from
tests/int4/multisession_events.blood. Runtime APIs come from
src/session/concurrent_session.blood, src/session/row_scheduler.blood,
src/session/concurrent_publication.blood, src/storage/redo_apply.blood,
src/storage/wal_publish.blood, src/storage/int4_catalog.blood,
src/storage/int4_heap.blood, src/storage/page_codec.blood, and the original
src/wire encoders. The recorder and schedule are original BloodPG code; no
borrowed PostgreSQL or pgrust implementation, fixture, or generated
translation is included. The fixed SQL and data are local test inputs, and
this slice introduces no third-party license dependency. This checkout has no
root LICENSE or COPYING file.

There is no live transport loop, socket EOF observation, filesystem writer,
process crash, or real PostgreSQL comparison in this slice. The two disconnect
labels are supplied by the test fixture, and both exercise the same modeled
Shared.disconnect call. The future live adapter still needs to map actual
Terminate and socket EOF to the requested cause, preserve physical Query
ordinals and transport tickets, serialize the sideband writes, and require
EOF after RUN_END.

## Verification record

On 2027-01-01 in the isolated worktree at base
93dc98059ceb9682f7b03b3a66d3b9f41e4822e, using Blood 0.0.26
(9278c48e, store 33f2e756) and PostgreSQL 18.6:

* The uncached focused normal test passed 5/5.
* The uncached focused release test passed 5/5.
* The requested uncached scripts/check command exited 0 and reported 383/383
  Blood tests, five PostgreSQL reference schedules, and passing OS, recovery,
  multi-session, transaction, socket, and benchmark-contract checks.

These results verify the local model suite and the existing full project gate.
The reference schedules and OS checks do not upgrade this slice to live
holder-disconnect or filesystem-durability evidence.
