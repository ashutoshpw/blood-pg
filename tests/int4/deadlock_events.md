# Deadlock v2 event recorder

This slice adds an offline Blood recorder and focused tests for the fixed M4
two-row deadlock workload. It calls `concurrent_session.Shared.step` and
`Shared.resume` directly, consumes the scheduler's actual wait and deadlock
events, and uses the existing `Prepared` metadata API. Its publication test
uses `wal_publish.Simulator`; it does not demonstrate a real socket server,
filesystem publication, process restart, or PostgreSQL equivalence.

Run the focused suite with the pinned Blood compiler:

```sh
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --offline \
  tests/int4/deadlock_events_tests.blood
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release --offline \
  tests/int4/deadlock_events_tests.blood
```

## Sideband frame contract

The future probe writes one bounded `SOCK_STREAM` sideband file descriptor. A
frame is a four-byte unsigned big-endian body length followed by exactly that
many bytes. The length excludes the prefix. Version 2 uses the same 24-byte
header layout as [the existing v1 contract](../live_multisession/events.md),
with `version = 2`:

| Header offset | Size | Field |
|---:|---:|---|
| 0 | 2 | version, exactly 2 |
| 2 | 1 | kind |
| 3 | 1 | actor peer: 0 none, 1 A, 2 B |
| 4 | 1 | other peer: 0 none, 1 A, 2 B |
| 5 | 1 | kind-specific value |
| 6 | 2 | reserved, zero |
| 8 | 8 | event sequence, one based and contiguous |
| 16 | 4 | actor Query ordinal |
| 20 | 4 | other Query ordinal |

All fields are unsigned big-endian. The maximum entire stream, including
prefixes, is 8,192 bytes. It contains exactly 31 records. The last record is
`RUN_END`; the live controller must then require EOF with no trailing bytes.

| Kind | ID | Body bytes | Payload after header |
|---|---:|---:|---|
| `QUERY_DISPATCH` | 1 | 32 | actor transport ticket `u64` |
| `TXN_BEGIN` | 2 | 48 | book ID, runtime XID, actor transport ticket (`u64` each) |
| `BLOCKED` | 3 | 92 | waiter-first pair payload |
| `WAKE_PENDING_RECHECK` | 5 | 92 | same first-edge pair payload |
| `RECHECK_RESULT` | 6 | 92 | same first-edge pair payload; value 1 means accepted |
| `REPLY_READY` | 7 | 40 | transport ticket `u64`, first backend class byte, five SQLSTATE bytes, two zero bytes |
| `RUN_END` | 8 | 40 | prior record count `u64`, final certified WAL end `u64` |
| `DEADLOCK_VICTIM` | 9 | 72 | victim book/XID, survivor book/XID, victim wait ticket, survivor wait ticket (`u64` each) |
| `PUBLICATION_COMMITTED` | 10 | 64 | book ID, runtime XID, WAL transaction ID, terminal LSN, certified end (`u64` each) |

`REPLY_READY.value` is 1 for Ready `I`, 2 for Ready `T`, and 3 for Ready `E`.
Its class and status come from the actual `Step.Reply` bytes. A successful reply
stores five zero SQLSTATE bytes. An error stores the actual five ASCII bytes,
including `40P01` and `25P02` in this workload. A SELECT's first class is `T`
for RowDescription; command replies use `C`; errors use `E`.

The 68-byte pair payload is always oriented as waiter then holder:

```text
waiter_book:u64, waiter_xid:u64,
holder_book:u64, holder_xid:u64,
relation_oid:u32, stable_row_id:u64,
wait_ticket:u64, waiter_transport_ticket:u64, holder_transport_ticket:u64
```

Wait tickets come from the real `WaitToken` and are distinct from transport
tickets. Transport tickets are process-global and follow dispatch order. Every
event uses the saved actual dispatch context and actual XIDs. Stable row IDs
are checked against a reconstructed scheduler `RowKey`, not inferred from the
SQL key alone.

## Fixed SQL schedule

The peers begin on one shared relation (`OID 16400`) seeded by the test owner
with `(1,10)` and `(2,200)`. The SQL schedule has no SQL setup or `SET`
controls. Ordinals count Query messages separately on each physical peer;
transport tickets increase globally.

| Ticket | Peer ordinal | SQL |
|---:|---|---|
| 1 | A1 | `BEGIN ISOLATION LEVEL READ COMMITTED` |
| 2 | A2 | `UPDATE bloodpg_multisession.items SET value = 11 WHERE id = 1` |
| 3 | B1 | `BEGIN ISOLATION LEVEL READ COMMITTED` |
| 4 | B2 | `UPDATE bloodpg_multisession.items SET value = 201 WHERE id = 2` |
| 5 | A3 | `UPDATE bloodpg_multisession.items SET value = 111 WHERE id = 2` |
| 6 | B3 | `UPDATE bloodpg_multisession.items SET value = 222 WHERE id = 1` |
| 7 | B4 | `SELECT value FROM bloodpg_multisession.items WHERE id = 1` |
| 8 | B5 | `ROLLBACK` |
| 9 | B6 | `SELECT value FROM bloodpg_multisession.items WHERE id = 1` |
| 10 | A4 | `COMMIT` |
| 11 | B7 | `SELECT id, value FROM bloodpg_multisession.items ORDER BY id` |

The controller sends ticket 6 only after it has consumed the actual A3 blocked
event. A3 waits on B2's update of SQL row 2 (stable row ID 2); B3 waits on A2's
update of SQL row 1 (stable row ID 1). The actual scheduler event order for
B3 is `BLOCKED`, survivor `WAKE_PENDING_RECHECK`, then `DEADLOCK_VICTIM`.
B has the greater runtime XID and is the victim. No release grant is sent.

The sideband owner order after the cycle is:

1. Record B3's actual `40P01` / Ready `E` reply.
2. Resume A with the exact A3 token. Record the actual accepted predicate
   recheck and A3's `UPDATE 1` / Ready `T` reply.
3. Record B4's `25P02` / Ready `E` reply, then B5's rollback / Ready `I`.
4. B6 reads value 10 with Ready `I` while A is still open.
5. A4 is prepared and published; record its validated receipt before A4's
   `COMMIT` / Ready `I` reply.
6. Idle B7 reads final rows `(1,11),(2,111)` with Ready `I`.

The 31 records are 11 dispatches, 2 explicit begins, 2 blocked edges, 1 wake,
1 accepted recheck, 1 victim, 11 reply-ready records, 1 publication receipt,
and the final run-end record. The modeled schedule also observes normal
`TransactionTerminal` events for B5 and the later idle reads. They are not
sideband kinds in this contract; B5's actual reply and A4's publication receipt
carry the relevant evidence.

## Current evidence and live integration boundary

The focused tests verify exact event framing and correlations, the full
in-memory Shared schedule, victim cleanup, survivor handoff, the failed-block
error, rollback, the pre-commit read, final rows, receipt mismatch rejection,
and two reopens of the WAL simulator. The simulator uses modeled files and
barriers. Its two reopens are not filesystem restart evidence.

The next live slice needs an entry that accepts the existing pair of inherited
client descriptors, a third inherited sideband descriptor, and a private empty
root. The planned invocation is:

```text
deadlock fd_A fd_B fd_event empty_root
```

It must initialize or verify only the private fixed fixture, keep both
connections on one shared owner and the existing exclusive publication lock,
write this v2 stream through a bounded serialized event writer, and preserve
the SQL result bytes until the sideband milestones authorize comparison.
Physical reply bytes may arrive in either socket order; the controller buffers
them and gates comparison on the matching `REPLY_READY`. The driver needs
absolute per-milestone deadlines while polling A, B, and the event descriptor
together. It must fail on timeout, premature EOF, truncated prefix
or body, bad sequence, more than 8,192 bytes, missing `RUN_END`, or trailing
bytes. Both clients send `Terminate` before the controller waits for event EOF.

After the certified commit, run the existing reopen entry against the same
locked publication path and require two clean opens with the exact final
certified end:

```text
reopen-deadlock root certified_end
```

That entry must verify the reopened rows `(1,11),(2,111)` and reject a boundary
that differs from the publication receipt. The real publisher's `Receipt`
must match the submitted prepared bytes, WAL transaction ID, terminal LSN and
end before `PUBLICATION_COMMITTED` is written. Storage or session failures
must keep their original error and prevent a success record.

The reusable dependencies are the existing v1 actor/query/wait context types,
`concurrent_session.Shared` and its real `row_scheduler.Event` values,
`Shared.prepare_publication` / `Shared.resolve_publication`, and
`concurrent_publication.Prepared` metadata. The v1 59-dispatch/82-record event
suite stays unchanged. Python sideband validation and the live executable are
separate follow-up owners; this slice adds neither. PostgreSQL's #145 workload
is the schedule source, but this Blood test is a model test and makes no live
Blood-versus-PostgreSQL comparison claim.

Source provenance: this module uses only this repository's original Blood
session, scheduler, wire and storage APIs. The PostgreSQL reference workload
is consumed as test text from this repository's existing M4 trace; no
PostgreSQL implementation code, pgrust code, fixtures, or generated
translations are imported.
