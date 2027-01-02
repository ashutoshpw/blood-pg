# Live multi-session unique-conflict event validation

`unique_conflict_events.py` defines an independent bounded version 3 decoder
and validator for the fixed two-session unique-int4 wait recorded by the
test-only Blood recorder in PR #197. It provides a future controller with a
validated release gate. It does not implement a socket controller or change
engine code.

## Fixed schedule and identity rules

The schedule uses relation OID `16401` and a typed unique reservation for the
second column with int4 value `99`. Peer A holds the first update; peer B waits
on its conflicting update. The blocked record identifies B2 as waiter and A2
as holder. It carries the typed reservation and actual wait ticket, but no row
ID. The recheck record carries the actual row ID, which this fixed fixture
requires to be `2`.

The global transport tickets are separate from lock wait tickets:

| Transport ticket | Query | Operation |
|---:|:---:|---|
| 1 | A1 | `BEGIN ISOLATION LEVEL READ COMMITTED` |
| 2 | A2 | holder updates row 1 to value 99 |
| 3 | B1 | `BEGIN ISOLATION LEVEL READ COMMITTED` |
| 4 | B2 | waiter updates row 2 to value 99 |
| 5 | A3 | holder `COMMIT` or `ROLLBACK` |

`TXN_BEGIN` must immediately follow the A1 or B1 dispatch and link its
transaction identity to that dispatch ticket. Both transactions must use one
nonzero book ID and distinct nonzero XIDs. A pair event maps its peers and
Query ordinals back to those earlier dispatches. The wait ticket uses its own
namespace and may numerically equal a transport ticket.

After B2 `BLOCKED` is accepted, `ValidationProgress.release_allowed` is true
until the A3 dispatch is accepted. A future controller can use this state to
withhold A's release until the complete blocked identity and reservation have
passed validation.

The exact release tails are:

| Commit | Rollback |
|---|---|
| A3 dispatch | A3 dispatch |
| `PUBLICATION_COMMITTED` receipt | `TXN_TERMINAL` aborted |
| `TXN_TERMINAL` committed | `WAKE_PENDING_RECHECK` |
| `WAKE_PENDING_RECHECK` | A3 reply |
| A3 reply | B2 recheck accepted on row 2 |
| B2 recheck rejected on row 2 | B2 `UPDATE 1` reply, Ready `T` |
| B2 error reply, SQLSTATE `23505`, Ready `E` | `RUN_END` aborted |
| `RUN_END` committed | |

Both outcomes require the terminal event before wake, the A3 reply before
recheck, and recheck before the B2 reply. A commit requires a matching
publication receipt before `TXN_TERMINAL`; an abort cannot contain a receipt.
The commit reply must carry SQLSTATE `23505`, first backend class `E`, and Ready
status `E`. The rollback reply must carry `CommandComplete` class `C` and Ready
status `T`. A3 must return `CommandComplete` with Ready status `I`.

## Frame format

Each frame starts with a four-byte unsigned big-endian body length. The body
starts with a 24-byte header:

| Header offset | Bytes | Field |
|---:|---:|---|
| 0 | 2 | Version, exactly `3` |
| 2 | 1 | Event kind |
| 3 | 1 | Actor peer: 0 none, 1 A, 2 B |
| 4 | 1 | Other peer: 0 none, 1 A, 2 B |
| 5 | 1 | Kind-specific value |
| 6 | 2 | Reserved, zero |
| 8 | 8 | Event sequence, starts at one |
| 16 | 4 | Actor Query ordinal |
| 20 | 4 | Other Query ordinal |

Body lengths include the header and exclude the four-byte prefix.

| Kind | ID | Body bytes | Payload |
|---|---:|---:|---|
| `QUERY_DISPATCH` | 1 | 32 | Transport ticket `u64` |
| `TXN_BEGIN` | 2 | 48 | Book ID, XID, begin transport ticket (`u64` each) |
| `BLOCKED` | 3 | 76 | Typed wait payload, waiter first |
| `PUBLICATION_COMMITTED` | 4 | 64 | Book ID, holder XID, WAL transaction ID, terminal LSN, WAL end (`u64` each) |
| `TXN_TERMINAL` | 5 | 76 | Typed wait payload; value 1 committed, 2 aborted |
| `WAKE_PENDING_RECHECK` | 6 | 76 | Typed wait payload |
| `RECHECK_RESULT` | 7 | 84 | Typed wait payload followed by actual row ID `u64`; value 1 accepted, 2 rejected |
| `REPLY_READY` | 8 | 40 | Transport ticket `u64`, backend class byte, five SQLSTATE bytes, two zero bytes |
| `RUN_END` | 9 | 40 | Prior record count `u64`, outcome byte, seven zero bytes |

`RUN_END` repeats its outcome in the common-header value byte and the payload
outcome byte. Both must be a known release outcome (`1` committed or `2`
aborted), and they must be identical. In the 44-byte length-prefixed frame,
the common-header value is byte offset 9 and the payload outcome is byte
offset 36. A disagreement is a malformed frame and cannot produce an event.

The 52-byte wait payload is:

```
waiter_book_id:u64, waiter_xid:u64,
holder_book_id:u64, holder_xid:u64,
relation_oid:u32, column:u8, reserved_zero[3],
signed_int4_value:u32be_twos_complement, wait_ticket:u64
```

Column 1 is `First`; column 2 is `Second`. The payload has no row ID in
`BLOCKED`, terminal, or wake events. The recheck appends its observed row ID.
`REPLY_READY` stores Ready status in the header value: 1 for `I`, 2 for `T`,
and 3 for `E`. Its class byte is `C` for `CommandComplete` or `E` for
`ErrorResponse`. Successful replies contain five zero SQLSTATE bytes. The
unique violation contains ASCII `23505`.

The largest body is 84 bytes. The full stream is capped at 1,024 bytes, with
five dispatches, two explicit begins, one wait chain, and 18 records maximum.
The fixed commit trace has 18 records and 944 bytes. The rollback trace has 17
records and 876 bytes. Both include `RUN_END`; its record count names all
preceding records.

## Decoder and validator use

`EventDecoder.feed(fragment)` yields each complete event from fragmented or
coalesced input. It checks the stream budget before copying, rejects malformed
or oversized frames, and becomes failed after an invalid frame. It preserves
already-yielded records when a later frame in the same chunk is invalid.
The `RUN_END` parser independently validates the common-header and payload
outcomes, then rejects disagreement before constructing an event.
`EventDecoder.finish()` represents EOF and requires one complete `RUN_END`,
without a truncated frame or trailing data.

`EventValidator.accept(event)` checks each event against the exact schedule and
returns incremental `ValidationProgress`. Its release gate becomes available
only after the typed B2/A2 `BLOCKED` edge is validated. It checks all dispatch,
begin, reply, transaction, reservation, wait-ticket, receipt, terminal, wake,
recheck, SQLSTATE, Ready status, and record-count links. A complete stream
requires both decoder EOF and validator completion:

```python
decoder = EventDecoder()
validator = EventValidator()
for event in decoder.feed(chunk):
    progress = validator.accept(event)
    if progress.release_allowed:
        # A future controller may now issue the A3 release operation.
        pass
decoder.finish()
validator.finish()
```

The example only shows the validator gate. No controller is present in this
slice. After an invalid event, `progress` raises instead of returning stale
release, waiter-resume, or completion gates. A `ValidationProgress` object
already returned is an immutable historical snapshot and is not retroactively
revoked by a later failure; callers must not use a saved snapshot as current
state. Calling `validator.finish()` before `RUN_END` is terminal: it fails the
validator, and later progress reads or accepts fail as well.

## Manual testing

Run the focused synthetic Python suite:

```sh
python3 -m unittest discover -s tests/live_multisession \
  -p 'test_unique_conflict_events.py' -v
```

Run the repository check with the pinned Blood binary and PostgreSQL 18.6
reference binaries:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

Use `validate_stream(bytes)` for a complete in-memory trace. The test module's
`build_trace` constructs synthetic control events; it does not call BloodPG or
the recorder.

## Verification results

On 2027-01-02, the focused command above passed 21/21 tests. The requested
uncached `scripts/check` command exited 0 with Blood 0.0.26 and PostgreSQL
18.6; the Blood suite reported 458/458 and the `tests/live_multisession` suite
reported 274 passing tests. The gate also completed its PostgreSQL multi-session
reference schedules and four unique-conflict reference cases. `git diff --check`
passed. The gate results are separate from the historical private raw-recorder
snapshots described below.

## Evidence limits and provenance

The Python tests cover synthetic canonical commit and rollback streams,
fragmentation, coalescing, exact byte and record bounds, malformed frames,
truncation, trailing bytes, dispatch and transaction linkage, typed wait
identity, ticket correlation, publication ordering, recheck outcome, SQLSTATE,
Ready status, and run completion. Raw `RUN_END` mutations change the header
outcome alone, the payload outcome alone, each side to invalid codes, and both
sides together. Header/payload disagreement and unknown codes fail in the
decoder; a well-formed pair changed away from the earlier terminal outcome
fails full-stream validation. Fragmented delivery of a mismatched frame also
leaves the decoder and validator unusable for completion.

The #199 review supplied a reproduction using both historical combined
recorder snapshots at
`/tmp/bpg-199-combined.SD6nUxf/evidence/{commit,rollback}/events.v3.bin`.
Changing only the common-header outcome byte at frame-relative `[-35]` from
commit `1` to abort `2`, or abort `2` to commit `1`, left the payload outcome
at `[-8]` unchanged; the #198 decoder still accepted each stream. These
untracked snapshots are historical evidence and are not inputs to this test
suite. The regression tests construct and mutate their own canonical frames.
The earlier #198 split-point and strict-prefix EOF results show framing and
EOF rejection only; they did not check that duplicated outcome bytes agreed.
The new checks preserve that EOF contract: callers must still pass EOF to
`EventDecoder.finish()` and `EventValidator.finish()` to establish a complete
trace. EOF by itself does not validate recorder provenance or live behavior.

The decoder review also compared each v3 payload branch with its decoded
fields: common-header values and peers are retained or validated, payload
fields are mapped or checked, and common/payload reserved bytes are rejected
when nonzero. `RUN_END` was the only duplicated field where the parser had
replaced one copy before comparing it with the other.

The wire contract was read from the unmerged #197 reference at commit
`ab7030034c917bec04682706a1688de671f2f530`:
`tests/int4/unique_conflict_events.md`,
`tests/int4/unique_conflict_events.blood`, and
`tests/int4/unique_conflict_events_tests.blood`. That branch was fetched for
read-only inspection and was not merged into this worktree. The synthetic
receipt values in Python tests are fixtures; they are not extracted runtime
receipts.

The parent task supplied a disposable emitter based on the #197 recorder test
at main commit `e408626c988ff27af307f34635d1af9600997a35`. Its recorder test
namespace was renamed and an emitter entry point was appended. The probe ran
under `/tmp/bpg-198-combined.sq6WWIbk/probe/tests/int4/emit.blood` and emitted
the following raw recorder streams:

| Stream | Bytes | SHA-256 | Decoder + validator | Split points | Truncated prefixes rejected |
|---|---:|---|---|---:|---:|
| Commit | 944 | `9227491c62ad87c38ef85faefabf0cd172ed74528ce022cba4203baa1ef5923e` | accepted | 945 | 944 |
| Rollback | 876 | `dd0b80fce1332859b9dd022821420dfe4360389435ef055d92beac421c23a24e` | accepted | 877 | 876 |

Every two-fragment split point, including offsets zero and end-of-stream, was
validated. Every strict prefix shorter than each full trace failed at EOF.
The probe and binary files remain in the private temporary directory and are
not part of this PR. This proves these bytes from the real `Shared` plus WAL
simulator recorder path pass this decoder. It does not prove socket framing,
file-backed publication, or two live BloodPG connections.

All new files use the Python standard library and project-owned fixtures.
No pgrust code, fixtures, or generated translations were used. No
`LICENSE`, `COPYING`, or `NOTICE` file was present at the checked-out
base. This work adds no third-party implementation source. It does
not prove live socket behavior, two live BloodPG connections, PostgreSQL
equivalence, filesystem publication, recovery with sessions active, or
performance. No engine, CI, shared docs, or controller behavior changes here.
