# Fixed deadlock candidate driver

`deadlock_candidate.py` drives the fixed two-client BloodPG branch over three
already-connected private streams: physical SQL peers A and B, plus the merged
v2 owner-event stream. `run_deadlock_candidate(a, b, event)` returns all 11
parsed SQL captures, all 31 accepted event records, per-stream byte counts and
the controller timeline. A `DeadlockCandidateError` retains the partial
timeline for failed runs.

The driver does not create sockets, launch a server, create a database root,
start PostgreSQL, or compare the candidate with a PostgreSQL trace. Those
responsibilities belong to the separate process and reference integration.
It reuses the existing startup packet, bounded backend frame parser and simple
query response parser from `candidate.py`. It uses `deadlock_events.py` for
the fixed v2 decoder and incremental validator. It does not import the
unmerged PR #148 reference adapter or the v1 five-schedule event contract.

## Fixed schedule

The candidate sends these simple Query messages in this order:

| Operation | Peer | Query |
|---|---|---|
| A1 | A | `BEGIN ISOLATION LEVEL READ COMMITTED` |
| A2 | A | `UPDATE bloodpg_multisession.items SET value = 11 WHERE id = 1` |
| B1 | B | `BEGIN ISOLATION LEVEL READ COMMITTED` |
| B2 | B | `UPDATE bloodpg_multisession.items SET value = 201 WHERE id = 2` |
| A3 | A | `UPDATE bloodpg_multisession.items SET value = 111 WHERE id = 2` |
| B3 | B | `UPDATE bloodpg_multisession.items SET value = 222 WHERE id = 1` |
| B4 | B | `SELECT value FROM bloodpg_multisession.items WHERE id = 1` |
| B5 | B | `ROLLBACK` |
| B6 | B | `SELECT value FROM bloodpg_multisession.items WHERE id = 1` |
| A4 | A | `COMMIT` |
| B7 | B | `SELECT id, value FROM bloodpg_multisession.items ORDER BY id` |

There is no `SET` query and no reverse `R` control byte. B3 is sent only after
the v2 validator accepts A3's exact `BLOCKED` record. The driver can receive a
complete SQL reply before its owner events arrive. It keeps at most two such
captures, preserves each physical completion sequence, and authorizes
validation only after the matching `QUERY_DISPATCH` and `REPLY_READY` events.
During every startup and SQL Query write-readiness poll, it checks both SQL
sockets and the owner-event socket before attempting the next write, including
after short writes or `EAGAIN`. It rejects response bytes for a request whose
full packet has not been sent, including while its response context is already
installed. An A startup response can still arrive while B's startup packet is
being sent because A's full packet was already sent. The A3 reply remains
gated until B3 is fully sent, and premature owner dispatch events for any
unsent Query are rejected. It does not dispatch B4 until both deadlock UPDATE
replies and their matching `REPLY_READY` events have been validated. Readiness
on separate descriptors and a socket write are not atomic; the timeline
establishes poll observation order, not an absolute physical arrival timestamp.
The actual A3 and B3 socket completion order may vary; owner event sequence
remains independent chronology.

The event validator requires B to have the greatest runtime xid and be the
victim. The driver then requires B3 to return an error with ReadyForQuery `E`,
B4 to return `25P02` with ReadyForQuery `E`, B5 to return `ROLLBACK` with `I`,
and B6 to read baseline value `10` with `I` before A4. A3 must succeed, A4
must commit, and B7 must read exactly `(1, 11), (2, 111)` with an exact int4
RowDescription. The v2 publication receipt and RUN_END boundary are validated
by `deadlock_events.EventValidator`.

## Diagnostics and limits

The driver checks the stable error fields `S`, `V`, `C`, and `M` for B3 and
B4. For B3 these are `ERROR`, `ERROR`, `40P01`, and `deadlock detected`. For
B4 they are `ERROR`, `ERROR`, `25P02`, and `current transaction is aborted,
commands ignored until end of transaction block`.

The full parsed capture and raw backend frames are retained. Fields `D`, `H`,
`W`, `F`, `L`, and `R` are carried through as candidate evidence when present;
this driver does not compare them with PostgreSQL diagnostics or manufacture
Blood equivalents. PostgreSQL may choose either reference victim. The later
comparison layer must assess both engines against their permitted branch
outcomes rather than require identical victim selection.

## Manual testing guide

Run the isolated scripted socketpair controls, which include fragmented event
and backend frames, delayed regular and deadlock-pair sideband events, both
A3/B3 response orders, a missing dispatch event, early replies during an
unsent A2 write and after a partial A2 write, premature dispatch sideband for
unsent A2, a valid A startup response during B startup, an early waiter reply,
altered error fields, an event-sequence gap, exact descriptors and final rows,
simultaneous readable/writable B3 polls, a short B3 write with the final NUL
still pending, deadlines, Terminate, and EOF handling:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_deadlock_candidate.py' -v
```

Run the complete offline live-multisession Python controls:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_*.py' -v
```

Run the repository check with the pinned local tools:

```sh
BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
git diff --check
```

The full check exercises the existing default five PostgreSQL schedules and
offline controls. It does not launch a live BloodPG deadlock server because
process integration, the validated deadlock reference input and the server
command are outside this driver-core slice. No live BloodPG concurrency claim
follows from these socketpair tests.

## Provenance

The 11 query strings and expected PostgreSQL branch outcomes follow the
repository's two-row deadlock workload in `tests/pg_multisession/check.py` and
`tests/pg_multisession/README.md`. The physical peer ordinals, event count,
transaction identities and publication receipt follow the merged
`tests/live_multisession/deadlock_events.py` contract. The implementation uses
Python 3.10+ standard-library facilities and existing repository-local
transport/frame helpers. No pgrust code, fixtures, generated translations,
external services or production data are used.
