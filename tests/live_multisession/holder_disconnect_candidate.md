# Fixed holder-disconnect candidate driver

`holder_disconnect_candidate.py` drives the fixed two-client BloodPG holder-
disconnect schedule over three already-connected private Unix stream sockets:
SQL peer A, SQL peer B, and the v3 owner-event stream. The caller retains
ownership of B and the event socket. In `expected_method="socket-close"`, the
driver closes the supplied A socket itself; that descriptor is consumed and
must not be polled or restored by the caller afterward.

```python
run_holder_disconnect_candidate(
    session_a,
    session_b,
    event_stream,
    *,
    expected_method="terminate",  # or "socket-close"
    startup_timeout=10.0,
    query_timeout=20.0,
    run_timeout=180.0,
    shutdown_timeout=10.0,
)
```

The function returns six `QueryCapture` values, all 21 accepted v3 events, the
certified end, final rows, byte counts, disconnect completion flags, and an
append-only transport/event timeline. A
`HolderDisconnectCandidateError.timeline` preserves the partial timeline on
failure. The driver uses the existing startup packet, backend frame decoder,
and SQL response parser from `candidate.py`; schedule and v3 gates stay local
to this driver.

The driver does not create sockets, launch a process, create a database root,
start PostgreSQL, or compare a BloodPG run with a reference. Pass only private
AF_UNIX `SOCK_STREAM` sockets already connected to a candidate process.

## Fixed schedule and gates

Exactly six simple Query packets are sent, with no reverse event-stream
control bytes:

| Operation | Peer | SQL | Required response and gate |
|---|---|---|---|
| A1 | A | `BEGIN ISOLATION LEVEL READ COMMITTED` | `BEGIN`, Ready `T`; matching dispatch, begin, and reply events |
| A2 | A | `UPDATE bloodpg_multisession.items SET value = 11 WHERE id = 1` | `UPDATE 1`, Ready `T`; matching dispatch and reply events |
| B1 | B | `BEGIN ISOLATION LEVEL READ COMMITTED` | `BEGIN`, Ready `T`; matching dispatch, begin, and reply events |
| B2 | B | `UPDATE bloodpg_multisession.items SET value = 20 WHERE id = 1 AND value = 10` | Wait for its validated `BLOCKED` edge, disconnect A, then require `UPDATE 1`, Ready `T`, and the committed baseline event |
| B3 | B | `COMMIT` | Send only after B2's response and baseline are validated; require `COMMIT`, Ready `I`, and the matching publication receipt |
| B4 | B | `SELECT id, value FROM bloodpg_multisession.items ORDER BY id` | Require an exact int4 row descriptor and rows `(1,20),(2,200)`, Ready `I` |

For every query, the SQL capture is authorized only after its response, matching
`QUERY_DISPATCH`, and matching `REPLY_READY` have all been validated. The
driver buffers a valid response if its sideband arrives later. It does not
send a later query while the prior capture is awaiting event authorization.
The v3 validator enforces the full 21-record chronology, including A2/B2
identity, the blocked/recheck chain, baseline end `8304` with rows
`(1,10),(2,200)`, publication receipt `(transaction 2, terminal LSN 5, end
12472)`, and `RUN_END` at end `12472`.

After B4, the driver sends B's Terminate and requires B EOF. In `terminate`
mode it also requires A EOF before shutdown completes. A's EOF is observed
while B and the event stream continue to be polled; B3 and B4 do not wait for
it. In `socket-close` mode, the driver sends no A Terminate, closes A after an
immediate active-reader check, and never polls or restores A afterward.

The controller uses nonblocking sockets, absolute per-operation deadlines
capped by one run deadline, bounded partial writes, and readiness checks of
all active input streams before each write attempt. Polls, immediate pre-write
checks, and pre-close drains pass the same operation deadline and injected
clock into both backend and event receive loops. Repeated `InterruptedError`
cannot keep a receive or action guard alive past that deadline. It rejects
reply bytes for a request whose packet has not been fully sent, unsent-query
dispatch events, unsolicited bytes, premature B2 bytes, and a
`HOLDER_DISCONNECTED` event observed before the selected physical action is
complete. Backend frames are limited to 1 MiB, each response to 2 MiB, each
SQL stream to 16 MiB, SQL text to 4 KiB, and the v3 stream to 8 KiB. Reads are
handled in chunks of at most 4 KiB.

## Manual testing guide

Run the scripted socketpair controls for both disconnect methods. They cover
the exact six queries and replies, fragmented startup/backend/event frames,
an A startup response while B startup is being written, queued A2 bytes before
B1, partial writes and EAGAIN, premature B2 bytes and disconnect events,
delayed legal sideband, B progress before A EOF, socket-close descriptor
ownership, event-prefix retention before a malformed coalesced frame, partial
timelines, and final Terminate/EOF handling:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_holder_disconnect_candidate.py' -v
```

Run the existing v2 deadlock candidate controls to verify the shared
nonblocking transport refactor:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_deadlock_candidate.py' -v
```

Run the existing live BloodPG deadlock replay against a fresh PostgreSQL 18.6
trace. This checks the existing deadlock process integration; it does not run
the holder-disconnect driver:

```sh
evidence_parent=$(mktemp -d)
reference_dir="$evidence_parent/deadlock"
candidate="$evidence_parent/shared-candidate"
BLOOD=/home/ashutosh/.blood/blood
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/pg_multisession/check.py --deadlock \
  --evidence-dir "$reference_dir"
"$BLOOD" build int4_probe.multisession_candidate.main --offline \
  -o "$candidate"
PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/int4/multisession_candidate_check.py --deadlock \
  "$candidate" "$reference_dir/trace.jsonl"
```

Run the uncached repository check with the pinned local tools:

```sh
BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
git diff --check
```

## Evidence limits and provenance

The socketpair controls use scripted peers. They validate controller ordering,
framing, response parsing, event gating, and descriptor handling; they do not
prove a real BloodPG blocker, real disconnect behavior, or that the event
producer read its baseline from locked committed control/WAL state. The SQL
stream can check that the v3 event reports the fixed baseline and publication
values, but it cannot independently establish their storage provenance.

Readiness on separate descriptors gives controller observation order, not a
physical timestamp ordering across the SQL and event streams. An event or B2
reply that is already observable at a pre-write or pre-close check is rejected
before the physical action. The socket interface cannot prove when bytes that
arrive between a final readiness check and a write became physically
available.

No live BloodPG holder-disconnect process integration or v3 owner producer is
included here. `scripts/check` runs the existing live reference and deadlock
checks when `PG_BIN` is set, but those checks are not a live run of this
controller. A live holder-disconnect claim requires a separate integration
that supplies the v3 event stream and verifies event provenance.

The fixed schedule follows the repository's holder-disconnect reference in
`tests/pg_multisession/` and the v3 contract in
`holder_disconnect_events.py`. The implementation uses Python 3.10+ standard
library facilities and repository-local candidate helpers. It includes no
third-party engine code, generated translations, production endpoints, user
data, or real secrets.
