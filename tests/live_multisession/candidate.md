# Candidate multi-session driver core

`candidate.py` drives the fixed five-schedule BloodPG workload over three
already-connected private Unix streams: physical SQL peers A and B, plus the
v1 owner-event stream. It consumes an already-validated PostgreSQL reference
trace and calls the existing matched-workload comparator after the complete
candidate run.

This slice deliberately has no executable build command, process launch, CLI,
database-root creation, or fresh-fixture setup. The owner initializes the
seeded fixture once in its empty private root before accepting SQL. The
controller therefore sends exactly 59 Query packets: the 12 reset UPDATEs
plus 47 scheduled operations. It sends no setup or observer queries.

## API and ownership

The current entry point is a Python API. The caller must pass the result of
`reference_trace.extract_reference_trace()` and three distinct connected
`AF_UNIX/SOCK_STREAM` sockets:

```python
from pathlib import Path
import candidate
import reference_trace

reference = reference_trace.extract_reference_trace(Path("reference/trace.jsonl"))
result = candidate.run_candidate(a_stream, b_stream, event_stream, reference)
```

The caller owns socket creation and closure, the candidate process, its private
root, process reaping, and writing returned evidence to disk. The driver
temporarily switches all three sockets to nonblocking mode and restores their
original timeout settings on exit. It writes the exact synthetic startup,
Query, and Terminate packets, reads the 82 event records and SQL responses,
and requires EOF on all three server ends. On failure it raises
`CandidateError` with the append-only partial controller timeline attached;
the caller must preserve that timeline and stop/reap the process.

The future process wrapper must document the executable entry and build
command, the A/B/event inherited-FD argument order, and the fresh-root setup
contract. It must seed `bloodpg_multisession.items` with `(1, 10)` and
`(2, 200)` before client Query traffic, expose relation OID `16400` and stable
row identity `1` to the event encoder, and add no setup Query to the event
stream. The event descriptor is full duplex. After receiving an A release
Query, the server must hold its processing and withhold that release's forward
`QUERY_DISPATCH`, later owner events, and SQL replies until it reads exactly
one reverse `R` byte. The controller sends one such byte for each of the two
wait chains, in fixed schedule order. These test-control bytes do not alter the
v1 forward event records. While holding the Query, the server must keep reading
the event descriptor so the bounded handshake can complete. The server must
keep accepting both Terminate packets after emitting `RUN_END`; the event
writer closes immediately after that frame. The driver does not guess or bind
those process-specific details.

## Bounds and barriers

The controller polls A, B, and the event descriptor together under absolute
monotonic deadlines. It does not renew a deadline when another descriptor
becomes readable. Event data goes through the existing `EventDecoder` and
`EventValidator`. Backend frames are capped at 1 MiB, one Query response at
2 MiB, each SQL peer stream at 16 MiB, each SQL string at 4 KiB, and the event
stream at its existing 8 KiB contract. A single response allows at most 64
backend frames. The reverse event control direction allows exactly two bytes,
one `R` grant per fixed wait chain.

Every owner `QUERY_DISPATCH` must follow a fully written Query packet in the
fixed plan. The two A releases require a validated B `BLOCKED` record. The
controller checks B readiness before every partial or final A release write,
fully sends the release Query, and drains both SQL peers plus forward event
input before calling `mark_release_sent()`. At every low-level attempt to send
`R`, after the test injection seam and immediately before the raw socket write,
it checks A, B, and event input again, including retries. It rejects any input
observed at those checks: A release response bytes, waiter bytes, owner events,
or incomplete event-frame prefixes after `BLOCKED`. This includes a prefix
coalesced with the `BLOCKED` frame. The controller clears the pending grant
only after `R` is fully written.

The controller proves that it observed no input through the complete A release
Query and at each `R` send attempt. Separate sockets cannot establish atomic
cross-stream ordering. The server must independently hold release processing,
forward events, and SQL replies until it receives `R`. Once the write returns,
the controller accepts legitimate fast response and event fragmentation. It
retains the full responses and compares their raw frame bytes with the
validated reference UPDATE before `accept_waiter_response()` and before B's
COMMIT can be sent. Both release and waiter completion orders remain recorded
as observed. The complete 47-response workload still passes through
`compare_paired_workloads()` at the end.

After all 59 Query responses complete, the controller sends Terminate on A
and B before waiting for event or client EOF. It accepts a valid `RUN_END` and
event EOF that arrived while the final SQL response was being drained. It
requires exactly 82 validated records, both waiter acceptances, 12 reset
captures, 47 workload captures, and clean EOF on both session streams.

## Offline controls and live-evidence boundary

Run the focused Python standard-library suite with:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_*.py' -v
```

`test_candidate.py` uses socketpairs, the existing synthetic reference-trace
builder, and the existing valid event-stream builder. It checks a complete
59-query/82-event controller run, both post-release response orders, partial
release writes, same-poll B readiness, early waiter and A release response
bytes on both wait chains, all-peer and partial-event injection at each `R`
send boundary including a retry, coalesced and synchronized later partial event
prefixes before a grant, valid event fragmentation before `BLOCKED` and after a
grant, exactly two reverse grants with no duplicate SQL replies, raw reset and
waiter comparisons, exact startup frames, unsolicited bytes, and absolute
deadline behavior. These controls do not start Blood or establish a real
blocker, publisher, wake, isolation result, or live BloodPG behavior.

After the server entry and its inherited-FD contract land, the process wrapper
can pass its connected sockets to `run_candidate()`. Only that run can provide
live candidate evidence. The PostgreSQL trace and these offline tests remain
separate inputs and must not be reported as live BloodPG evidence.
