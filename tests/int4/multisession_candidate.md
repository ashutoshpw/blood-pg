# Locked two-client multi-session candidate probe

This entry connects the fixed five-schedule candidate driver to one BloodPG
`Shared` owner and the locked Linux publisher. It accepts two inherited
private Unix stream descriptors and one full-duplex owner-event stream. It
does not open a listener or remove the supplied root.

## Build

From the repository root on Linux with the pinned Blood 0.0.26 toolchain:

```sh
set -eu
build_dir=$(mktemp -d /tmp/bloodpg-candidate.XXXXXX)
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build \
  int4_probe.multisession_candidate.main --offline \
  -o "$build_dir/multisession-candidate"
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build --release \
  int4_probe.multisession_candidate.main --offline \
  -o "$build_dir/multisession-candidate-release"
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test \
  tests/int4/multisession_candidate_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release \
  tests/int4/multisession_candidate_tests.blood --show-output
```

The probe arguments after the executable are positional:

```text
<fd_A> <fd_B> <fd_event> <empty_root>
```

The root must already exist, be absolute, and be empty. A creates the fixed
database directory and acquires its exclusive lock before creating control,
WAL, and data files. It publishes and verifies the `(1, 10), (2, 200)` seed
before it reads SQL traffic.

The clean reopen mode is:

```text
reopen <ROOT> <CERTIFIED_END>
```

Both modes retain the root on success and failure. Each prints exactly one
stdout marker after its checks succeed:

```text
MSL_CERTIFIED_END=<decimal>
MSL_RECOVERED_END=<decimal>
```

## Live driver

Capture and validate a PostgreSQL 18.6 reference first:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/pg_multisession/check.py --live
```

Use the printed private evidence directory's `trace.jsonl` with
`tests/live_multisession/reference_trace.py`. The caller creates three
`AF_UNIX/SOCK_STREAM` socket pairs, passes the server ends with
`subprocess.Popen(..., pass_fds=(fd_A, fd_B, fd_event))`, and passes the
controller ends to `candidate.run_candidate(a, b, event, reference)`. The
caller owns the private root, process reaping, marker capture, and evidence
retention. The event descriptor is bidirectional; the controller sends one
`R` byte for each of the two wait chains.

The owner handles 59 Query packets: A receives 32 and B receives 27. It emits
59 `QUERY_DISPATCH`, 12 actual `TXN_BEGIN`, two actual five-record wait
chains, and one `RUN_END`, for 82 records. It sends no setup Query. The first
release Query is A ordinal 10 and the second is A ordinal 15; A ordinal 32 is
the literal `ROLLBACK`.

After B's actual `BLOCKED` record is fully written, the owner keeps polling
the event descriptor and buffers one valid `R`. It also buffers the complete
A release Query. The release's `QUERY_DISPATCH`, scheduler transition, and
SQL responses remain withheld until both inputs are present. This supports a
readable `R` arriving before the release Query is fully consumed from the
other socket. Each waiter resumes exactly once from its retained wait token.

Every backend response comes from `Shared.step`, `Shared.resume`, or
`Shared.resolve_publication` after the locked publisher accepts the exact
committed receipt. A waiting statement has no response. A pending publication
has no success response until receipt validation and resolution complete. The
owner verifies recovered final rows `(1, 11), (2, 200)` before printing the
certified-end marker.

After the 59th Query has been processed and its actual response queued, the
server writes `RUN_END`, closes the event stream after that frame is fully
sent, and continues reading both Terminate packets. The run is successful only
after both session streams close cleanly.

## WAL bound and limits

The current WAL file is capped at 1 MiB. The two-page baseline uses 8,304
bytes. Twelve reset changes and six changed workload commits add at most
`18 × 4,168 = 75,024` bytes, for a conservative total of 83,328 bytes and
965,248 bytes of remaining capacity. Read-only and no-change commits add no
page image. Capacity errors remain fail-closed.

This is local test evidence for the fixed relation and five schedules. It
does not establish broader SQL support, production listener behavior,
multi-process sharing, device failure behavior, host restart, or power-loss
durability. The event records are test-only owner observations and remain
separate from SQL-response comparison and clean-reopen evidence.

## Provenance

The Blood owner is original BloodPG test code using the repository's merged
shared-session and Linux publication APIs. The fixed SQL and event contracts
come from `tests/matched_multisession` and `tests/live_multisession`. A live
reference trace is produced by the repository harness against PostgreSQL
18.6; no PostgreSQL source, `pgrust` code, foreign fixtures, or generated
translation is included. The Python launch harness uses the Python standard
library and repository-local candidate driver.

## Deadlock v2 mode

The same executable has a separate fixed deadlock mode:

```text
deadlock <fd_A> <fd_B> <fd_event> <empty_root>
reopen-deadlock <ROOT> <CERTIFIED_END>
```

The fresh root must exist, be absolute, and be empty. The server holds the
exclusive database lock from fixture initialization through the real commit
and recovery verification. Its final rows are `(1, 11), (2, 111)`. The two
locked reopen invocations must both report the exact certified boundary.
Markers remain `MSL_CERTIFIED_END=<decimal>` and
`MSL_RECOVERED_END=<decimal>`.

The v2 event descriptor is output-only. There are no reverse `R` bytes. A3's
actual scheduler `BLOCKED` record must be fully written before the server will
dispatch B3, even if B3 bytes have already arrived on its SQL socket. The
controller sends B3 only after consuming that record. Owner events are flushed
before backend output; the A3 and B3 replies use independent socket queues and
may complete in either physical order. The server exits successfully only
after both Terminate packets and all backend and event output have drained.

The owner drives the fixed 11-query deadlock schedule in
[`deadlock_events.md`](deadlock_events.md). It records only actual
`Shared.step`, `Shared.resume`, and certified publication outcomes. B3 must
return `40P01`, B4 must return `25P02`, B5 must roll back, B6 must read `10`
while A remains open, and B7 must read `(1, 11), (2, 111)`. The real receipt
must be WAL transaction 2, terminal LSN 5, end 12472 before the publication
event and COMMIT success reply are queued.

### Manual live check

Build the executable and run the focused Blood suites in both modes:

```sh
set -eu
build_dir=$(mktemp -d /tmp/bloodpg-deadlock.XXXXXX)
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build \
  int4_probe.multisession_candidate.main --offline \
  -o "$build_dir/multisession-candidate"
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build --release \
  int4_probe.multisession_candidate.main --offline \
  -o "$build_dir/multisession-candidate-release"
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --offline \
  tests/int4/multisession_candidate_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release --offline \
  tests/int4/multisession_candidate_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --offline \
  tests/int4/deadlock_events_tests.blood
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release --offline \
  tests/int4/deadlock_events_tests.blood
```

The process driver for this slice is deliberately kept outside this branch.
The initial #152 positive run used repaired #151 commit
`86889b822ac8d497cc26b5e30c34d310b4235f94`. The late-input regression below
uses the newer #151 commit `7b611f51d5fc4cb394942ef9694adaa20ed011af`, which
retains partial failure evidence. Extract it into a private temporary
directory:

```sh
driver_dir=$(mktemp -d /tmp/bloodpg-deadlock-driver.XXXXXX)
git archive 7b611f51d5fc4cb394942ef9694adaa20ed011af | tar -x -C "$driver_dir"
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s "$driver_dir/tests/live_multisession" \
  -p 'test_deadlock_candidate.py' -v
PYTHONDONTWRITEBYTECODE=1 python3 \
  tests/int4/multisession_candidate_deadlock_check.py \
  --normal "$build_dir/multisession-candidate" \
  --release "$build_dir/multisession-candidate-release" \
  --driver-dir "$driver_dir/tests/live_multisession"
```

For each binary, create three `socket.socketpair()` values and an existing
empty temporary root. Pass the server socket descriptors to
`<binary> deadlock fd_A fd_B fd_event root` with `pass_fds`, then call
`deadlock_candidate.run_deadlock_candidate(a, b, event)` on the controller
sockets. Require 11 captures, 31 accepted events, final rows
`(('1', '11'), ('2', '111'))`, process exit 0, and the certified marker.
Run `<binary> reopen-deadlock root 12472` twice and require the recovered
marker both times. The standalone check above runs this sequence for both
builds, then queues a NUL on the event socket immediately after the controller
receives the final B7 `RUN_END` record and before it sends Terminate. It
requires that the NUL was accepted by the still-open socket, the candidate
exits nonzero, and no certified-end marker is printed. The event socket stays
monitored until both Terminate packets and all output have drained; a final
nonblocking read rejects any late input already queued at that barrier. Keep
the driver extraction and database roots in `/tmp`; do not add the driver to
this branch.

The archived driver's negative controls cover fragmented events and backend
frames, both A3/B3 reply orders, delayed sideband data, early waiter replies,
missing dispatch events, changed SQLSTATEs, event sequence gaps, deadlines,
Terminate, and EOF. Candidate-side failures must withhold the success marker
for nonempty roots, invalid descriptors, unexpected v2 event input, bad SQL,
late event input, and a mismatched reopen boundary. Receipt drift is rejected
by the Blood event test. A live filesystem publication failure is not injected
by this checker.

These are local BloodPG integration checks with the fixed controller contract.
They do not compare the BloodPG deadlock run with a live PostgreSQL deadlock
trace and do not establish broader SQL support, multi-process sharing, device
failure behavior, or power-loss durability.
