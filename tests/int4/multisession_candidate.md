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

## Holder disconnect v3 mode

The same executable has a separate holder-disconnect mode:

```text
holder-disconnect <terminate|socket-close> <fd_A> <fd_B> <fd_event> <empty_root>
reopen-holder-disconnect <ROOT> <CERTIFIED_END>
```

The first mode accepts an expected transport cause. The server verifies that
the observed cause matches it. For `terminate`, A sends exactly one PostgreSQL
Terminate packet. For `socket-close`, A closes its socket without sending that
packet. A must remain connected through its holder update reply. B performs
the conditional update only after A has started the conflicting transaction.
The candidate sends B2's actual `BLOCKED` record and enables A's disconnect
only after the whole frame has been written to the event socket. A input
buffered before that boundary, partial frontend input at EOF, a method
mismatch, and extra bytes in the same buffered frontend input as Terminate
fail the run. After an accepted A or B Terminate, the server continues to
observe that peer through the final output drain. Any later byte fails with
`TrailingAfterTerminate`, even when it arrives in a separate read. EOF after
Terminate is recorded once and the socket is deregistered; Terminate does not
require the controller to close its socket before the server can succeed. The
server keeps both peers and the event stream live for one bounded 50 ms poll
slice after both Terminate packets and queued output drain. The success barrier
then makes one last nonblocking read of both peers before checking reverse
event input and printing the certified-end marker.

The v3 owner stream follows
[`holder_disconnect_events.md`](holder_disconnect_events.md): six Query
dispatches, two actual BEGIN identities, the actual B2 blocked edge, A's
actual disconnected terminal event, the wake and accepted recheck, six actual
backend replies, the committed baseline, B3's validated publication receipt,
and RUN_END. The complete stream is 1,080 bytes. B2 must return `UPDATE 1`;
B3 must publish the receipt `(transaction 2, terminal LSN 5, end 12472)`;
B4 returns `(1,20),(2,200)`. The retained baseline is end 8304 with rows
`(1,10),(2,200)`.

At the baseline gate, the owner reads the locked control and WAL snapshot with
`linux_files.read_reopen_locked`, then passes those bytes to the v3 recorder.
That helper syncs WAL and control before reading. The recorder calls pure
`redo_apply.prepare` and decodes the committed catalog and heap. No repair is
applied at this baseline gate. Normal final verification and each explicit
reopen still use the existing repair and readback path.

The event descriptor remains monitored through B's Terminate and all queued
backend and event output. Reverse event input is rejected throughout the run,
including after RUN_END; the candidate performs a final nonblocking read at
the close barrier before it prints a certified-end marker. Keep the
controller's event write side open until the server closes the descriptor.

### Manual checks

Build both modes and run the focused Blood tests:

```sh
set -eu
build_dir=$(mktemp -d /tmp/bloodpg-holder-disconnect.XXXXXX)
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
  tests/int4/holder_disconnect_events_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release --offline \
  tests/int4/holder_disconnect_events_tests.blood --show-output
```

This checkout does not include the v3 Python controller; that controller is
owned by a separate workstream. A compatible private process driver creates
three `AF_UNIX/SOCK_STREAM` socket pairs and an existing empty root, passes
the server ends with `pass_fds`, and drives the six fixed queries. Require the
exact 21-record stream, all six backend responses, process exit zero, and
`MSL_CERTIFIED_END=12472`. Run
`reopen-holder-disconnect <root> 12472` twice and require
`MSL_RECOVERED_END=12472` each time. The controller also sends an early A
action before B2's BLOCKED record, a truncated frontend packet followed by
EOF, the opposite cause from the selected method, and a reverse event byte
after RUN_END. Each negative case must exit nonzero without a certified-end
marker. Use separate fresh roots for each case. The server implementation
was exercised with an ephemeral standard-library socket probe and the merged
v3 event validator; that probe is not part of this branch.

The standalone process regression also uses the controller worktree's
`tests/live_multisession/holder_disconnect_candidate.py` and tests both builds.
It runs both clean disconnect methods, then sends a separate NUL on A after
the observed `HOLDER_DISCONNECTED` event. If the server ignores it, the
controller continues through B3, B4, and B Terminate and the test fails on the
erroneous success marker. A second negative queues a separate NUL after B
Terminate and checks the final-drain rejection. A third sends a reverse event
NUL after RUN_END and requires rejection.
Run it with an extracted controller tree:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 \
  tests/int4/multisession_candidate_holder_disconnect_check.py \
  --normal "$build_dir/multisession-candidate" \
  --release "$build_dir/multisession-candidate-release" \
  --driver-dir "$driver_dir/tests/live_multisession"
```

`driver_dir` must contain the compatible v3 controller archive. The process
check creates only private `/tmp` roots and local socket pairs; it does not
start PostgreSQL. `scripts/check` does not run this process regression.

Run the project checks against private PostgreSQL 18.6 references with
`BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check`. That
command does not launch the v3 holder-disconnect candidate; run the process
driver above separately. Keep driver and database roots in `/tmp`.

These are finite local Linux checks for one fixed relation and one disconnect
schedule. They do not establish power-loss durability, storage-device fault
handling, multi-process sharing, or broader PostgreSQL compatibility.

### Recorded local validation

Using Blood 0.0.26 build `9278c48e` on Linux x86-64, the focused candidate
tests passed 6/6 and the holder-disconnect recorder tests passed 5/5 in both
normal and release builds. The candidate built successfully in both modes.

An ephemeral standard-library socket probe exercised both disconnect methods
against both builds. Each positive run validated all 21 records and 1,080
stream bytes, the six backend responses, certified end 12472, and two locked
reopens. Early Terminate, truncated EOF, a cause mismatch, and reverse event
input after RUN_END were each rejected by both builds without a certified-end
marker. The probe was temporary and is not included in this branch.

The v1 controller suite passed 16 tests, including the grant-before-NUL
boundary checks. The archived v2 controller suite passed 18 tests; the
normal and release deadlock process checks each passed with two reopens and
rejected a NUL queued after RUN_END. The uncached full command also passed
384 Blood tests, five PostgreSQL 18.6 multi-session reference schedules, the
v1 matched candidate schedules, the v2 deadlock process check, and the
remaining repository checks. That command does not launch this v3 mode.

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 scripts/check
```

On 2027-01-01, the terminated-peer drain repair built and passed the focused
candidate tests 6/6 and holder recorder tests 5/5 in both normal and release
builds. The standalone process regression passed both clean disconnect methods
in both builds, with two locked reopens per run. It rejected a separate A NUL
after the observed `HOLDER_DISCONNECTED`, a separate B NUL at the final drain,
and reverse event input after RUN_END, all without a certified marker. The
uncached PostgreSQL 18.6 `scripts/check` passed 384/384 Blood tests, five live
multi-session reference schedules, and the existing v1/v2 candidate and
repository checks. `git diff --check` passed. The v3 controller used for the
standalone process run remains in its separate worktree and is not included in
this branch.
