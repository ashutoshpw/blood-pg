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
