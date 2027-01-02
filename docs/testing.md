# Reproduction and fault model

Use an unprivileged Linux x86-64 account with C compiler, make, bison, flex, zlib headers, curl and bzip2. From the repository root in a fresh shell build the reference separately.

```sh
set -eu
root=$(mktemp -d)
export PG_BIN="$root/pg/bin"
(
  cd "$root"
  curl -fsSLO https://ftp.postgresql.org/pub/source/v18.6/postgresql-18.6.tar.bz2
  echo '555610c24d53e4316da5b7d3fc25c279d96856d5e0e23ee308c328c5fa881d9f  postgresql-18.6.tar.bz2' | sha256sum -c -
  tar xjf postgresql-18.6.tar.bz2
  cd postgresql-18.6
  ./configure --prefix="$root/pg" --without-icu --without-readline
  make -j4
  make install
)
"$PG_BIN/postgres" -V
"$PG_BIN/pgbench" -V
scripts/check
```

Local M0 smoke used make -j6, initdb -E UTF8 --locale=C -A trust in a private temporary directory, listen_addresses empty, a private socket directory and UTC. A psql -X query returned 180006, fsync on, synchronous_commit on and integer 1. Server stopped cleanly. This proves only oracle availability. Never use ambient PG service settings or an existing cluster. Trust is test-only inside the private directory. No insecure network listener. CI runs the offline path, including private Unix socket tests. Live PostgreSQL checks require the separate reference build.

## M4 multi-session reference

`scripts/check` always runs the [offline controls](../tests/pg_multisession/README.md)
for protocol responses, blocker identity and deadlines. Hosted CI uses this
path. With the PostgreSQL 18.6 `PG_BIN` above, the script also tests delayed
startup, lost readiness confirmation and shutdown before success reporting.
It then runs the five reference schedules and prints the private evidence
directory. Each live invocation retains its own stopped cluster and trace.
The [reference adapter](../tests/live_multisession/reference_trace.md) then
validates that run's raw frames and maps 47 operations, 12 reset updates
and two blocker observations. To repeat just that check, run
`python3 tests/live_multisession/reference_trace.py --trace "$reference_dir/trace.jsonl"`
with `reference_dir` set to the printed evidence directory.

With or without `PG_BIN`, run
`python3 -m unittest discover -s tests/live_multisession -v` to repeat
the offline reference and [event stream](../tests/live_multisession/events.md)
tests included in `scripts/check`. The synthetic event stream exercises
the release and reply rules without opening BloodPG connections.

Inspect `trace.jsonl` for the two exact blocker observations, `UPDATE 0` after
holder commit, `UPDATE 1` after rollback and Repeatable Read error `40001`.
Check that cleanup completed without errors and `data/postmaster.pid` is absent.
The reference trace describes PostgreSQL. The Linux comparison below runs
the same schedules on BloodPG.

## M4 unique-conflict PostgreSQL reference

With `PG_BIN` set to the private PostgreSQL 18.6 build above,
`scripts/check` runs the separate unique-conflict reference after the existing
five-schedule trace validation. It creates a new private evidence directory
and reports that path independently; the five-schedule `reference_dir` and
`trace.jsonl` remain unchanged.

To reproduce only this reference, use the `PG_BIN` exported above, create a
private parent directory, and pass a new child path to the harness. The guard
stops before startup if `PG_BIN` is unset:

```sh
: "${PG_BIN:?export PG_BIN to the private PostgreSQL 18.6 bin directory above}"
evidence_parent=$(mktemp -d)
unique_dir="$evidence_parent/unique-conflicts"
python3 tests/pg_multisession/check.py --unique-conflicts \
  --evidence-dir "$unique_dir"
```

The run retains `summary.json` and `unique-conflicts-trace.jsonl` with its
stopped private cluster. It covers equal-value inserts and updates against the
named PostgreSQL unique constraint, with holder commit and rollback cases,
plus duplicate equal values in the unconstrained control relation. This is
PostgreSQL 18.6 reference evidence only; it does not establish unique
constraint enforcement by BloodPG. The hosted Linux checks run without
`PG_BIN` and do not execute this live reference.

## M4 response comparison

Run `python3 -m unittest discover -s tests/matched_multisession -v` to
inspect the [comparator tests](../tests/matched_multisession/README.md).
They also run in `scripts/check` with or without `PG_BIN`. The tests use
synthetic responses and require no server or saved trace.

For each Read Committed recheck, B must send its update before A sends
COMMIT or ROLLBACK. Either response may arrive first. The comparator
ignores file, line and routine fields only in PostgreSQL diagnostics.
The live driver must separately identify the blocker and correlate the
wake with the original request.

## M4 two-client transport

On Linux, `scripts/check` runs the [two-client probe](../tests/int4/multiplex.md)
without a PostgreSQL installation. One Blood process serves two inherited
Unix sockets. The controller checks startup and literal `SELECT 42` replies
byte for byte. It requires B to finish while A has an incomplete startup,
an incomplete query or a blocked send. Two EOF cases check cleanup and
delivery of a completed reply. These checks cover transport only.

On Linux the same suite runs two more probes without `PG_BIN` or external
services. Each guide includes standalone build and run commands.

* The [rollback smoke](../tests/int4/multisession_socket.md) runs seven SQL
  queries on two sockets sharing one in-memory owner. The controller checks
  15 events, including B waiting on A. After sending A’s rollback query it
  withholds the grant for 200 ms and checks both clients and the event stream
  for early output. The server requires the grant before applying rollback.
  B rechecks its predicate, returns `UPDATE 1` and rolls back. A reads 10.
  Run `python3 tests/int4/multisession_socket_tests.py` for the controller
  regressions. The finite hold cannot prove atomic ordering across sockets.
* The [Linux publisher](../tests/int4/multisession_linux.md) runs four
  real-file cases without sockets. Each case checks rows and the certified
  WAL boundary in two independent reopen processes and compares the repaired
  file images. These checks leave concurrent client recovery and power loss
  unverified.

## M4 Linux publication interruption

On Linux, `scripts/check` runs all four publication-only boundaries and both
publication-to-repair cases, regardless of `PG_BIN`. It also runs one focused
discovery over `test_*.py`, so the publication and repair controls run once each.
It separately discovers the ten focused startup-repair controller tests in
`tests/int4/test_multisession_startup_repair_check.py`.
The normal publication builder copies the relevant workspace members to a
private temporary directory, instruments exact source anchors there, and builds
offline with pinned Blood 0.0.26. A second recovery-only builder stages the
repair probe with the same compiler and profile.

After those six direct cases, the gate builds the locked startup candidate in
the normal profile and runs its `after_marker_sync` and `post_reply` handoffs.
It reuses the already staged normal publication and repair probes, and runs
independently of `PG_BIN`. The `after_marker_sync` run also executes all eight
startup and gate negative controls. Before either boundary, the controller
checks the candidate's single-lock source lifetime and injected cleanup failure
paths. Its startup runs use private copies, leaving the original publication and
repair cases intact.

After startup admission, the gate builds another normal startup candidate with
`repair_build.py --startup-candidate`. The startup-repair controller receives
the existing publication probe, existing recovery-only probe, and this staged
startup-repair probe in that order. It runs `after_marker_sync` and `post_reply`.
The recovery-only probe stays in the existing publication-to-repair handoff;
the new startup candidate performs repair while clients are pending Startup;
the publication probe performs both clean reopens after the stopped startup
child is killed. At the `P` marker the candidate waits for `p`, then stops after
its first complete 1,021-byte data write and before `R` or either Startup
response. These calls are in the Linux block and do not depend on `PG_BIN`.

The four `check.py` cases reopen each post-publication root directly. The two
`repair_check.py` cases use separate roots after `after_marker_sync` and
`post_reply`: they first create a clean reference, deliberately dirty the
published data file, stop a repair process after its first capped write, then
check lock refusal and two clean reopens of the actual root against that
reference. These cases repeat two publication boundaries to exercise a
different recovery path; they do not replace the direct publication-only
reopens. Neither builder nor controller depends on PostgreSQL or `PG_BIN`.

To repeat the normal gate alone from the repository root:

```sh
set -eu
build_dir=$(mktemp -d /tmp/bloodpg-multisession-interrupt.XXXXXXXX)
trap 'rm -rf "$build_dir"' EXIT
export BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/linux_multisession_interrupt -p 'test_*.py' -v
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/build.py "$build_dir/probe"
echo 'Running four publication-only multi-session interruption cases'
python3 tests/linux_multisession_interrupt/check.py "$build_dir/probe"
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/repair_build.py "$build_dir/repair-probe"
echo 'Running two publication-to-repair multi-session interruption cases'
python3 tests/linux_multisession_interrupt/repair_check.py \
  "$build_dir/probe" "$build_dir/repair-probe"
"$BLOOD" build int4_probe.multisession_startup_candidate.main --offline \
  -o "$build_dir/startup-candidate"
PYTHONDONTWRITEBYTECODE=1 python3 \
  tests/int4/multisession_startup_candidate_check.py \
  --normal-only \
  --publication-normal "$build_dir/probe" \
  --repair-normal "$build_dir/repair-probe" \
  --candidate-normal "$build_dir/startup-candidate"
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/int4 -p 'test_multisession_startup_repair_check.py' -v
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/repair_build.py \
  --startup-candidate "$build_dir/startup-repair-candidate"
echo 'Running two pending-startup repair interruption cases'
PYTHONDONTWRITEBYTECODE=1 python3 \
  tests/int4/multisession_startup_repair_check.py \
  "$build_dir/probe" "$build_dir/repair-probe" \
  "$build_dir/startup-repair-candidate"
```

The first controller call retains the existing four publication-only cases. The
repair controller defaults to both repair cases and prints a separate evidence
directory for each. The shared gate uses only the normal profile. To run the
release companion locally as a separate check, add:

```sh
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/build.py --release "$build_dir/probe-release"
python3 tests/linux_multisession_interrupt/check.py "$build_dir/probe-release"
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/repair_build.py --release "$build_dir/repair-probe-release"
python3 tests/linux_multisession_interrupt/repair_check.py \
  "$build_dir/probe-release" "$build_dir/repair-probe-release"
```

The controller defaults to one run at each boundary:

| Event | B3 reply at stop | Allowed locked reopens |
|---|---|---|
| `before_marker_write` | None | End 8304, rows `(1,10), (2,200)` |
| `after_marker_write` | None | End 8304 with baseline rows, or 12472 with `(1,10), (2,201)`; both reopens must agree |
| `after_marker_sync` | None | End 12472, rows `(1,10), (2,201)` |
| `post_reply` | Full COMMIT and ReadyForQuery `I` | End 12472, rows `(1,10), (2,201)` |

Every outcome rejects A's uncommitted row `(1,11)`. Each run checks that a
second opener is refused while the stopped owner holds the exclusive lock,
then verifies two locked reopens and stable control, WAL, and repaired data
images. The recorded local run observed end 12472 after marker write; both
allowed outcomes remain in the contract.

The repair cases preserve the publication result before modifying its data
file. `after_marker_sync` stops before a B3 reply; `post_reply` stops after the
complete COMMIT and ReadyForQuery `I` reply. Both require certified end 12472
and rows `(1,10), (2,201)`. The repair child then stops after a 1,021-byte data
write. Two subsequent clean reopens must reproduce the independent clean
reference image, while the uncommitted A row `(1,11)` remains absent.

The controller captures private per-case evidence and prints its path. On a
local failure it preserves the full run root and attempts a failure manifest.
The shared script's exit trap removes its staged binary directory; controller
evidence lives in separate temporary directories. The GitHub workflow does not
upload those directories, so they are not retained after the hosted runner is
removed.

These are process interruptions with the Linux kernel and page cache running.
They do not establish host-reset behavior, power-loss behavior, media
durability, or failed-I/O handling. The controller kills the interrupted
server and checks a separate locked reopener; it does not test the normal
general server startup path or authentication. The fixed candidate does exercise
synthetic two-peer startup admission after verified recovery under the exclusive
database lock. Its lock observations are finite samples at P, R, and Q; the
source regression separately checks the one-descriptor lifetime through replies
and sideband EOF. This does not establish a general listener or online repair
contract. The startup-repair stop occurs before either client is admitted, so
it does not exercise active SQL sessions during repair. Concurrent online
repair remains unverified, and M4 step 2 remains open.

## Matched Linux schedules

On Linux with PostgreSQL 18.6 configured through `PG_BIN`, `scripts/check`
uses the same fresh reference trace for the [file-backed candidate](../tests/int4/multisession_candidate.md).
To repeat with a retained trace, build the executable using that guide and run
`python3 tests/int4/multisession_candidate_check.py "$server" "$reference_dir/trace.jsonl"`.
Without `PG_BIN`, the standard suite skips this live comparison.

The [wrapper](../tests/live_multisession/process_wrapper.py) prints a private
evidence directory. Inspect `run.json` for the two-client comparison, 47
workload replies, 12 resets and 82 owner events. Both Read Committed waits
require a matching blocker before release. The waiter updates zero rows
after holder commit and one after rollback. The Repeatable Read conflict
returns `40001`.

The SQL report covers the candidate process only. The check then parses
`server.stdout` and runs two independent clean reopens of `candidate-root`.
Each verifies the final rows and certified WAL end. The check compares lock,
control, WAL and data bytes across reopens and prints success only after both.
A successful SQL report alone cannot establish recovery after interruption.

### Matched Linux deadlock

With the same Linux and `PG_BIN` prerequisites, `scripts/check` captures a
second private PostgreSQL 18.6 trace for the two-row deadlock. To replay it
with the same executable, run
`python3 tests/int4/multisession_candidate_check.py --deadlock "$server" "$deadlock_dir/trace.jsonl"`.
The two trace formats are separate. The [process wrapper](../tests/live_multisession/deadlock_process.md)
validates the reference before starting BloodPG. Its `run.json` includes
process cleanup and both locked reopens. Inspect `comparison.json` for the
[11 response roles](../tests/live_multisession/deadlock_comparison.md),
both wait edges, the victim's `40P01` and subsequent `25P02`, rollback,
baseline read before survivor commit and final rows. PostgreSQL may abort
either participant. BloodPG aborts B. Each engine must produce the final rows
for its own survivor. The PostgreSQL-only diagnostics remain in the evidence.

### Matched Linux holder disconnect

With `PG_BIN` set on Linux, `scripts/check` captures a fresh PostgreSQL 18.6
trace for each method and runs the file-backed BloodPG server against it.
To run these checks separately from the repository root, set `BLOOD` to
the pinned executable and `PG_BIN` to the private reference bin directory.

```sh
set -eu
work=$(mktemp -d)
"$BLOOD" build int4_probe.multisession_candidate.main --offline -o "$work/server"
for method in terminate socket-close; do
  python3 tests/pg_multisession/check.py --holder-disconnect "$method" --evidence-dir "$work/$method"
  python3 tests/int4/multisession_candidate_check.py --holder-disconnect "$method" \
    "$work/server" "$work/$method/trace.jsonl"
done
```

The [process wrapper](../tests/live_multisession/holder_disconnect_process.md)
prints the private evidence directory. Inspect `run.json` for the trace
snapshot hash, process outcome and both reopen attempts. See `comparison.json`
for the [six response roles](../tests/live_multisession/holder_disconnect_comparison.md)
and the two baseline sources.

PostgreSQL must show B waiting directly on A in two confirmed lock samples
before teardown intent. BloodPG reports the blocked update before the
controller sends Terminate or closes A. The server records the observed
cause, wake and predicate recheck. Before B commits, PostgreSQL observer O
reads (1,10) and (2,200). BloodPG reads that baseline from locked control
and WAL using pure redo after synchronizing the files. After B commits,
compare O’s final rows with B’s SELECT of (1,20) and (2,200).
The candidate must exit cleanly and recover certified end 12472 twice with
stable file images. These clean reopens do not exercise interrupted publication
or repair. The [standalone process regression](../tests/int4/multisession_candidate.md#manual-checks)
also checks trailing input within the bounded drain window.

## Differential gates

Use identical fresh fixtures, role, search_path, UTC, DateStyle, encoding, collation and deterministic seeds. Verify server_version_num before capture. Store raw frames and normalized transcripts separately. Compare message order, descriptor fields, bytes, NULLs, row multiplicity, tags, notices, severity, SQLSTATE, message, detail, hint, position, constraint identity, transaction status and next command. Sort only explicitly unordered results. Remap volatile IDs consistently, retaining originals. Require a reviewed reason for every exclusion. Run PG src/test/regress and src/test/isolation subsets against both endpoints, list all skipped cases and expand to full suites. Never regenerate expected output from BloodPG.

Generate boundary values, byte splits, malformed lengths, UTF-8 positions, codec round trips, equivalent expressions and transaction sequences. Shrink failures and retain seed, input, event order and both transcripts. Compare permitted sets for nondeterministic histories. Exercise dirty reads, own writes, phantom and write skew schedules, lost updates, deadlock, cancellation, uniqueness races and snapshot retention across vacuum. Assert no leaked locks, pins or waiters.

## Failure gates

Model process death separately from power loss. Kill the real process before and after each persistence and response boundary. Model volatile versus stable bytes, reordered writes before barriers, short writes, partial sectors, failed sync, ENOSPC, EIO, rename and directory persistence. Successful barriers persist all covered writes on an honest device. Lying hardware and permanent media loss require separate redundancy. Save seeds, schedules, disk images and an independent client acknowledgment ledger.

Enumerate short schedules exhaustively, then seeded longer interleavings. Crash again during redo. Acknowledged durable transactions must survive every restart, aborted transactions must be absent, and a disconnected in-flight transaction may be wholly present or absent. Verify index/heap agreement, catalog integrity and repeatable recovery. Reject ambiguous corruption and fence writers after uncertain flush failure. A fake device cannot establish hardware durability. Require real filesystem restart and controlled power-loss evidence before operational claims.

## M2 post-startup replay

Blood 0.0.26 requires local path dependencies to be workspace members and the compiler pin to live at the workspace root. Run `scripts/check` from the root to check and test all members, validate the oracle, build the test adapter in a temporary directory, compare its outputs and run the benchmark contract suite. Set `PG_BIN` as above for fresh reference captures. Hosted CI uses checked-in fixtures.

The original BloodPG adapter reads at most 4,096 bytes of synthetic protocol 3.0 frames from stdin. It assumes UTF-8 and an idle session after startup. It requires a final Terminate without trailing input. Invalid frames, invalid UTF-8, incomplete input and unsupported SQL fail locally. Only incomplete unary signs produce recoverable SQL errors. The test checks these failure boundaries separately.

Compare the complete output stream byte for byte with the nine PostgreSQL 18.6 cases. For each ErrorResponse only, require the captured S/V/C/M/P/F/L/R layout and remove PostgreSQL's C file, line and routine (F/L/R) from the expected bytes, recomputing the length. Those fields describe PostgreSQL's scanner implementation. Keep the original captures unchanged. All severities, SQLSTATE, messages, positions, ReadyForQuery bytes and successful responses remain exact. This checks sequential dispatch and recovery within one process. It does not exercise startup, transport, transaction state or driver behavior.

## M2 private socket check

Run `scripts/check` with the same Blood and optional `PG_BIN` settings as above. The
[test controller](../tests/int4/socket_check.py) creates Unix socket pairs for offline tests.
It sends the nine captured queries after direct startup and after one SSL refusal. It also
checks an exactly 4,096-byte stream, repeated SSL requests, a wrong user, premature EOF and
an eight-byte startup header declaring 4,097 bytes. Only the premature EOF case half-closes
the client before reading. The oversized header must trigger rejection while the client can
still write. Separate writes can coalesce. The pure startup
tests independently check partial input at each split.

For each driver exchange the controller opens a one-client Unix listener inside a new private
temporary directory. Python passes the accepted socket as fd 0 to a single
[Blood process](../tests/int4/socket.blood) with a ten-second timeout. Blood performs startup,
decoding, SQL parsing and response writes. The package's FFI declaration allows the compiler's
`std.os.Libc` descriptor operations. No custom C code or external server is used for this leg.

The [Blood client](../tests/blood_client/README.md) runs with `--synthetic-peer` even without
PostgreSQL. It requires UTF8, no BackendKeyData, one text int4 result for `SELECT 42`, idle
status and EOF after Terminate. Both processes must succeed. The shared gate also runs 11
local peer cases covering both modes. With `PG_BIN`, the default client runs separately against
a fresh PostgreSQL 18.6 cluster and requires BackendKeyData there.

With `PG_BIN` set, pinned libpq 18.6 also connects to the Blood process with protocol 3.0, a
synthetic user, the fixture settings and SSL disabled. It checks startup version and idle
status, then typed results, command tags, unexpected
notices, error fields and idle status across the nine queries on the same connection. The same
F/L/R exclusions apply. The private adapter reports the target server version to exercise the
client. It omits BackendKeyData and provides no cancellation or actual authentication. Never
expose the probe as a service. Its input budget covers the whole connection. Terminate closes
the socket without processing further data. The separate finite stdin check rejects trailing
data. Unsupported inputs can close the socket without a PostgreSQL error response.

### Extended socket replay

The [raw controller](../tests/int4/README.md) runs the three PostgreSQL 18.6 captures with
default text results on the Blood peer even offline. With `PG_BIN`, the oracle also checks
the original captures against a fresh reference cluster. Compare ParseComplete, BindComplete,
portal description, row, tag and idle status on success. A syntax error skips the queued
Bind, Describe and Execute through Sync. The next Parse must succeed. Only the PostgreSQL
source fields described above are excluded on the Blood leg. The controller checks both
orders of simple and extended cycles and rejects Bind without Parse and Query before Sync.
These two rejections are local policy. Sync drops the unnamed statement here, whereas
PostgreSQL permits reuse until replacement or a simple Query.

With `PG_BIN`, the two libpq legs each continue on the same connection after the
nine simple cases. The [shared helper](../tests/oracle/libpq_live.py) runs three
zero-parameter `PQexecParams` calls using a single explicit text result format.
Check the int4 descriptor, values, tags, error fields, absence of notices and idle
status after each result. PostgreSQL retains the scanner fields and separately
exercises delivery of a positive notice. Blood excludes only F/L/R on errors.
The raw exchanges remain necessary because libpq hides individual backend frames.

## Paired WAL crash schedule

Run `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test src/storage --release`
or the full root gate. These original BloodPG tests use only the private v1
codec and simulated file. Two synthetic transactions each write a distinct
uniform 4,096-byte image followed by a commit or abort. The client ledger
records the expected byte for each acknowledged page only after successful
sync. Its index identifies the transaction. It supplies no bytes to the decoder.

After acknowledging the first transaction, fail the second sync with 13 selected
prefixes before the end of the image record and all 33 cuts from the start to
the end of the commit record. A failed sync can still leave the full transaction
present. Other cases cover out-of-order persistence, success before and after
acknowledgment, abort, and checksummed terminals with the wrong transaction or
sequence. The out-of-order case first reopens and independently verifies an intact
commit and a page checksum failure. In every case, reopen twice for the ledger
checks. Check every acknowledged image, page ID,
sequence, transaction ID and terminal, and classify the second pair separately.

The test knows the two record-pair offsets. It cannot infer a safe truncation
point, repair corruption or prove a general recovery algorithm. Reopening the
simulated file twice exercises no redo writes. There is no filesystem, real
power loss, client network acknowledgment or database durability result.

## Publication and applied recovery

The [publication tests](../src/storage/wal_publish_tests.blood) run a fixed
matrix of 18 schedules. Each starts with a simulated acknowledgment of a
catalog and one populated heap. Transaction two adds a second table and row
with either a commit or abort terminal. The test observer records a row only
when it receives the corresponding commit-eligible result. The writer and
repair code receive no ledger or expected output.

| Second publication outcome | Committed second table after restart | Aborted second table after restart |
|---|---|---|
| WAL write failure or failed sync with all WAL bytes persisted | Absent | Absent |
| Zero-progress slot write or failed sync with 19 body bytes persisted | Absent | Absent |
| Marker write failure or failed sync without marker persistence | Absent | Absent |
| Failed sync with marker persistence or lost reply after sync | Present without acknowledgment | Absent |
| Successful publication and reply | Present with acknowledgment | Absent |

Each schedule starts with a dirty 64 KiB simulated data file. Interrupt two
successive repairs by persisting 11 bytes at offsets 4093 and 8189 respectively
before reporting sync failure. Reopen all files between attempts. After a
successful repair and reopen, decode the stable catalog and heap rows and
check every unoccupied page is zero. Repeat the repair sequence on the same
files. The first acknowledged row must always survive.

Run with `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release`.
This exercises modeled reply delivery and byte persistence. It does not send
a network response, execute SQL, kill a process or test a storage device.

## Linux file adapters

On Linux, `scripts/check` runs the following offline probes even when
`PG_BIN` is unset. To reproduce them separately with the pinned compiler,
run these commands from the repository root.

```sh
export BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1
tests/linux_files/check
python3 tests/linux_publish/check.py
python3 tests/linux_repair/check.py
```

Each probe stages its own Blood driver under a private temporary directory.
A failed probe fails the shared gate. Keep their evidence separate.

- [File lifecycle](../tests/linux_files/README.md) checks exclusive creation,
  lock contention, exact layout, permissions and distinct file identities.
  Invalid reopens must return the expected error and leave files unchanged.
- [Publication](../tests/linux_publish/README.md) compares Linux WAL and control
  bytes and receipts with the simulator, including abort and a stale suffix.
  It also checks aliased descriptors and a read-only WAL.
- [Repair](../tests/linux_repair/README.md) prepares from synthetic history,
  overwrites a partially repaired file, syncs and checks full readback,
  then repeats recovery. It also checks invalid destinations.

These runs do not interrupt a process or inject sync errors. They cannot
establish survival of acknowledged SQL commits across a crash.

## Clean Linux process restarts

On Linux, `scripts/check` builds the [Blood driver](../tests/int4/linux.md)
and runs the [parent ledger](../tests/process_ledger/linux.md) against it.
Reproduce just this step from the repository root in Bash.

```sh
(
  set -eu
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  BLOOD_NO_VERDICT_CACHE=1 "${BLOOD:-$HOME/.blood/blood}" build int4_probe.linux.main -o "$tmp/probe"
  python3 tests/process_ledger/check_linux.py "$tmp/probe"
)
```

The controller uses a new private root per schedule. It checks wire responses
and file contents across ordinary process exits with the Linux kernel and
page cache still running. This check is independent of the simulated restart
replay and the synthetic controller tests. It does not kill a process or
establish power-loss durability.

## Linux process interruptions

The Linux path in `scripts/check` runs the following checks after the clean
restart schedules. To reproduce them separately from the repository root,
use Bash with the pinned compiler.

```sh
(
  set -eu
  export BLOOD="${BLOOD:-$HOME/.blood/blood}" BLOOD_NO_VERDICT_CACHE=1
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  python3 -m unittest discover -s tests/process_ledger
  python3 -m unittest discover -s tests/linux_interrupt
  "$BLOOD" build int4_probe.linux.main -o "$tmp/linux-probe"
  python3 tests/linux_interrupt/build.py "$tmp/interrupt-probe"
  python3 tests/linux_interrupt/check.py "$tmp/interrupt-probe"
  python3 tests/process_ledger/check_interrupt.py "$tmp/interrupt-probe" "$tmp/linux-probe"
)
```

The [smoke check](../tests/linux_interrupt/README.md) verifies reply prefixes
and empty repair output at 18 stops. The [supervisor](../tests/process_ledger/interrupt.md)
runs fresh schedules separately. It kills only its own stopped children,
checks actual SQL replies on two uninstrumented reopens and compares file
images. A failed schedule prints the private evidence directory. Keep that
directory for diagnosis. Neither test interrupts an individual write midway
or resets the kernel. See the [recorded outcomes](plan.md#m3-linux-process-interruptions).

## Linux histories and bounded writes

The Linux path in `scripts/check` runs both checks below. Use the focused
commands in each linked guide to reproduce them separately.

* [Seeded histories](../tests/linux_history/README.md) use the unmodified
  Linux probe. Before new writes, each reopened writer reads the last
  committed rows. The controller checks response bytes against a Python
  model and compares unordered rows with multiplicity. A failed seed saves
  its schedule in a private child of `BLOOD_HISTORY_FAILURE_DIR` or the
  default failures directory.
* [Bounded writes](../tests/linux_partial/README.md) use two staged probes.
  Only one caps the write requests. Compare the completed files and SQL
  replies after publication and after each repair reopen. The supervisor
  also kills stopped children between writes and checks the resulting
  prefixes before recovery. Keep the printed private workspace on failure.

The second check limits the number of bytes requested from Linux. It
cannot establish that the kernel returned fewer bytes than requested.
Neither check resets the kernel or storage device.

## Linux writer exclusion, longer histories and I/O errors

On Linux, `scripts/check` now includes the following tests. Each linked
guide has focused reproduction commands.

* [Writer exclusion](../tests/linux_contention/README.md) runs a second
  unmodified writer while the first is stopped. The harness independently
  checks kernel lock contention. The probe exposes only the outer I/O error.
  The same UPDATE must succeed once unlocked and survive two reopens.
* [History interruptions](../tests/linux_history_interrupt/README.md) check
  actual response prefixes and recovered rows for a 99-query stream. The
  selected COMMIT and earlier acknowledgments are recorded separately.
* [I/O error controls](../tests/linux_io_errors/README.md) exercise trace
  parsing, child cleanup, snapshots and failure reporting without strace.

The actual syscall substitutions require local Linux strace 5.16 and
permission to trace newly launched test children. Run separately with
`BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 python3 tests/linux_io_errors/check.py`.
The default injects EIO at 11 phases. Repeat with `--errno ENOSPC` for the
10 write and sync phases. The readback is excluded from ENOSPC. Both runs
check the exact injected errno and reject later traced mutations or syncs.
strace skips the targeted syscall and supplies the error to the child.
Inspect the printed private evidence directory. Keep failed database roots
quarantined. Never reopen them to try to clear an I/O failure.

## Linux recovery with corrupt files or a full WAL

On Linux, `scripts/check` reuses the unmodified Linux probe for both
controllers. Each guide includes a standalone command. Keep failed private
workspaces for diagnosis.

* [Corruption](../tests/linux_corruption/README.md) runs three checks on
  the failure diagnostic and five damaged database cases. Each damaged
  copy gets one reopen attempt. Two separate recoverable cases verify
  the earlier commit by SQL twice, including when a later transaction's
  WAL bytes exist without a published control slot.
* [Capacity](../tests/linux_capacity/README.md) fills the WAL until one
  more changed row cannot fit. Only a normal exit of 1, empty stdout and
  the exact expected diagnostic allow the controller to proceed to the
  file comparisons and clean SQL reopen. An unexpected I/O failure or
  signal ends the run. The buffered probe cannot show whether it evaluated
  the trailing SELECT in the failed process.

## Linux interactive transactions and reference replay

On Linux, `scripts/check` runs the [private socketpair test](../tests/int4/linux_socket.md)
and six [history comparator tests](../tests/linux_history_oracle/README.md).
The socket test requires a complete response before the next Query and
process exit on Terminate while the client can still write.

For a live comparison, run `PG_BIN=/tmp/bpg-ref/pg/bin scripts/check` with
the pinned PostgreSQL 18.6 tools in a Git checkout. Inspect the printed
private evidence path for the SQL and both reply streams. The comparison
uses the finite Linux probe. It permits consistent per-database relation
OID mapping, PostgreSQL-only source fields in errors and unordered rows
with duplicate counts preserved. Hosted CI leaves `PG_BIN` unset.

## Committed deletes, socket interruption and libpq

On Linux, `scripts/check` includes the offline tests in all three guides
below. The process-kill scenario also runs without a PostgreSQL installation.

* [Socket interruption](../tests/linux_socket_interrupt/README.md) kills
  the connected process after a complete COMMIT reply, then kills another
  after a staged UPDATE. Both repair reads must match the committed row
  and the full data image captured on the first restart.
* With `PG_BIN` set, [DELETE replay](../tests/linux_delete/README.md)
  checks actual replies against PostgreSQL 18.6 and a separate row model.
  Each dirty reopen must reproduce the preceding clean recovery image
  with the same control and WAL bytes.
* With `PG_BIN` set, [libpq](../tests/linux_libpq/README.md) checks
  simple Query through the pinned client on two private Unix connections.
  It checks failed transaction status, rollback, commit and a restart read.

## Linux client write EOF

On Linux, `scripts/check` runs the [disconnect tests](../tests/linux_disconnect/README.md)
with the same private socket probe. The client closes its write side and
keeps reading. A staged update without COMMIT and a COMMIT missing its
last byte must both leave the recovered row at 99. A complete COMMIT must
return CommandComplete and idle ReadyForQuery before socket EOF. The
controller records both frames before checking the child exit status,
requires the WAL to extend its previous prefix, and checks that two
separate SQL reopens return 77 with identical recovered files. This
schedule delivers the reply to the client. Lost replies need separate tests.

## Linux COMMIT reply loss

On Linux, `scripts/check` also runs the [reply-loss tests](../tests/linux_reply_loss/README.md).
A local relay reads the complete BloodPG COMMIT reply before forwarding
all bytes, no bytes or just CommandComplete. The client ledger counts
only the full reply as acknowledged. The two shorter deliveries leave the
outcome ambiguous for the client. A separate check verifies the exact
bytes and EOF for each delivery.

Each schedule starts with an acknowledged value of 70. After the update,
a fresh SQL process must read 99 and supply a clean data image. The test
then overwrites the derived image once. Two more SQL processes must each
read 99 and reproduce every byte of the clean image with unchanged control
and WAL. The relay deliberately withholds bytes after the server sends
them successfully. Server write errors and power loss require separate tests.

## Linux COMMIT send failure

On Linux, `scripts/check` runs the [offline trace and ledger tests](../tests/linux_commit_send_failure/README.md).
Follow that guide to run the live controller separately with local
`strace` and permission to trace newly launched children.

The client shuts down its read side before sending COMMIT. The client
ledger records only the earlier acknowledgment. The server trace must
show successful WAL, control and control syncs in order before the COMMIT
send returns `EPIPE`. A failed database syscall, signal or unexpected exit
diagnostic stops the check before recovery. Keep failed storage roots
quarantined.

For both the clean and failed sends, a separate SQL reopen must read 99.
The controller then dirties the data file before each of two more reopens.
Each must return 99 and reproduce the full clean image with unchanged
control and WAL. The kernel stays running throughout.

## Linux guest restart after sync

On Linux, `scripts/check` runs the guest controller's offline tests. The
[full restart check](../tests/guest_restart/README.md) runs separately.
It needs the pinned QEMU TCG tools, kernel packages and a probe built
with `BLOOD_CPU=generic`. The offline tests do not boot a guest.

The host validates seven SQL replies including the COMMIT acknowledgment.
After the probe exits, guest init zeros the derived file and runs a
guest-wide sync. The host kills the QEMU process only after checking the
acknowledgment and the synced zero image. A second guest boots from the
same private ext4 image. Two separate SQL processes must each return
both committed rows. The controller also compares the SHA-256 of each
65,536-byte data image with a clean native reference. A repeated wrong
image fails even when both SQL reads succeed.

Keep the printed private workspace on failure. The sync can flush earlier
writes and the host kernel remains running. This schedule cannot establish
survival of an immediate stop after acknowledgment or of power loss.

## Linux guest stop after COMMIT

Run the [guest controller](../tests/guest_restart/README.md#reproduction)
with `--schedule commit-stop`. The host waits for a successful probe exit,
checks all seven replies including CommandComplete(COMMIT) and idle
ReadyForQuery, then kills its QEMU child. Guest init skips the extra
sync, zeroing and measurement. Require the same two SQL reopens and
clean reference hashes as above. The input may already be clean, so a
matching image alone establishes no repair. Neither schedule interrupts
an active transaction or drops the host page cache.

### Second reopen corruption control

For the private control recorded in the [M3 tracker](plan.md#m3-guest-stop-after-commit),
extract a disposable copy with the following commands at the repository root.

~~~bash
control=$(mktemp -d)
git archive 367c253e43442dcbe708a03916748b794f01e4ee | tar -x -C "$control"
~~~

Only in that copy, open `tests/guest_restart/guest_init.sh`. In the
`verify:commit-stop)` branch insert this line between `run_probe reopen2 reopen`
and `measure_data after2`.

~~~sh
        printf '\001' | /bin/busybox dd of=/mnt/db/runtime/database/data bs=1 seek=65535 conv=notrunc 2>/dev/null || fail controlled-drift
~~~

From `"$control"`, run the [commit-stop command](../tests/guest_restart/README.md#reproduction)
with the pinned generic probe and kernel packages. Expect exit 1 at
`committed-image-validation`. In the printed failure directory, verify
that `ledger.json` reports a published, acknowledged COMMIT and two recovery
passes. The first digest must match the clean reference. The second must be
`e37eafd44176c1d18f558d2bef47d6a75b183faf0e71aa9835902414f5254f2c`.
Check that `failure.txt` identifies the second reopen and that
`guest-ext4.img` remains present. This changes the guest file after both
SQL reads, independently of the offline validator tests.

### CPU compatibility check

Use the [private scratch directory and pinned qemu-user package](../tests/guest_restart/README.md#generic-build-comparison)
from the generic comparison. From the repository root, repeat the
diagnostic with Blood 0.0.26 and QEMU 6.2. Run in a subshell to keep
the environment and core limit local.

~~~bash
(
  set -eu
  ulimit -c 0
  cd tests/guest_restart/stat_diag
  export BLOOD_OBJ_CACHE=0 BLOOD_NO_VERDICT_CACHE=1
  for cpu in generic x86-64-v2 x86-64-v3 default; do
    if [ "$cpu" = default ]; then unset BLOOD_CPU; else export BLOOD_CPU="$cpu"; fi
    bin="$scratch/diag-$cpu"
    "$HOME/.blood/blood" build guest_stat_diag.main --offline -o "$bin"
    sha256sum "$bin"
    "$bin" fresh "$scratch/stat-input" </dev/null
    rc=0
    "$qemu_user/usr/bin/qemu-x86_64" -cpu max "$bin" fresh "$scratch/stat-input" </dev/null || rc=$?
    printf '%s qemu exit %s\n' "$cpu" "$rc"
  done
  cmp "$scratch/diag-default" "$scratch/diag-x86-64-v3"
  objdump -d -Mintel "$scratch/diag-default" | grep '70ec:'
)
~~~

On the AMD Ryzen 9 3900 host all four builds printed offsets 9, 11, 13
and `lstat=ok`. Under qemu-user only generic and v2 did so. Default
and v3 were identical (SHA-256
`7c6f83b6f01f515ca0b2322d50f5c7f7199a5685351ae1a8e35191482000110e`).
Both printed incorrect offsets, reported a bounds trap and exited 132.
The reported SIGILL address `0x40000070ec` corresponds to
`vbroadcasti128` at offset `0x70ec`, which requires AVX2.

With `-cpu max`, qemu-user CPUID reported AVX and AVX2 absent (leaf 1
ECX bit 28 and leaf 7 subleaf 0 EBX bit 5). Requesting `max,+avx,+avx2`
produced unsupported-feature warnings for both. The full-system TCG
QMP `query-cpu-model-expansion` for `max` with type `full` also returned
false for both. This explains the unsupported instruction in qemu-user.
The incorrect offsets preceded SIGILL. Their cause remains open.

## Guest interruption during recovery and COMMIT

Follow the [full-system commands](../tests/guest_restart/README.md#reproduction)
with a separate private image per invocation. Run the normal checks with
`BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN="$PG_BIN" scripts/check`
using the pinned PostgreSQL 18.6 bin directory. The normal checks include
offline controller tests. Boot the guests separately.

For `recovery-write-interrupt`, require a complete COMMIT reply in the seed
guest and a synced zero image. In the next guest the probe must stop after
the repair write, before its data sync, with empty SQL output. Compare the
guest-visible image to the clean reference. Require a zero image again on
the third boot to demonstrate a second repair. Earlier writeback can make
that observation unavailable. Check the two ordinary SQL reopens and both
resulting file hashes independently.

For each `commit-interrupt` event require exactly six setup replies, zero
COMMIT bytes and a stopped probe. After restart the old state is
`items=(7,70)` and a missing `created` relation. The new state is
`items=(7,80)` and `created=(9,90)`. Both reopens must agree on one complete
state. Only `after_marker_write` permits either state. Use the decoded SQL
result to choose the [native digest](../tests/guest_restart/README.md#clean-native-references)
for both 65,536-byte images.

To exercise the published outcome separately, extract a private copy with
`git archive 4004d55 | tar -x -C "$control"` after setting
`control=$(mktemp -d)`. In that copy's `tests/guest_restart/guest_init.sh`,
insert `/bin/busybox sync || fail controlled-sync` immediately after
`confirm_stopped_probe "$probe_pid" commit`. Run only `after_marker_write`
from this copy. The extra sync changes the experiment. Keep its result
separate from the unmodified run.

For a separate malformed-marker control, start with another clean archive.
In `verify_stop_marker`, immediately before the `expected_file` assignment,
insert the following line in the private guest script.

~~~sh
printf '%s\000' "$expected_stop" > "$marker_file" || fail malformed-marker
~~~

Run `after_marker_write` and `recovery-write-interrupt`. Expect exit 1 and
the complete lines `BPG:FAIL:commit-stop-marker-mismatch` and
`BPG:FAIL:interrupt-stop-marker-mismatch` respectively. Retain the printed
failure directories for the raw serial logs and stage evidence.

## Partial writes across guest restart

Use the [guest reproduction commands](../tests/guest_restart/README.md#reproduction)
at `232364f` with generic CPU builds and a fresh private image per case.
Run the PostgreSQL checks above and `"$BLOOD" test --release` with
`BLOOD_NO_VERDICT_CACHE=1`. Record the exact marker, stopped process state
`T`, SQL bytes and file measurements separately.

For `recovery-partial-write`, the seed acknowledged COMMIT and synced a
zeroed data file. The repair guest stopped before sync with no SQL output.
Its 65,536 bytes matched every clean prefix length from 88 through 1,021
followed by zeros. The bytes cannot identify the syscall count. On the next
boot, data was all zero before SQL. Both reopens returned the new state
defined above and the pinned clean image. An already clean input would
leave this second repair unproven.

For both partial publication events, require six setup replies and zero
COMMIT bytes. Compare WAL, control and data before any recovery SQL.
The observed WAL grew from 12,472 to 12,861 bytes at `partial_wal_write`.
At `partial_body_write`, the control body matched prefix lengths 8 through
11, the marker stayed zero and the WAL held all 24,912 bytes. Without an
extra sync, the next boot saw the old WAL in the first case and old control
with complete WAL in the second. In each sync control the guest synced
after stopping the probe and before capture. The next boot retained the
exact stopped target file. All four started with zero data. Each reopen
returned `items=(7,70)` and SQLSTATE `42P01` for `created`, and rebuilt the
[old image](../tests/guest_restart/README.md#clean-native-references).

### Negative controls in disposable archives

Run these commands from the repository root. Modify only the extracted
copies and run each guest command from its corresponding directory.

~~~sh
repair_control=$(mktemp -d)
git archive f22f22819361250a0222b4898d1771aef4abf0b8 | tar -x -C "$repair_control"
publication_control=$(mktemp -d)
git archive fb645b6a4c4e3747183a90d8077529676d65ac37 | tar -x -C "$publication_control"
~~~

* In `$repair_control`, set byte 65,535 of data to 1 after each native reopen
  before `native_clean_reference` reads the layout, and before each guest
  `measure_data after1` and `after2` in `verify:recovery-partial-write)`.
  Run `recovery-partial-write`. The initial implementation accepted matching
  corruption. The reviewed version rejected the native digest
  `e37eafd44176c1d18f558d2bef47d6a75b183faf0e71aa9835902414f5254f2c`
  before the guest comparison.
* In `$publication_control`, insert the line below at the start of the shared partial
  publication verification arm in `tests/guest_restart/guest_init.sh`.
  Run only `--schedule partial-publication-sync-control --partial-event partial_wal_write`.

~~~sh
/bin/busybox truncate -s 12472 /mnt/db/runtime/database/wal || fail controlled-truncate
~~~

Both SQL reopens passed, and control and data matched. The changed WAL
caused exit 1 with `partial_publication_sync_control.verified=false` in
`ledger.json`. Checking derived data alone missed this difference.

## Shorter SQL retry

Run [the standalone commands](../tests/linux_retry/README.md#reproduce)
or `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check` on
Linux. The staged process stops before the longer transaction's marker
write. An ordinary process commits the shorter retry on the same root.
Check actual COMMIT bytes, the certified WAL prefix and retained suffix,
and both repaired images independently.

### Reproduce the stale-image false positive and fix

From the repository root, run the standalone commands above, then use
the same Bash shell so both probes in `$retry_build_dir` are still available.
The two revisions share the same probe code. Extract the original checker
(`485775a`) and the corrected checker (`ba04307`) with their own helpers.

~~~bash
original=$(mktemp -d)
corrected=$(mktemp -d)
git archive 485775a0ed57bea76e919d6b3025f9fd468bb62e | tar -x -C "$original"
git archive ba04307f706e053884754bcafb3893424a3e0f0f | tar -x -C "$corrected"
python3 - "$original" "$corrected" <<'PYTHON'
from pathlib import Path
import sys

anchor = '        after = _record_snapshot(trace, f"{label}-retry-reopen-{pass_number}")'
for root in sys.argv[1:]:
    checker = Path(root) / "tests/linux_retry/check.py"
    source = checker.read_text()
    if source.count(anchor) != 1:
        raise SystemExit(f"unexpected snapshot site in {checker}")
    for name, expression in (
        ("stale", 'next(s.data for name, s in trace.snapshots if name.endswith("-old-reopen-2"))'),
        ("wrong", "data[:-1] + bytes([data[-1] ^ 1])"),
    ):
        mutation = f"""        data = check_linux.read_layout(trace.root).data
        wrong = {expression}
        check_linux._write_data_exact(trace.root / check_linux.DATABASE_NAME / "data", wrong)
"""
        checker.with_name(name + ".py").write_text(source.replace(anchor, mutation + anchor))
PYTHON
probes=("$retry_build_dir/staged-probe" "$retry_build_dir/ordinary-probe")
python3 "$original/tests/linux_retry/stale.py" "${probes[@]}"
python3 "$corrected/tests/linux_retry/stale.py" "${probes[@]}"
python3 "$corrected/tests/linux_retry/wrong.py" "${probes[@]}"
~~~

Run the last three commands individually if the shell exits on errors.
The original checker exited 0 after both roots received the old image
despite SQL returning the new row. The corrected checker exited 1 for
each mutation on the first target retry reopen. Look for the derived
image SHA-256 mismatch against the [pinned retry digest](../tests/linux_retry/README.md#local-results).
The second mutation flips the last byte of the actual recovered image.
