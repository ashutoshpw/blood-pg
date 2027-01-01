# Locked Linux publisher for the shared two-peer probe

`int4_probe.multisession_linux.main` is a finite test entry for real Linux
control, WAL, and data files. It drives one `Shared` scheduler for peers A and
B through a reusable publisher interface. It owns no socket and does not
change the existing transport or event contracts.

## Run

Requirements: Linux, the pinned Blood 0.0.26 toolchain, and Python 3.10+.
The probe uses only private temporary directories and local files.

```sh
set -eu
build_dir=$(mktemp -d "${TMPDIR:-/tmp}/bloodpg-multisession-linux.XXXXXX")
trap 'rm -rf "$build_dir"' EXIT
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build \
  int4_probe.multisession_linux.main --offline \
  -o "$build_dir/multisession-linux-probe"
PYTHONDONTWRITEBYTECODE=1 python3 \
  tests/int4/multisession_linux_check.py \
  "$build_dir/multisession-linux-probe"
```

The controller runs four independent fresh roots. For each root it invokes two
separate reopen processes. Each reopen reacquires the exclusive lock, verifies
the certified prefix, repairs the derived data file, checks the expected end
and rows, and exits. The controller compares the lock, control, WAL, and data
file bytes after the first and second repaired reopen.

## File and publication contract

Fresh setup validates an empty private root, creates the database directory,
syncs its parent, creates and locks the empty lock file, and only then creates
or initializes control, WAL, and data files. Reopen validates and locks before
opening those mutable files. Both paths hold the lock through file cleanup.

The fixture baseline is `bloodpg_multisession.items`, OID `16400`, heap page
`1`, with `(1,10)` and `(2,200)`. The real Linux publisher writes the baseline
transaction. The probe then recovers it with `redo_apply.prepare` and
`linux_repair.apply`, decodes the recovered catalog and heap, and checks the
descriptor and rows. That recovered certified end initializes the retained
publisher boundary once. Every later `Shared.prepare_publication` gets this
retained boundary alongside a fresh locked control/WAL snapshot.

The reusable interface is in
[`multisession_linux_publisher.blood`](multisession_linux_publisher.blood).
It submits `Prepared.transaction_bytes` directly to
`linux_publish.publish`, retains the actual bytes and outcome, and resolves
through `Shared.resolve_publication`. Only an exact `Committed` receipt with
matching transaction ID, terminal LSN, WAL end, and submitted bytes advances
the retained boundary. An `Aborted` outcome does not count as a commit.
Publisher errors resolve as `Uncertain`; mismatches and uncertain outcomes
produce no success reply and end the run. There is no publish retry.

## Cases

- `healthy`: B commits a disjoint row while A stays open. It first rejects a
  stale certified-end preflight without changing session state. Later, B waits
  on A's old row predicate; the real commit receipt wakes B, and predicate
  recheck returns `UPDATE 0`. Reopen expects `(1,12)` and `(2,201)`.
- `disconnected`: A's update reaches a committed Linux receipt, then A
  disconnects before Shared resolution. The retained end still advances;
  resolution returns `Disconnected` without a reply. Reopen expects `(1,13)`
  and `(2,200)`.
- `cleanup-quarantine`: the real publisher commits A's update, then a
  test-only foreign peer handle makes disconnected-peer cleanup fail. The
  adapter returns `PostCommitQuarantine` with a `SessionCleanup` cause and no
  reply. The retained end remains advanced. Reopen expects `(1,14)` and
  `(2,200)`. This fixture exercises `SessionCleanup`; it does not exercise the
  distinct `PublicationCleanup` error path.
- `readonly-wal`: the test submits through a read-only WAL descriptor. The
  publisher must report `WalWrite`; resolution treats it as uncertain, fences
  the shared scheduler, and leaves the certified end at the baseline. Reopen
  expects `(1,10)` and `(2,200)`.

## Checks and limits

The controller's two process reopens verify the recovered end and rows for
each case and compare file images after the first repair. Existing shared
publication tests exercise the lower-level `SchedulerResolution` cleanup
fault. The adapter's conversion to `PublicationCleanup` is only source-inspected
and is not directly exercised by this probe. The controller also checks that
stdout contains exactly one marker of the expected kind and rejects zero,
over-capacity, noncanonical, missing, swapped, or extra-output values. No
storage syscall hook exists here for injecting partial WAL writes or a failure
after a successful write, so those real-I/O phases are not simulated by this
probe.

Local verification on 2027-01-01 used Linux 5.15.0-198-generic x86-64,
Python 3.14.5, and Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`):

- `BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood build int4_probe.multisession_linux.main --offline -o <private-probe>` passed in normal mode.
- The same explicit entry build with `--release` passed, followed by `PYTHONDONTWRITEBYTECODE=1 python3 tests/int4/multisession_linux_check.py <private-probe>`; all four cases passed with the rows, certified ends, and stable two-reopen images listed above.
- The five focused session/publication test files passed 21/21 in both normal and release mode. The full uncached Blood test suite passed 356/356 in both modes, and `blood check` passed.
- `env -u PG_BIN BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 scripts/check` passed on retry. Its first run failed at the existing multiplex backpressure assertion with `send_would_block=8` and `partial_sends=0`; the unchanged rerun passed that case with `send_would_block=11` and `partial_sends=1`. Live PostgreSQL checks did not run because `PG_BIN` was unset.

This is real local file publication and recovery evidence for the successful
host syscalls. It does not exercise socket transport, process interruption,
host restart, storage-device failure, or power loss. M3 remains unchanged and
M4 remains open.

The Blood code is original BloodPG test code and uses the merged session,
int4 delta, Linux file, Linux publisher, redo, repair, page, catalog, and heap
APIs. The SQL fixture is the repository's fixed M4 multi-session relation.
The Python controller uses only the standard library. No pgrust code, foreign
fixtures, external service, production endpoint, user data, or secret is used.
