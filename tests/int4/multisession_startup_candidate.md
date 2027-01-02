# Locked two-peer startup candidate

## Scope

This test adapter reads one complete synthetic PostgreSQL 3.0 StartupMessage
from each of two inherited Unix sockets while holding the existing database's
exclusive Linux lock. It retains the exact startup replies without sending
them, waits at the P gate, runs `recover_verified_locked`, and checks the
certified end `12472`, decoded relation, and decoded rows `(1,10)` and `(2,201)`.
After the R gate it creates one `Shared` owner from those decoded values, sends
both retained startup replies, and runs each exact fixed SELECT through
`Shared.step` only after receiving that peer's matching Query frame. The source
acquires one exclusive lock on one descriptor before startup parsing and defers
its close to the end of `execute`; the source regression rejects an unlock,
second acquisition, descriptor reassignment, or early close before both SQL
replies and sideband EOF.

P/p is before recovery. R/r is after verified recovery and before `Shared`
construction or either startup reply. Q/q follows both exact SQL replies. The
controller samples lock contention at P, R, and Q, then samples lock
reacquisition after process exit. Q is before q and before sideband EOF. These
finite probes do not observe the intervals between P, R, Q, and process exit,
and they do not prove runtime lock continuity through EOF. The source regression
guards the candidate's one-descriptor, deferred-close lifetime separately from
those runtime samples. The controller also checks the original partial file
image at P and the repaired data image against an independent clean reference
at R and Q. Control and WAL bytes must remain unchanged at every point. Neither
peer may receive backend bytes at P or R. After q and process exit, the
controller requires peer EOF, sideband EOF, and independent lock reacquisition.

## Focused checks

Use the pinned Blood 0.0.26 executable and a new private build directory:

```sh
BLOOD="$HOME/.blood/blood"
build_dir="$(mktemp -d /tmp/bloodpg-startup-candidate.XXXXXXXX)"

BLOOD_NO_VERDICT_CACHE=1 "$BLOOD" test tests/int4/multisession_startup_candidate_tests.blood
BLOOD_NO_VERDICT_CACHE=1 "$BLOOD" test --release tests/int4/multisession_startup_candidate_tests.blood

BLOOD_NO_VERDICT_CACHE=1 "$BLOOD" build int4_probe.multisession_startup_candidate.main \
  --offline -o "$build_dir/candidate-normal"
BLOOD_NO_VERDICT_CACHE=1 "$BLOOD" build --release \
  int4_probe.multisession_startup_candidate.main --offline \
  -o "$build_dir/candidate-release"

BLOOD="$BLOOD" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/build.py \
  "$build_dir/publication-normal"
BLOOD="$BLOOD" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/build.py --release \
  "$build_dir/publication-release"
BLOOD="$BLOOD" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/repair_build.py \
  "$build_dir/repair-normal"
BLOOD="$BLOOD" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/repair_build.py --release \
  "$build_dir/repair-release"

PYTHONDONTWRITEBYTECODE=1 python3 tests/int4/multisession_startup_candidate_check.py \
  --publication-normal "$build_dir/publication-normal" \
  --repair-normal "$build_dir/repair-normal" \
  --candidate-normal "$build_dir/candidate-normal" \
  --publication-release "$build_dir/publication-release" \
  --repair-release "$build_dir/repair-release" \
  --candidate-release "$build_dir/candidate-release"
```

The six-input invocation above remains the manual both-profile form. The shared
Linux gate uses `--normal-only` and supplies only the normal publication, repair,
and candidate binaries. Without `--normal-only`, all three release inputs are
required. The controller rejects partial release input, release inputs combined
with `--normal-only`, and reuse of a normal binary path for the release profile
before it runs self-checks or starts a child.

For a normal-only run using the normal publication and repair probes already
built by the Linux interruption guide, build the candidate and pass only the
normal inputs:

```sh
BLOOD_NO_VERDICT_CACHE=1 "$BLOOD" build \
  int4_probe.multisession_startup_candidate.main --offline \
  -o "$build_dir/candidate-normal"
PYTHONDONTWRITEBYTECODE=1 python3 tests/int4/multisession_startup_candidate_check.py \
  --normal-only \
  --publication-normal "$build_dir/publication-normal" \
  --repair-normal "$build_dir/repair-normal" \
  --candidate-normal "$build_dir/candidate-normal"
```

The controller runs the positive `after_marker_sync` and `post_reply`
publication boundaries in both build modes. Each hook composes
`repair_check.run_post_kill_repair` inside `check.run_controller`, starts the
startup candidate on a separate private byte-copy of the partial-repair root,
and returns the independent clean reference. The original root still receives
both clean reopens required by the #170 repair handoff.

Startup traffic uses separate sent and received buffers for each candidate run
and peer. The controller persists these as labeled `peer_sent_hex` and
`peer_received_hex` fields under `post_kill_metadata.startup_candidate_runs`.
It snapshots the original publication trace buffers before the handoff and
checks byte-for-byte stability after repair, the positive candidate, and each
negative candidate. It also reads the final manifest back, verifies every
positive and negative run is present, and checks that the per-peer hex can be
reconstructed exactly.

Before the mode/boundary matrix, the controller executes a source regression
for the single lock descriptor and a deterministic cleanup self-check. Injected
pipe drain failure and child wait timeout cases verify that cleanup errors
remain in the diagnostic and metadata, wait status stays null when unavailable,
and already captured stdout and stderr bytes remain available after a drain
error. The post-spawn launch failure case verifies the child receives bounded
kill and reap attempts.

The normal `after_marker_sync` run also exercises malformed and incomplete
startup packets; wrong, duplicate, and early grants; an unsupported query; a
corrupted byte inside the published WAL prefix; and an extra final grant byte.
Invalid startup and recovery fail before admission. An invalid query fails
without an SQL reply or Q marker. The final gate requires exact sideband EOF.

Run the complete local repository gate with live PostgreSQL checks disabled:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN= scripts/check
```

## Evidence on 2027-01-02

Environment: Linux 5.15.0-198-generic x86-64, Python 3.14.5, Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`).

- The five focused Blood tests passed in normal and release mode.
- The candidate, publication, and recovery-only repair probes built in normal
  and release mode. The existing staged repair builder required no change
  outside the owned files.
- The startup controller passed all four positive publication-boundary runs.
  It retained the original pair of clean reopens for each run. Its eight
  negative controls passed in the normal `after_marker_sync` run.
- Publication trace captures remained unchanged through the handoff, including
  every negative run. The persisted startup capture metadata separately
  reconstructed both peers' sent and received bytes for all candidate runs.
- The controller's lock source regression and injected pipe-drain, wait-timeout,
  and post-spawn launch-failure self-checks passed before the live matrix.
- After cleanup hardening, focused Blood tests passed 5/5 in normal and release
  mode. Candidate, publication, and repair probes built in both modes. The
  controller passed all four positive boundary runs and all eight negative
  controls. The normal `after_marker_sync` manifest retained nine candidate
  runs, each with explicit wait, reap, and pipe-drain status plus separate
  reconstructible peer captures.
- The uncached `scripts/check` command passed after the cleanup changes. The
  Blood workspace reported 389/389 and the local Linux and offline integration
  checks completed successfully.
- Controller manifests and file snapshots for the successful runs were
  retained under `/tmp/bloodpg-multisession-interrupt-*` during this run and
  were not added to the repository.

## Limits and provenance

This is a fixed int4 test adapter using preauthorized synthetic startup via
`test_startup_step`, two inherited peer sockets, local temporary files, and the
real Linux lock and repair adapters. Runtime lock observations are finite and
do not prove uninterrupted ownership between gates or through sideband EOF; the
single-descriptor lifetime is guarded by a source-level regression. It
exercises no listener, authentication path, general database startup,
production endpoint, or user data. Process termination and local file
observations do not prove power-loss or storage device durability. No production
recovery, online repair, or listener claim follows from these checks.

The candidate is original BloodPG code using the pinned Blood 0.0.26 toolchain
and merged BloodPG storage codecs. The controller uses Python standard-library
socketpairs, local file locks, and private temporary copies. No foreign engine
source, fixture, generated translation, real secret, paid service, or
performance run is used.
