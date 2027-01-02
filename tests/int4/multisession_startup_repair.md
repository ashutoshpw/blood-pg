# Startup-time partial repair interruption

## Scope

This focused controller composes the existing publication interruption runner
and the #170 publication-to-repair handoff. It adds one distinct private root
for a stopped repair performed during the fixed two-peer startup candidate.
The startup-repair probe uses the existing four-argument candidate interface:

```text
startup-repair-probe <fd_A> <fd_B> <fd_event> <absolute-root>
```

The run copies the clean reference into a new private root, verifies that the
copy has independent files, complements the full 65,536-byte data image and
reads it back. The candidate must parse both complete startup packets, emit
`P`, and wait for `p`. Its real recovery write must then emit exactly:

```text
MSR_STOP=partial_repair_write offset=0 requested=1021 written=1021
```

The controller requires a kernel-observed direct-child `SIGSTOP` after this
marker and before `R`, either startup reply, or SQL. While stopped, an
independent lock probe must observe contention and the clean publication probe
must refuse the lock without changing any file. The controller kills and reaps
the child, drains its output and requires sideband and peer EOF without extra
bytes. It checks the exact partial image, reacquires the lock, then launches
two separate clean locked reopens of this new root with the clean publication
probe and compares each complete image with the clean reference. The
recovery-only probe is reserved for the existing #170 repair handoff.

The publication controller still performs both original #170 reopens on its
own root. Startup-repair peer captures are stored under distinct labeled
metadata and do not append to the publication peer buffers.

The integrated Linux gate keeps those publication and #170 repair runs, then
adds a separate startup-repair root for each boundary. It uses the normal
publication probe for the final clean reopens, the recovery-only probe only for
the existing #170 handoff, and a third probe built with
`repair_build.py --startup-candidate` for the pending-startup repair stop.

## Local checks

The controller source and offline controls can be checked without the
startup-repair builder target:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/int4 -p 'test_multisession_startup_repair_check.py' -v
PG_BIN= BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check
```

The #176 controller originally depended on the #175
`repair_build.py --startup-candidate` mode, which was absent at its earlier
base `366563a01c5e0363eb7c5270708039d4d59f8e4b`. #175 is now in the base, so
the normal Linux gate builds and runs the real staged entrypoint. It runs the
focused ten-test discovery above and both startup-repair boundaries without
`PG_BIN`.

For a standalone normal-profile run, build into new paths and run the focused
controller. Each invocation runs both `after_marker_sync` and `post_reply` with
the publication, recovery-only, and startup-repair executables:

```sh
set -eu
build_dir="$(mktemp -d /tmp/bloodpg-startup-repair.XXXXXXXX)"
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/build.py \
  "$build_dir/publication-normal"
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/repair_build.py \
  "$build_dir/recovery-normal"
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/repair_build.py \
  --startup-candidate "$build_dir/startup-repair-normal"
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/int4 -p 'test_multisession_startup_repair_check.py' -v
PYTHONDONTWRITEBYTECODE=1 python3 \
  tests/int4/multisession_startup_repair_check.py \
  "$build_dir/publication-normal" \
  "$build_dir/recovery-normal" \
  "$build_dir/startup-repair-normal"
```

Repeat with `--release` on each builder invocation and separate `*-release`
outputs. Do not mix normal and release executables in one runner invocation.
The shared gate runs the normal profile only.

## Local verification on 2027-01-02

The #175 builder commit `fc6216f38c7dfd142a9ad30b5e0272b648092e39` is included
in merged main `afb2f43f651b50f19d1e90f794d8dfbc8be8900d`. After rebasing the
controller branch onto that base, the pinned Blood 0.0.26 compiler built
separate publication, recovery-only, and startup-repair probes directly from
the rebased tree in normal and release profiles. The focused controller passed
both boundaries once per profile:

| Profile | Boundary | Recovered rows | Certified WAL end | Startup-repair reopens | Evidence |
|---|---|---|---:|---:|---|
| Normal | `after_marker_sync` | `((1, 10), (2, 201))` | 12472 | 2 | `/tmp/bloodpg-multisession-interrupt-14bwf_2c` |
| Normal | `post_reply` | `((1, 10), (2, 201))` | 12472 | 2 | `/tmp/bloodpg-multisession-interrupt-2oud0sjb` |
| Release | `after_marker_sync` | `((1, 10), (2, 201))` | 12472 | 2 | `/tmp/bloodpg-multisession-interrupt-41m25737` |
| Release | `post_reply` | `((1, 10), (2, 201))` | 12472 | 2 | `/tmp/bloodpg-multisession-interrupt-eh5ra3f4` |

Each run observed both complete startup packets before `P`, the exact
1,021-byte repair marker, kernel `SIGSTOP`, no peer reply, sideband `P` only,
held-lock refusal without file changes, child kill and reap, lock reacquisition,
and two separate clean locked reopens matching the reference. The existing
#170 handoff retained its two reopens in each run. `scripts/check` passed with
389 Blood tests and `PG_BIN=`; no live PostgreSQL checks ran.

## Evidence and limits

The offline controls cover incomplete second startup, stop timeout, cleanup
failure, exact 1,021-byte prefix validation, no-op and changed-tail images,
wrong recovery markers or ends, mismatched clean reopens, wrong stop signals,
premature peer replies, and premature sideband output.

This is a fixed synthetic two-peer pending-startup test using private local
files and Linux process/lock observations. It does not exercise SQL, listener
or authentication behavior, active sessions, online repair, power loss, or
production storage durability.
