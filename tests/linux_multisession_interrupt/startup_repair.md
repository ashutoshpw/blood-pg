# Staged two-peer startup repair stop

## Scope

`repair_build.py --startup-candidate` builds the existing
`int4_probe.multisession_startup_candidate.main` entrypoint from a private
staged workspace. It applies the same checked 1,021-byte write cap, exact stop
marker, and self-`SIGSTOP` used by the recovery-only repair probe. The staged
write is inside `storage.linux_repair.apply`, after its first successful
`pwrite` and before the repair sync. The default builder invocation remains the
recovery-only entrypoint.

This mode instruments the real locked repair call made by the two-peer startup
candidate. It does not add a candidate-local pause or change engine source in
the checkout.

## Build and source controls

Run from the repository root on Linux with the pinned Blood 0.0.26 compiler.
Each output path must be absolute, new, and below an existing private parent.

```sh
set -eu
build_dir="$(mktemp -d /tmp/bloodpg-startup-repair.XXXXXXXX)"
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/repair_build.py \
  "$build_dir/repair-probe"
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/repair_build.py --release \
  "$build_dir/repair-probe-release"
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/repair_build.py --startup-candidate \
  "$build_dir/startup-candidate"
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/repair_build.py --release --startup-candidate \
  "$build_dir/startup-candidate-release"
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/linux_multisession_interrupt -p 'test_repair_build.py' -v
```

The first two commands exercise the preserved recovery-only default and CLI.
The last two select the two-peer startup entrypoint explicitly. Both stage from
the checked workspace copy and build offline with the pinned toolchain. Anchor
drift fails the build and retains its private stage for diagnosis.

## Startup candidate executable contract

The staged startup candidate takes exactly four arguments:

```text
startup-candidate <fd_A> <fd_B> <fd_event> <absolute-private-root>
```

`fd_A` and `fd_B` are inherited connected Unix stream sockets. Each peer sends
one complete synthetic PostgreSQL 3.0 StartupMessage. `fd_event` is the
inherited sideband socket. The root is an existing private directory containing
the standard `database` files and lock. The candidate acquires its exclusive
nonblocking lock before reading either StartupMessage.

After both complete messages are parsed, the candidate emits `P` and waits for
the exact `p` grant. It then calls the normal locked recovery path. On the first
successful capped data write, the staged repair requests 1,021 bytes at offset
0. A valid stop requires all 1,021 bytes to be written. It then writes exactly
this newline-terminated record to stderr and sends itself `SIGSTOP`:

```text
MSR_STOP=partial_repair_write offset=0 requested=1021 written=1021
```

At this stop, the candidate has not completed recovery or emitted `R`. It has
not constructed `Shared` or sent either retained Startup response. No SQL Query
has been sent. A and B are pending startup clients, not active SQL sessions.
The candidate has no normal stdout record before recovery returns.

## Root preparation and expected bytes

Use a private byte-copy of an independently clean reference root. Do not use a
root that has already received a partial repair, because that root's first
1,021 bytes already match the expected image and the staged pwrite would be a
no-op. Copy the clean reference with
`repair_check.copy_reference_root`, then seed the copy's full 65,536-byte data
file with `repair_build.dirty_complement(expected)`. Read the entire file back
with `repair_check.write_dirty_data` before launching the candidate. The
complement differs from the expected image at every byte, so this first write
changes every byte in its prefix.

After the stopped child is killed and reaped, require the exact image equation:

```text
observed_data == expected_data[:1021] + dirty_data[1021:]
```

Control and WAL must remain byte-identical to the clean reference. While the
candidate is stopped, require shared and exclusive lock contention and require
an independent locked reopen attempt to fail without changing any database
file. After the candidate exits, require lock reacquisition. Recovery checks
after the stop use separate locked reopen processes and compare both results to
the independent clean reference.

## Local runtime smoke procedure

Use the existing startup socket helpers to launch the staged candidate with two
separate socket pairs. Send and retain the exact A and B StartupMessages before
launch. Wait for `P`, check that both per-peer receive captures are empty, and
send `p`. Then require the exact stderr stop record and a waitable direct-child
`CLD_STOPPED/SIGSTOP` state. At the stop, the sideband capture must be exactly
`P`, both clients must still have no backend bytes, and the lock must remain
held. Kill and reap the child, confirm lock reacquisition, check the partial
image equation, and observe EOF on both client sockets. Do not send `R`, `r`, a
SQL Query, or any other client input.

The runtime smoke uses local sockets, private temporary directories, standard
library process supervision, and the pinned local compiler. It uses no
production endpoint, user data, real secret, paid service, or external fixture.

## Evidence limits and provenance

This is a fixed int4 test adapter with synthetic preauthorized startup and real
local Linux file and lock adapters. It exercises process interruption while
the Linux kernel and page cache remain running. It does not establish power-loss
or storage-device durability. It does not exercise listener or authentication
behavior, active SQL sessions during repair, or online repair under live SQL
traffic. The staged sources are original BloodPG sources; test tooling uses
Python's standard library and pinned Blood 0.0.26.

## Local evidence on 2027-01-02

Environment: Linux 5.15.0-198-generic x86-64, Python 3.14.5, Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`). The focused builder suite passed
17/17 tests. Normal and release startup-candidate binaries built successfully
under `/tmp/bloodpg-startup-repair.lYe5eFdy/` with the commands above.
The requested uncached Linux gate,
`BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN= scripts/check`,
exited 0. It reported 389/389 Blood tests and completed the existing normal
startup-admission cases with live PostgreSQL checks disabled.

The actual startup-repair stop smoke ran once in each profile through the
existing publication controller and repair/root helpers. It created a separate
clean reference copy, read back a full complement dirty image, started both
socket peers with StartupMessages, observed `P`, granted `p`, and observed the
exact partial-repair stop before `R`. Both runs recorded empty client receive
captures, sideband bytes `P` only, a waitable `SIGSTOP`, complete pipe draining,
`SIGKILL` and reap, lock refusal while stopped, lock reacquisition after kill,
and two separate startup-root reopens at certified WAL end 12472. Both reopened
data images matched the independent clean reference. The existing controller
also completed its original two reopens on each publication root.

The retained local manifests are `/tmp/bloodpg-multisession-interrupt-pv02v_q0/`
for normal and `/tmp/bloodpg-multisession-interrupt-_xvz0yym/` for release.
The runtime smoke runner was an inline local invocation using existing helpers.
At that pre-integration revision, the full gate did not yet run this interrupted
startup smoke automatically. The integrated Linux gate now runs the focused
controller through `tests/int4/multisession_startup_repair_check.py` for both
boundaries, reusing its staged normal publication and recovery-only probes and
building the startup-repair candidate with `--startup-candidate`. The current
gate result is recorded in `docs/plan.md`.
