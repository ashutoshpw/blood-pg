# QEMU guest restart check

Status: the default synced dirty-repair, explicit commit-stop,
`recovery-write-interrupt`, `recovery-partial-write`, three `commit-interrupt`
event schedules, both `partial-publication-interrupt` events, and both separate
post-stop guest-sync controls passed
bounded guest-to-guest SQL restarts with Blood 0.0.26 built for
`BLOOD_CPU=generic`, QEMU 6.2 TCG, Ubuntu's 5.15.0-198 guest kernel, and private
64 MiB ext4 images. The interrupt schedules used the hash-pinned staged probe.
The COMMIT runs listed below were rerun after the byte-exact stop-marker
correction documented below. `after_marker_write` uses the staged probe's
existing hook between marker write and marker sync.
The earlier default-build failure remains recorded below; these results do
not identify its cause.

This is an opt-in Linux test. The controller runs a hash-pinned build of the
existing, unmodified `tests/int4/linux.blood` probe, extracts hash-pinned
kernel packages under a mode-0700 temporary directory, and launches QEMU
directly as an unprivileged child. The guest sees one private virtio block
image, no network, and no host mount or device. QEMU uses TCG, one vCPU, 256
MiB RAM, no display or monitor, and a private local Unix serial socket. Each
guest has a 90-second limit; the controller caps serial output at 2 MiB and
QEMU stderr at 256 KiB.

## Schedules

`--schedule synced-dirty-repair` is the default and preserves the original
schedule described below: after the seed probe exits, guest init zeros only the
derived `data` file, runs guest-wide `sync`, and measures it. Independently,
the controller validates the actual COMMIT response and confirms the dirty
measurement before killing QEMU. There is no handshake ordering the host's
COMMIT validation relative to the guest's zero-and-sync work.

`--schedule commit-stop` selects a distinct immediate-stop schedule. The seed
guest runs the same seven SQL operations and exits the probe with status zero.
The external controller validates the actual complete `COMMIT` response as
`CommandComplete(COMMIT)` plus `ReadyForQuery(I)`, then SIGKILLs the direct QEMU
child before recording the validated response or stage update to the host
workspace. The guest init script keeps the probe input in its initramfs and
does no derived-data write, `sync`, data measurement, or other guest disk work
after the probe exits. Its SQL end marker carries the probe exit status to the
controller.

The commit-stop recovery guest does not require an all-zero data file and does
not report a dirty-input repair. It opens the database through two separate
`reopen` probe processes, checks each response with the same independent
process ledger, and checks the exact pinned expected data-image SHA-256 after
each reopen. The evidence records the selected schedule, ordered stage history,
validated seed replies, direct QEMU exit status, both recovery replies, both
data hashes, and the ledger classification. Successful runs print the ordered
stage history before removing their private workspace; failed runs retain it.

`--schedule recovery-write-interrupt` reuses the synced dirty seed and the
pinned clean generic probe. The seed probe exits after its seven SQL
operations; guest init then zeros the derived `data` file, runs guest-wide
`sync`, and measures it. Independently, the controller validates the actual
COMMIT response and confirms the all-zero measurement before killing its direct
QEMU child. There is no handshake ordering COMMIT validation relative to the
guest's zero-and-sync work. A second guest measures the all-zero input, then
runs the pinned staged generic probe from
`tests/linux_interrupt/build.py` with `after_repair_write`. Guest init captures
the probe's stdout and stderr in private initramfs files, checks the exact stop
text, confirms the target PID is still in `/proc` state `T`, requires zero
stdout bytes, and reports the measured stderr length. The controller rejects
any serial bytes between the request marker and this stop report, so no SQL
reply may have been emitted. It measures the derived file after all repair
`pwrite` bytes and before the repair `fsync`, then kills only the direct QEMU
child while the targeted guest process remains stopped.

A third guest boots the same private ext4 image with the clean generic probe.
It requires the dirty input to still be the all-zero image, then starts two
separate ordinary `reopen` processes. The controller validates both raw SQL
responses through the independent process ledger and checks the exact derived
data digest after each process. The intermediate digest from the stopped guest
is byte evidence of what that guest observed after the writes; it is not
treated as proof that those bytes survived the QEMU stop. SQL recovery and
image comparison are separate checks. The third guest's zero image is a strict
precondition for witnessing that it repaired the data again. If intervening
writeback changes that image before measurement, the controller reports the
repeat-repair witness as unavailable; that result alone is not a database
correctness failure.

`--schedule recovery-partial-write --partial-probe PATH` uses the capped
staged probe produced by `tests/linux_partial/build.py`. The seed guest first
returns an actual acknowledged COMMIT response; guest init then zeros the
derived data file and runs a guest-wide sync. The controller checks both the
COMMIT reply and the zero measurement before killing only its direct QEMU
process. There is no handshake ordering the controller's COMMIT validation
relative to the guest's zero-and-sync work. Separately, the controller runs
the clean generic probe on a private native root, checks two SQL reopens with
the process ledger, and retains that exact 65,536-byte image as the reference.
Its SHA-256 must also equal the pinned expected clean-image digest before the
controller uses it; matching native reopen bytes alone do not establish that
the reference is clean.

The second guest captures the pre-write bytes, then runs the staged probe with
`partial_repair_write`. The builder caps each data repair write request at
1,021 bytes and stops after the first successful repair write. Guest init
requires the exact `STOP partial_repair_write\n` marker, confirms the target
PID remains in state `T`, and requires empty SQL stdout. It returns the
pre-write and intermediate data bytes to the controller as hex. The
controller compares every intermediate byte to a clean-reference prefix
followed by the unchanged pre-write suffix. Matching prefix lengths describe
image equivalence only: zero-valued reference bytes can make multiple
lengths produce the same image, so they do not reveal the actual syscall byte
count. The controller kills the direct QEMU process after capturing the image
without an extra guest-wide sync.

A third guest measures and returns its input image before running recovery.
That input is recorded separately from the intermediate image. It then runs
two independent ordinary SQL reopens. Both replies must satisfy the process
ledger, and the complete 65,536-byte data image after each reopen must equal
the native reference byte-for-byte. This checks the observed intermediate
guest bytes, bytes visible on the new boot, and the image applied by recovery
as separate observations. If the new-boot input already equals the native
reference, evidence classifies the image as `already_clean_unchanged` and does
not claim a repair. If it differs and the first reopen produces the exact
reference, evidence classifies an `observed_repair_transition`.

`--schedule commit-interrupt --commit-event before_marker_write`,
`--commit-event after_marker_write`, and `--commit-event after_marker_sync`
are separate full-system cases. Each controller invocation formats a fresh private ext4
image, boots the staged generic probe for its seed, and boots one clean generic
probe for recovery. The staged probe stops the third publication at the
selected event while the COMMIT query is still in flight. Guest init captures
stdout and stderr, confirms the exact event marker and target PID in `/proc`
state `T`, and copies only the captured response prefix to serial. The host
requires six exact operation responses, rejects any COMMIT bytes, validates
the stopped-process report, and only then SIGKILLs the direct QEMU child. The
`after_marker_write` case adds no guest-wide sync between the staged marker
write and the stop.

The seed path does not zero or intentionally dirty the data file and runs no
extra guest `sync`. The recovery guest records its measured data image before
the first SQL reopen without assuming it is zero or that a repair occurred.
Two separate ordinary reopen processes must return actual SQL responses that
the process ledger classifies as wholly unpublished before marker write or
published after marker sync. At `after_marker_write`, the ledger accepts either
state only when both tables and both reopen processes agree. The controller
selects the pinned native image reference from that independently decoded SQL
state, then requires both post-reopen images to match it exactly.

## Partial WAL and control-body publication interruptions

`--schedule partial-publication-interrupt --partial-event partial_wal_write`
and `--partial-event partial_body_write` run separate fresh private ext4
images with the staged generic probe from `tests/linux_partial/build.py`.
The original clean generic probe creates independent native references for
the six-operation unpublished state and the acknowledged COMMIT state. Both
references use two clean SQL reopens through the process ledger, and their
data images must match the pinned unpublished and committed digests.

The seed guest confirms the exact SQL input length and SHA-256 separately from
its stopped-process observations. The staged process must stop at the
requested event in `/proc` state `T`; guest init checks the exact stop marker
with `cmp`, copies that marker to serial for byte-for-byte host validation,
and reports the six real SQL replies. The host compares those replies with the
clean six-response prefix and requires an empty, disconnected COMMIT entry.
While the process remains stopped, the guest returns complete control, WAL,
and data images for comparison with the native layouts.

For `partial_wal_write`, the observed WAL must be a strict append prefix of
the native committed WAL, no longer than the 389-byte request cap. Its
file-size delta reports the bytes present in the append. Control and data
must match the native old layout. For `partial_body_write`, the WAL must
already match the native committed WAL; the third control body must be a
strict in-place prefix of at most 11 bytes, all bytes outside the body remain
old, and the marker remains zero. When unchanged body bytes make multiple
prefix lengths equivalent, the check reports every candidate and does not
claim an actual syscall byte count.

After capturing those stopped-guest bytes, the controller kills only its
direct QEMU child without another guest-wide sync. A new guest captures
complete bounded `control`, `wal`, and `data` images before its first SQL
reopen. For each file, the controller reports size, SHA-256, and exact byte
matches against the stopped guest, native old layout, and native complete
layout. Data is compared with the native data images after their clean SQL
reopens, not with the pre-reopen data bytes in the file snapshots. If an input
matches none of those exact images, the report leaves it unmatched; it does
not infer a prefix from a difference.

Both clean SQL reopens must show the wholly unpublished old state through the
independent `PRE_MARKER` ledger, and both full post-reopen data images must
match the pinned old native digest.

`--schedule partial-publication-sync-control` is a distinct private control
for both `--partial-event` values. It confirms the target process is stopped
and verifies the exact stop marker, calls guest `/bin/busybox sync` once, then
captures the probe replies and stopped `control`, `wal`, and `data` images.
The host kills the direct QEMU child only after those captures. On the next
boot it records all three input files before SQL and compares them by exact
byte equality with the stopped and native images. The two clean SQL reopens
still have to show `PRE_MARKER` and reproduce the pinned old data digest.
This control demonstrates how an explicit guest-wide sync changes the
guest-visible next-boot input; it makes no host-crash or power-loss claim.

## Result

The seed guest mounted the private ext4 image itself at `/mnt/db`, created the
private database root, and ran the existing `int4_probe.linux.main` probe. It
returned all seven expected operation responses. The controller parsed the
actual final `COMMIT` response as `CommandComplete(COMMIT)` followed by
`ReadyForQuery(I)` through the existing independent process ledger before it
sent SIGKILL to the direct QEMU child. The probe had exited cleanly by then.

After the probe exited, the guest init script replaced only the derived `data`
file with 65,536 zero bytes, ran guest-wide `sync`, and measured its SHA-256 as
`de2f256064a0af797747c2b97505dc0b9f3df0de4f489eac731c23ae9ca9cc31`.
Only after that phase completed did the controller SIGKILL the direct QEMU
child; it exited with status `-9`. The guest-wide `sync` can flush earlier
filesystem writes, including the acknowledged transaction. This default
schedule alone does not establish survival after an immediate stop following
acknowledgment; the separate schedule below tests that boundary.

The controller booted a new guest with the same disk image. Its first separate
reopen returned `items=(7,80)` and `created=(9,90)`, and changed the derived
data image to
`0fc0083cc54c04b8b6b7891a19f69e5cbe83658d42c8889c138e4c35cbf52cce`.
The second separate reopen returned both rows again and left the data image
unchanged. Both data hashes matched the independent clean native reference
below. The full raw-response ledger classified the acknowledged COMMIT as
published after both reopens.

The `commit-stop` schedule also passed using a fresh private ext4 image and the
same generic probe. The controller received the seed probe's zero exit marker,
validated all seven responses including the complete COMMIT `C` and `Z` frames
with `ReadyForQuery(I)`, and killed the direct QEMU child with status `-9`.
There was no seed data-file zeroing, guest-wide sync, data measurement, or
host evidence-file update between COMMIT validation and the kill. The printed
stage sequence places `seed-commit-stop-child-killed` immediately after
`seed-sql-exchange`.

Two separate reopens in the new guest returned `items=(7,80)` and
`created=(9,90)`. The process ledger reported `outcome=clean`,
`commit_acknowledged=true`, `recovered_state=published`, and two recovery
passes. Both post-reopen data images matched
`0fc0083cc54c04b8b6b7891a19f69e5cbe83658d42c8889c138e4c35cbf52cce`. This
schedule makes no dirty-input repair claim.

The `recovery-write-interrupt` run used the same seven-response seed. After the
seed probe exited, guest init zeroed and synced the derived data file. The
controller independently validated the idle COMMIT acknowledgment and
confirmed the dirty measurement before killing the seed QEMU child. There was
no handshake ordering host validation relative to the guest's disk work. The
synced dirty input measured as
`de2f256064a0af797747c2b97505dc0b9f3df0de4f489eac731c23ae9ca9cc31` in both
the seed and interrupt guests. The interrupt guest reported its targeted
process stopped at `after_repair_write`, with state `T` and zero SQL stdout.
Before data `fsync`, that guest measured
`0fc0083cc54c04b8b6b7891a19f69e5cbe83658d42c8889c138e4c35cbf52cce`, matching
the independent clean reference. After the direct QEMU child was killed, the
third guest again measured the all-zero input before recovery. That zero image
is the strict precondition for witnessing a repeated repair; a writeback that
changes it before measurement makes this witness unavailable without itself
classifying database correctness. Its two
separate SQL reopens returned `items=(7,80)` and `created=(9,90)`; the ledger
classified the acknowledged COMMIT as published with two recovery passes.
Both post-reopen images matched the same exact digest. This establishes that
the new guest repaired the dirty input again and that the observed SQL rows
alone were not used to infer byte repair.

The `recovery-partial-write` run used the same acknowledged COMMIT and synced
zero image. The staged probe stopped on the exact `partial_repair_write` event
with the target in state `T`, zero SQL stdout, and the exact marker bytes. The
interrupted guest observed SHA-256
`6b1430253d66f6d7410bd6fff01b6cf9c6985d416e9f79199a6de24635b005f5` for the
intermediate data image. Its bytes matched the clean native reference through
an image-equivalent prefix length from 88 through 1,021 followed by the exact
unchanged zero suffix. This range is not a measurement of the syscall's
returned byte count.

The direct QEMU child was killed after the intermediate image capture without
an extra guest-wide sync. On the new boot, before any SQL reopen, the input
image measured as the all-zero hash
`de2f256064a0af797747c2b97505dc0b9f3df0de4f489eac731c23ae9ca9cc31` and did
not match the intermediate image. Two independent recovery processes returned
ledger-validated published rows. After each process, the complete data bytes
exactly matched the clean native reference, whose hash was
`0fc0083cc54c04b8b6b7891a19f69e5cbe83658d42c8889c138e4c35cbf52cce`. The
controller classified this as an observed repair transition because the
measured new-boot input was zero and differed from that clean image.

Both `commit-interrupt` cases passed on separate fresh private images. At
`before_marker_write`, the staged PID was confirmed in state `T`; its captured
prefix contained the six exact expected operation responses and no COMMIT
response. Its stop report recorded `pid=127`, `state=T`, `stdout_bytes=129`,
and `stderr_bytes=25`. The controller then killed only the direct QEMU child,
which exited with status `-9`. The recovery guest measured
`de2f256064a0af797747c2b97505dc0b9f3df0de4f489eac731c23ae9ca9cc31` before
reopen. Two independent SQL processes returned `items=(7,70)` and the exact
missing-relation response for `created`. The ledger classified
`outcome=pre_marker`, `commit_acknowledged=false`, and
`recovered_state=unpublished`. Both final data images matched the pinned
unpublished native reference
`a65ea7a1542f4404591259940b3ba25014ce24a45f62f30eda3a9ef5fef96f21`.

At `after_marker_sync`, the staged PID was also confirmed in state `T` with the
same six-response prefix and no COMMIT response. Its stop report recorded
`pid=127`, `state=T`, `stdout_bytes=129`, and `stderr_bytes=23` before the
direct QEMU child was killed with status `-9`. The recovery guest measured the
same before-state digest shown above. Two separate SQL processes returned
`items=(7,80)` and `created=(9,90)`. The ledger classified
`outcome=marker_synced_reply_lost`, `commit_acknowledged=false`, and
`recovered_state=published`. Both final data images matched the pinned
published native reference
`0fc0083cc54c04b8b6b7891a19f69e5cbe83658d42c8889c138e4c35cbf52cce`.
The initial measurement is recorded evidence only; these runs make no repair
or host-cache survival claim.

At `after_marker_write`, the staged PID was confirmed in state `T` with six
exact operation responses and no COMMIT bytes (`stdout_bytes=129`;
`stderr_bytes=24`). The controller killed the direct QEMU child with status
`-9`. The independent ledger classified `outcome=marker_uncertain`,
`commit_acknowledged=false`, and `recovered_state=unpublished` across two
separate ordinary SQL reopens. Both returned `items=(7,70)` and the exact
missing-relation response for `created`. The pre-reopen image measured
`de2f256064a0af797747c2b97505dc0b9f3df0de4f489eac731c23ae9ca9cc31`; both
post-reopen images matched the unpublished native reference
`a65ea7a1542f4404591259940b3ba25014ce24a45f62f30eda3a9ef5fef96f21`. This
run observed the unpublished branch only. Offline controls accept the
published branch when both reopens agree and reject mixed states, drift, and a
wrong hash on either reopen.

Two initial `after_marker_write` guest invocations reached the marker-uncertain
ledger and unpublished SQL state, then failed while formatting controller
evidence because the uncertain outcome has no event-predicted expected state.
The first failed before the final image-validation record; the second completed
image validation before the success message hit the same optional-state access.
The output now records the independently decoded ledger state. A fresh
private-image run passed the full schedule above.

## Stop-marker regression correction

Review of PR #102 found that the first guest implementation compared captured
stderr through shell command substitution. BusyBox `sh` discards NUL bytes in
that substitution, so a same-length stop marker whose final newline had been
replaced with NUL still compared equal; the byte-count check did not catch it.
The first full-system `after_marker_sync` pass therefore did not prove the
marker bytes were exact.

The repair and COMMIT interruption paths now share `confirm_stopped_probe`
for the bounded `/proc` PID state checks and `verify_stop_marker` for the
marker. That verifier creates the expected bytes with BusyBox `printf`, checks
the exact size, and uses BusyBox `cmp -s` for the byte comparison. The paths
retain their distinct stdout requirements: zero bytes during interrupted
repair, and a bounded captured prefix that the controller parses as exactly
six operation responses during COMMIT. All recovery schedules that measure
before and after each of two reopens now share one shell case branch.

The focused regression writes the expected marker with its final newline,
confirms BusyBox `cmp` accepts it, replaces only that byte with NUL, confirms
the legacy command-substitution comparison still returns success, and requires
`cmp` to return mismatch. All full-system COMMIT events and `scripts/check`
were rerun after this correction.

A separate live malformed-marker negative used a private initramfs copy and a
fresh guest image. It replaced the captured `STOP after_marker_sync` newline
with NUL. The guest rejected it, and `QemuGuest.wait_for` reported the complete
`BPG:FAIL:commit-stop-marker-mismatch` line. The injected edit stayed in a
private temporary initramfs and was not committed.

## Fragmented guest failure diagnostics

The controller waits for a complete newline-terminated `BPG:FAIL:` line when
QEMU delivers it in fragments. It reports the completed line before accepting
any later success marker. If the failure line ends at stream close or the
deadline, or a later success marker arrives before its newline, the controller
fails closed with the captured prefix. The existing guest deadline and 2 MiB
serial cap still bound this wait.

## Clean native references

The expected repaired-data SHA-256 is
`0fc0083cc54c04b8b6b7891a19f69e5cbe83658d42c8889c138e4c35cbf52cce`. This
reference uses the hash-pinned generic probe on a fresh private host directory:
it runs the six setup operations and acknowledged COMMIT, replaces only the
derived data file with zero bytes, then runs two separate recovery processes
and checks their raw responses with the independent process ledger. It supplies
a clean content reference for this fixed schedule, not a filesystem crash or
durability claim.
The same digest is the exact expected post-reopen image for `commit-stop`; that
mode does not infer a repair from its first measurement.

The in-flight COMMIT cases use two clean native references from the same
hash-pinned generic probe. Each reference starts in a fresh private host
directory, runs the six fixed operations plus either `ROLLBACK` or `COMMIT`,
then performs two separate ordinary reopens. Raw SQL responses are checked by
the process ledger and the data file is hashed after each reopen; no data file
is zeroed or otherwise intentionally dirtied.

| Native terminal | Ledger state | Expected data SHA-256 |
| --- | --- | --- |
| `ROLLBACK` | unpublished | `a65ea7a1542f4404591259940b3ba25014ce24a45f62f30eda3a9ef5fef96f21` |
| `COMMIT` | published | `0fc0083cc54c04b8b6b7891a19f69e5cbe83658d42c8889c138e4c35cbf52cce` |

Reproduce both hashes with the local process ledger and the hash-pinned
generic probe. This creates only private native process roots under
`$scratch/native-commit-references`:

~~~bash
PYTHONDONTWRITEBYTECODE=1 python3 - "$scratch/probe-generic" "$scratch/native-commit-references" <<'PY'
from pathlib import Path
import hashlib
import sys

sys.path.insert(0, "tests/process_ledger")
import check_linux
import ledger

probe = Path(sys.argv[1]).resolve(strict=True)
parent = Path(sys.argv[2]).resolve()
parent.mkdir(mode=0o700)
expected = {
    "ROLLBACK": (ledger.Outcome.ROLLED_BACK, ledger.RecoveryState.UNPUBLISHED,
                 "a65ea7a1542f4404591259940b3ba25014ce24a45f62f30eda3a9ef5fef96f21"),
    "COMMIT": (ledger.Outcome.CLEAN, ledger.RecoveryState.PUBLISHED,
               "0fc0083cc54c04b8b6b7891a19f69e5cbe83658d42c8889c138e4c35cbf52cce"),
}
for terminal, (outcome, state, digest) in expected.items():
    root = parent / terminal.lower()
    root.mkdir(mode=0o700)
    raw = check_linux.run_child(probe, "fresh", root, check_linux.QUERY_PREFIX + (terminal,))
    replies = check_linux.split_at_ready(raw, 7, f"native {terminal} seed")
    names = (*check_linux.OPERATION_PREFIX, terminal.lower())
    operations = tuple(ledger.OperationResponse(name, reply) for name, reply in zip(names, replies, strict=True))
    observations = []
    image_hashes = []
    data = root / "database" / "data"
    for number in (1, 2):
        raw = check_linux.run_child(probe, "reopen", root, check_linux.RECOVERY_QUERIES)
        recovery = check_linux.split_at_ready(raw, 2, f"native {terminal} reopen {number}")
        observations.append(ledger.RecoveryObservation(recovery[0], recovery[1]))
        image_hashes.append(hashlib.sha256(data.read_bytes()).hexdigest())
    report = ledger.evaluate_process_run(ledger.ProcessRun(outcome, operations, tuple(observations)))
    if report.recovered_state is not state or image_hashes != [digest, digest]:
        raise SystemExit(f"native {terminal} reference mismatch: {report}, {image_hashes}")
    print(f"{terminal}: {report}; reopen data SHA-256 {image_hashes[0]} -> {image_hashes[1]}")
PY
~~~

Run from the repository root after building `$scratch/probe-generic` as shown
below:

~~~bash
PYTHONDONTWRITEBYTECODE=1 python3 - "$scratch/probe-generic" "$scratch/native-reference" <<'PY'
from pathlib import Path
import hashlib
import sys

sys.path.insert(0, "tests/process_ledger")
import check_linux
import ledger

probe = Path(sys.argv[1]).resolve(strict=True)
if hashlib.sha256(probe.read_bytes()).hexdigest() != (
    "be181405b0e37adbcfa0d735e8b2468053732d6b209ebcc7a6cefe68bb602401"
):
    raise SystemExit("generic probe hash mismatch")
root = Path(sys.argv[2]).resolve()
root.mkdir(mode=0o700)
seed = check_linux.run_child(
    probe, "fresh", root, check_linux.QUERY_PREFIX + ("COMMIT",)
)
seed_replies = check_linux.split_at_ready(seed, 7, "native seed")
data_path = root / "database" / "data"
data_path.write_bytes(bytes(check_linux.DATA_BYTES))
if data_path.read_bytes() != bytes(check_linux.DATA_BYTES):
    raise SystemExit("failed to stage the zero data image")
observations = []
for number in (1, 2):
    raw = check_linux.run_child(
        probe, "reopen", root, check_linux.RECOVERY_QUERIES
    )
    replies = check_linux.split_at_ready(raw, 2, f"native reopen {number}")
    observations.append(ledger.RecoveryObservation(replies[0], replies[1]))
    digest = hashlib.sha256(data_path.read_bytes()).hexdigest()
    print(f"reopen{number} data SHA-256 {digest}")
    if digest != "0fc0083cc54c04b8b6b7891a19f69e5cbe83658d42c8889c138e4c35cbf52cce":
        raise SystemExit("clean native repair reference mismatch")
operations = tuple(
    ledger.OperationResponse(name, reply)
    for name, reply in zip(
        (*check_linux.OPERATION_PREFIX, "commit"), seed_replies, strict=True
    )
)
report = ledger.evaluate_process_run(
    ledger.ProcessRun(ledger.Outcome.CLEAN, operations, tuple(observations))
)
if (
    report.recovered_state is not ledger.RecoveryState.PUBLISHED
    or not report.commit_acknowledged
):
    raise SystemExit(f"native process ledger mismatch: {report}")
print(f"native process ledger: {report}")
PY
~~~

Flipping only byte 65535 of the clean 65,536-byte reference image produces
`e37eafd44176c1d18f558d2bef47d6a75b183faf0e71aa9835902414f5254f2c`. The
focused negative control supplies this stable wrong digest for both recovery
measurements and requires the validator to reject it.

The probe reads stdin until EOF. A serial connection stays open between guest
phases, so the guest init script reads the controller's known, bounded request
length into a private temporary file and redirects the unmodified probe's
stdin from that regular file. This gives the probe EOF without closing the
serial channel that carries its raw SQL replies.

The kernel config has `VIRTIO_PCI=y`, so virtio PCI is built into the kernel.
Only `virtio_blk` is a module; the guest loads that module from the extracted
matching modules package. It does not load a `virtio_pci` module.

## Original default-build evidence

On the Linux host, the default build of the existing probe completed the
COMMIT schedule and two independent reopen processes. The existing
`tests/process_ledger/check_linux.py` helper classified that host run as
published.

The same default-built binary, when run in the guest under QEMU TCG with the
max CPU model, emitted:

~~~text
blood trap: bounds_check in std.stat_timespec_at at std/sys/fs/stat.blood:204: index 206158430224 out of bounds for len 18
blood crash: SIGILL (signal 4)
~~~

The guest init script confirmed the ext4 mount before starting the probe. The
query stream did not produce any backend response, and the controller could
not establish a COMMIT acknowledgment. A development build of the same source
avoided the bounds trap but exited with `storage.linux_files.Error` during
root validation. The default qemu64 CPU model exited with Illegal instruction
before a probe result. Using EPYC-v3 under TCG emitted warnings for unsupported
CPU features and did not avoid the stat failure. The initial stat-isolation
slice did not try another CPU model.

The initial full-system guest diagnostic reported `cpu=x86_64`,
`atime=8388608`, `mtime=19018633889`, `ctime=13`, and `lstat=ok`. On the host,
the same diagnostic reported `atime=9`, `mtime=11`, and `ctime=13`. The pinned
std source defines the x86-64 Linux offsets as 9, 11, and 13.

The default-built diagnostic under extracted qemu-user emitted a different
malformed stat view and trapped in `std.stat_timespec_at`:

~~~text
cpu=x86_64 atime=274903243760 mtime=274905103229 ctime=13
blood trap: bounds_check in std.stat_timespec_at at std/sys/fs/stat.blood:204: index 274905779328 out of bounds for len 18
blood crash: SIGILL (signal 4)
~~~

A separate `--target x86_64-unknown-linux-gnu` build retained the default
probe hash and YMM instructions; target selection alone did not isolate ISA
effects. The generic build below passes the small stat diagnostic natively and
under qemu-user, and the full guest passes with the generic Linux probe. This
establishes that the generic build works in these checks; it does not explain
the earlier default-build failure. The remaining diagnosis is open across
Blood compiler/runtime, emulation, and guest setup.

## Generic-build comparison

Build the unmodified Linux probe and the retained stat diagnostic with the
pinned compiler. No source or compiler changes are needed. The diagnostic is
run as one binary on the host and under qemu-user with the same private input,
absolute `fresh` path, working directory, locale, and no stdin:

~~~bash
set -eu
repo=$PWD
scratch=$(mktemp -d "${TMPDIR:-/tmp}/bpg-guest-restart.XXXXXX")
chmod 700 "$scratch"
mkdir "$scratch/pkgs"

cd tests/int4
BLOOD_CPU=generic BLOOD_OBJ_CACHE=0 BLOOD_NO_VERDICT_CACHE=1 \
  "$HOME/.blood/blood" build int4_probe.linux.main --offline \
  -o "$scratch/probe-generic"
cd ../guest_restart/stat_diag
BLOOD_CPU=generic BLOOD_OBJ_CACHE=0 BLOOD_NO_VERDICT_CACHE=1 \
  "$HOME/.blood/blood" build guest_stat_diag.main --offline \
  -o "$scratch/stat-diag-generic"
cd "$repo"
~~~

Run the following command blocks in the same shell so `$scratch` remains set.

The generic probe SHA-256 is
`be181405b0e37adbcfa0d735e8b2468053732d6b209ebcc7a6cefe68bb602401` and the
generic diagnostic SHA-256 is
`f3640fbb1e2a332466fbc89e97c446f87fc7ec6086cc01ed717db3d8267fa337`.
Native and qemu-user runs of the generic diagnostic both returned:

~~~text
cpu=x86_64 atime=9 mtime=11 ctime=13
lstat=ok
~~~

The existing process-ledger check also passed through a private wrapper that
execs the extracted `qemu-x86_64 -cpu max` and the generic probe. It classified
COMMIT as published and ROLLBACK as unpublished, with two separate reopens for
each outcome. This is qemu-user evidence only; it is separate from the
full-system guest result.

For that comparison, download and extract qemu-user into the same private
scratch directory; this does not install it:

~~~bash
cd "$scratch/pkgs"
apt-get download 'qemu-user=1:6.2+dfsg-2ubuntu6.32'
qemu_user="$scratch/qemu-user"
mkdir "$qemu_user"
dpkg-deb -x qemu-user_1%3a6.2+dfsg-2ubuntu6.32_amd64.deb "$qemu_user"
sha256sum qemu-user_1%3a6.2+dfsg-2ubuntu6.32_amd64.deb "$qemu_user/usr/bin/qemu-x86_64"
printf 'private stat diagnostic input\n' > "$scratch/stat-input"
"$scratch/stat-diag-generic" fresh "$scratch/stat-input" < /dev/null
"$qemu_user/usr/bin/qemu-x86_64" -cpu max \
  "$scratch/stat-diag-generic" fresh "$scratch/stat-input" < /dev/null
printf '#!/bin/sh\nexec "%s" -cpu max "%s" "$@"\n' \
  "$qemu_user/usr/bin/qemu-x86_64" "$scratch/probe-generic" > "$scratch/qemu-probe"
chmod 700 "$scratch/qemu-probe"
cd "$repo"
PYTHONDONTWRITEBYTECODE=1 python3 tests/process_ledger/check_linux.py "$scratch/qemu-probe"
~~~

## Reproduction

The controller accepts only the pinned probe, BusyBox, kernel packages, QEMU,
and host runtime tools described below. It rejects root execution. It does not
download, install, mount, or change system packages.

First obtain the two kernel packages in a private directory. The downloaded
files are verified by the controller against the package hashes from the
authenticated Jammy package index recorded below.

~~~bash
cd "$scratch/pkgs"
apt-get download \
  'linux-image-5.15.0-198-generic=5.15.0-198.208' \
  'linux-modules-5.15.0-198-generic=5.15.0-198.208'
~~~

Build the clean and staged probes in the same private scratch directory, then
run the opt-in controller from the repository root. Replace `$scratch` with
the same private directory used for the package downloads and build. The first
command preserves the original default schedule; the second selects immediate
stop; the next commands run repair interruptions and both partial-publication
events; the final loop runs all three in-flight COMMIT events, with a new
private ext4 image for each invocation:

~~~bash
PYTHONDONTWRITEBYTECODE=1 python3 tests/guest_restart/check.py \
  --kernel-image-deb "$scratch/pkgs/linux-image-5.15.0-198-generic_5.15.0-198.208_amd64.deb" \
  --kernel-modules-deb "$scratch/pkgs/linux-modules-5.15.0-198-generic_5.15.0-198.208_amd64.deb" \
  --probe "$scratch/probe-generic" \
  --busybox /usr/bin/busybox \
  --qemu /usr/bin/qemu-system-x86_64

PYTHONDONTWRITEBYTECODE=1 python3 tests/guest_restart/check.py \
  --schedule commit-stop \
  --kernel-image-deb "$scratch/pkgs/linux-image-5.15.0-198-generic_5.15.0-198.208_amd64.deb" \
  --kernel-modules-deb "$scratch/pkgs/linux-modules-5.15.0-198-generic_5.15.0-198.208_amd64.deb" \
  --probe "$scratch/probe-generic" \
  --busybox /usr/bin/busybox \
  --qemu /usr/bin/qemu-system-x86_64

BLOOD="$HOME/.blood/blood" BLOOD_CPU=generic BLOOD_OBJ_CACHE=0 BLOOD_NO_VERDICT_CACHE=1 \
  python3 tests/linux_interrupt/build.py "$scratch/probe-interrupt"

BLOOD="$HOME/.blood/blood" BLOOD_CPU=generic BLOOD_OBJ_CACHE=0 BLOOD_NO_VERDICT_CACHE=1 \
  python3 tests/linux_partial/build.py "$scratch/linux-partial-clean" "$scratch/probe-partial"

PYTHONDONTWRITEBYTECODE=1 python3 tests/guest_restart/check.py \
  --schedule recovery-write-interrupt \
  --kernel-image-deb "$scratch/pkgs/linux-image-5.15.0-198-generic_5.15.0-198.208_amd64.deb" \
  --kernel-modules-deb "$scratch/pkgs/linux-modules-5.15.0-198-generic_5.15.0-198.208_amd64.deb" \
  --probe "$scratch/probe-generic" \
  --interrupt-probe "$scratch/probe-interrupt" \
  --busybox /usr/bin/busybox \
  --qemu /usr/bin/qemu-system-x86_64

PYTHONDONTWRITEBYTECODE=1 python3 tests/guest_restart/check.py \
  --schedule recovery-partial-write \
  --kernel-image-deb "$scratch/pkgs/linux-image-5.15.0-198-generic_5.15.0-198.208_amd64.deb" \
  --kernel-modules-deb "$scratch/pkgs/linux-modules-5.15.0-198-generic_5.15.0-198.208_amd64.deb" \
  --probe "$scratch/probe-generic" \
  --partial-probe "$scratch/probe-partial" \
  --busybox /usr/bin/busybox \
  --qemu /usr/bin/qemu-system-x86_64

for event in partial_wal_write partial_body_write; do
  PYTHONDONTWRITEBYTECODE=1 python3 tests/guest_restart/check.py \
    --schedule partial-publication-interrupt \
    --partial-event "$event" \
    --kernel-image-deb "$scratch/pkgs/linux-image-5.15.0-198-generic_5.15.0-198.208_amd64.deb" \
    --kernel-modules-deb "$scratch/pkgs/linux-modules-5.15.0-198-generic_5.15.0-198.208_amd64.deb" \
    --probe "$scratch/probe-generic" \
    --partial-probe "$scratch/probe-partial" \
    --busybox /usr/bin/busybox \
    --qemu /usr/bin/qemu-system-x86_64
done

for event in partial_wal_write partial_body_write; do
  PYTHONDONTWRITEBYTECODE=1 python3 tests/guest_restart/check.py \
    --schedule partial-publication-sync-control \
    --partial-event "$event" \
    --kernel-image-deb "$scratch/pkgs/linux-image-5.15.0-198-generic_5.15.0-198.208_amd64.deb" \
    --kernel-modules-deb "$scratch/pkgs/linux-modules-5.15.0-198-generic_5.15.0-198.208_amd64.deb" \
    --probe "$scratch/probe-generic" \
    --partial-probe "$scratch/probe-partial" \
    --busybox /usr/bin/busybox \
    --qemu /usr/bin/qemu-system-x86_64
  done

for event in before_marker_write after_marker_write after_marker_sync; do
  PYTHONDONTWRITEBYTECODE=1 python3 tests/guest_restart/check.py \
    --schedule commit-interrupt \
    --commit-event "$event" \
    --kernel-image-deb "$scratch/pkgs/linux-image-5.15.0-198-generic_5.15.0-198.208_amd64.deb" \
    --kernel-modules-deb "$scratch/pkgs/linux-modules-5.15.0-198-generic_5.15.0-198.208_amd64.deb" \
    --probe "$scratch/probe-generic" \
    --interrupt-probe "$scratch/probe-interrupt" \
    --busybox /usr/bin/busybox \
    --qemu /usr/bin/qemu-system-x86_64
done
~~~

Remove the scratch files after the comparison and guest run:

~~~bash
rm -rf "$scratch"
~~~

The controller extracts both packages only under its own mode-0700 temporary
directory. It creates a mode-0600 64 MiB raw ext4 image there and passes it as
the guest's sole block device. It uses no KVM, host mount, host device, guest
network, external service, elevation, or host reset. All schedules send
SIGKILL only to the direct QEMU child. The default and recovery-write
interruption wait for their guest phases; `commit-stop` kills immediately
after validating the complete COMMIT and probe-exit status. `commit-interrupt`
waits for the selected marker event, checks the stopped PID and exact
six-response capture, then kills the direct QEMU child. Cleanup also targets
only that direct child. Both interrupt schedules poll the probe's `/proc` state
for at most 30 seconds; the existing 90-second whole-guest timeout and
serial/stderr caps still apply.

When a run fails after workspace creation, the controller leaves the private
mode-0700 workspace in place and prints its path. It retains the private ext4
image, current stage, `ledger.json` with raw SQL response bytes and ledger
result when available, and separate `seed.serial`, `seed.stderr`,
`interrupt.serial`, `interrupt.stderr`, `verify.serial`, and `verify.stderr`
logs. The original failure and any QEMU or workspace cleanup errors are
reported. Successful runs remove their workspace; a cleanup error is reported
with the remaining path.

## Environment and provenance

The host was Ubuntu 22.04.5, Linux 5.15.0-198-generic x86-64, Python 3.14.5,
and Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`). QEMU system
emulation was 6.2.0, Debian package `1:6.2+dfsg-2ubuntu6.31`. The apt package
downloads below were performed with `apt-get download` only; no package was
installed. Package extraction and guest construction used private temporary
directories. The Ubuntu package copyright notices were present in the
corresponding package metadata or extracted package docs. No third-party
source, generated code, binary image, or package artifact is committed here.
The new `after_marker_write` run reused the supplied local pinned assets under
`/tmp/bpg-guest-review.Gk38xZoC` and did not download or install packages.

The active mirror was `mirror.hetzner.com/ubuntu/packages`, Jammy updates.
`gpgv --keyring /usr/share/keyrings/ubuntu-archive-keyring.gpg` reported a
good signature on its `InRelease` from Ubuntu Archive Automatic Signing Key
(2018), fingerprint `F6ECB3762474EDA9D21B7022871920D1991BC93C`. The signed
`InRelease` SHA-256 was
`712a5f4cd6d5fde5efc963858c7e9748ff15e05c6311650173092a505e1d24bc`.
The local `jammy-updates/main` `Packages` index SHA-256 was
`f56d9bf913f8f3d38fd6f676e99ec9372afa760fa1a071badb032be9061f9cfe`; the
`jammy-updates/universe` index SHA-256 was
`88ee6cc159063e93395c585299307043b9610e5fcca78da0afa8a3c5000a1f1c`.
`apt-cache show` reported the package size and SHA-256 fields below, and the
downloaded `.deb` files matched those values.

| Input | Version | Size | SHA-256 |
| --- | --- | ---: | --- |
| linux-image-5.15.0-198-generic `.deb` | 5.15.0-198.208 | 11,587,434 | f92ba2f6e717891165a1288a0c0350d0791176b19c41c180b272b305c9704cb0 |
| linux-modules-5.15.0-198-generic `.deb` | 5.15.0-198.208 | 22,783,104 | c56ec2803fb39d34365e2874cbebd2b9bcaaa1f9adb87f22c77e93277d494bef |
| extracted `vmlinuz-5.15.0-198-generic` | 5.15.0-198.208 | 11,741,416 | e674dce98d3b3f3bca3ffaca1d2a22ed50c36fa2ff530a74c0908867363cd001 |
| extracted `virtio_blk.ko` | 5.15.0-198.208 | 42,353 | 93d3e27adf5e303dec7c96a8a6162989a712ba35c1c05b6465d02a7bf1d2af84 |
| qemu-user `.deb`, Jammy updates/universe | 1:6.2+dfsg-2ubuntu6.32 | 16,014,520 | 8d9c717bfc6e3151e6e12a8ecfd838d2876fd7bd43a2a74d5382e48508c70972 |
| extracted `/usr/bin/qemu-x86_64` | 6.2.0, Debian 1:6.2+dfsg-2ubuntu6.32 | — | 96a4473cf076549900e99c54a8b32d644b88c0bf8fd9e12c1150f75adc23e7e1 |
| QEMU `/usr/bin/qemu-system-x86_64` | 6.2.0, Debian 1:6.2+dfsg-2ubuntu6.31 | — | 55862c768c21fa7d3e72ca1b24797d8ab5b406eb5ef4c9ab9c2280f4e0b8f330 |
| e2fsprogs `/usr/sbin/mkfs.ext4` | 1.46.5-2ubuntu1.2 | — | a7c9ea9ecd5c143f911ff4d52e5770fb18288e14e902480782ea30b6b2f99689 |
| GNU cpio `/usr/bin/cpio` | 2.13+dfsg-7ubuntu0.2 | — | bc7bb1dfe7a262acb015bb2da29f29d9899214717da7d5efa3f10daeffe9c0d1 |
| static BusyBox `/usr/bin/busybox` | 1:1.30.1-7ubuntu3.1 | — | b3c1009e1b5c927e537487c80639cdf404f69e3eb49371d9be5d841672be3ff9 |
| host glibc `/lib/x86_64-linux-gnu/libc.so.6` | 2.35-0ubuntu3.20 | — | c7d1c3f3650a75cfca10e5dc4878552620ee1d7599b6d6b3746845a655769ac5 |
| host loader `/lib64/ld-linux-x86-64.so.2` | 2.35-0ubuntu3.20 | — | 51ef4809d4bef7f5f3a521c2c5af682cd777554a52c3ddd7b1be3f492eca0ad1 |
| Blood CLI `/home/ashutosh/.blood/blood` | 0.0.26 (`#9278c48e`, store `#33f2e756`) | — | f6f1c44da629d35f7fc79dfb3fe16bbc4ed8aaeaba0877659229b579e2413f40 |
| Blood Linux probe, default build | Blood 0.0.26 | — | 78f10a07d523805e6ed7660b3a25ed8a3ebceff505f935a6252d438bc0f5b024 |
| Blood Linux probe, generic build | Blood 0.0.26, `BLOOD_CPU=generic` | — | be181405b0e37adbcfa0d735e8b2468053732d6b209ebcc7a6cefe68bb602401 |
| Staged Linux interrupt probe | Blood 0.0.26, `BLOOD_CPU=generic`, `tests/linux_interrupt/build.py` | — | 0ee866a3e1e4ec9dbd28eca124b42d1c8a5554fbc4391cb6999e91765291cf9f |
| Staged capped partial-repair probe | Blood 0.0.26, `BLOOD_CPU=generic`, `tests/linux_partial/build.py` | — | 952badefc399c26098ebfc9de548e99ce62ae24d7dca6fe73a28fa97add6bb44 |
| Blood stat diagnostic source | Original Blood | — | 2c8eec668eb0f4d26f4f6ddff4d4dd3b1445594b9e14d7ee9240f663a8949256 |
| Blood stat diagnostic, generic build | Blood 0.0.26, `BLOOD_CPU=generic` | — | f3640fbb1e2a332466fbc89e97c446f87fc7ec6086cc01ed717db3d8267fa337 |

The matching host kernel config reported `PROC_FS=y`, `SYSFS=y`, `DEVTMPFS=y`,
`VIRTIO=y`, `VIRTIO_PCI=y`, `VIRTIO_BLK=m`, and `EXT4_FS=y`; the config SHA-256
was `9fc6a5e2fbaa0a9f49bf867c7f2bb0fcd7b222c913c007a63e5bbb185fdf2cff`.
The seed and final recovery guests used the unmodified generic probe. The
recovery-write interruption guest used the staged probe from
`tests/linux_interrupt/build.py`; the partial-write guest used the staged
probe from `tests/linux_partial/build.py`. Both builders used private staged
copies, and the controller verifies the resulting probe hashes before use.
The partial run reused the supplied clean generic probe and pinned kernel
packages under `/tmp/bpg-guest-review.Gk38xZoC` without modifying them. All
guests used static BusyBox, its libc and loader, and the matching
`virtio_blk.ko`. The controller enforces hashes for the clean and staged
probes, kernel packages, extracted kernel and module, BusyBox, QEMU, cpio,
ext4 formatter, libc, and loader.

The controller and focused tests are original BloodPG Python standard-library
code. The guest init script is original test tooling. SQL streams and response
validation reuse the existing `tests/process_ledger/check_linux.py` and
`tests/process_ledger/ledger.py`; the independent ledger uses the local raw
PostgreSQL simple-query decoder. No pgrust code, foreign fixture, generated
translation, production endpoint, user data, or secret is used. No repository
license is asserted here because this checkout has no project `LICENSE`,
`COPYING`, or `NOTICE` file.

## Checks and limits

- Generic probe and stat diagnostic built with Blood 0.0.26, `BLOOD_CPU=generic`,
  `BLOOD_OBJ_CACHE=0`, `BLOOD_NO_VERDICT_CACHE=1`, and `--offline`.
- Generic stat diagnostic passed natively and under extracted qemu-user 6.2
  with `-cpu max`, returning offsets `9/11/13` and `lstat=ok` in both runs.
- `tests/process_ledger/check_linux.py` passed through qemu-user for both
  COMMIT and ROLLBACK, with two separate reopen processes per outcome.
- The opt-in full-system controller passed with QEMU 6.2 TCG. After the seed
  probe exited, guest init zeroed the derived data file and ran guest-wide
  `sync`. Independently, the controller validated the COMMIT acknowledgment
  and confirmed the dirty measurement before killing the direct QEMU child.
  There is no handshake that orders host validation relative to guest zeroing.
  A new guest on the same private ext4 image returned
  the committed rows on two reopens. Both repair hashes matched the clean
  native reference.
- The explicit `commit-stop` full-system run passed on a fresh image. After
  probe exit and complete COMMIT C+Z validation, the direct QEMU child exited
  from SIGKILL with status `-9`. Two new-guest SQL reopens returned both
  committed rows; the ledger reported a clean acknowledged COMMIT and two
  published recovery passes. Both data hashes matched the pinned expected
  image. The printed stage history placed the kill immediately after the seed
  SQL exchange.
- The `recovery-write-interrupt` run passed with three guest boots. The first
  guest exited its seed probe, then zeroed and synced the derived file. The
  controller independently validated the actual idle COMMIT and confirmed the
  all-zero measurement before killing that QEMU child; there is no handshake
  ordering validation relative to guest zeroing. The second guest stopped the
  pinned staged probe at `after_repair_write`; guest init confirmed the process
  remained in state `T` and that stdout was empty. Its pre-sync data measurement
  matched the clean reference. The controller killed the direct QEMU child
  with `-9`. In the
  third guest, two independent clean reopens returned ledger-validated SQL
  responses and each left the exact expected data digest. Its pre-reopen data
  measurement was still all-zero, so the byte repair was independently
  observed in that guest after the interrupted guest's writes.
- The `recovery-partial-write` run passed with three guest boots. The native
  clean reference came from two separate local process reopens. The partial
  guest stopped after the first capped data write with the exact event, `T`
  state, exact stop marker, and zero SQL output. The intermediate bytes
  matched an image-equivalent clean-reference prefix plus the unchanged zero
  suffix; the matching range was 88 through 1,021 bytes, not an actual syscall
  byte count. The direct QEMU child was stopped without an extra guest-wide
  sync. The next boot measured a separate all-zero input image, and two clean
  SQL reopens both returned published rows and produced exact full-image byte
  matches to the independent native reference. Since that observed input was
  zero and differed from the clean reference, this run recorded an observed
  repair transition.
- The clean native reference command above passed twice with the hash-pinned
  generic probe; both reopen hashes were
  `0fc0083cc54c04b8b6b7891a19f69e5cbe83658d42c8889c138e4c35cbf52cce`.
- All four partial-publication guest runs passed with a fresh private ext4
  image per run. Each stopped at the exact requested event in state `T`,
  returned the exact stop marker and six validated SQL replies, and emitted no
  COMMIT bytes. The unsynced schedule killed the direct QEMU child after the
  stopped file capture without another guest-wide sync. The separate sync
  control confirmed the stop, called guest `/bin/busybox sync`, then captured
  the files before the direct QEMU kill.
- Each recovery guest captured `control`, `wal`, and `data` before its first
  SQL reopen. It printed size, SHA-256, and exact matches against the stopped
  guest, native old, and native complete images for each file. A file matching
  none of those exact byte images is reported as unmatched, without a prefix
  classification. The per-file boot inputs were:

  ```text
  unsynced partial_wal_write
    control size=65536 sha256=9c5d9832fa52747618e9c5f96a2aeab740cb21d82551b7ac10d792052fa6fc8f exact=stopped_guest,native_old
    wal     size=12472 sha256=ee421565819c4340064127f59084e95d8003b665ad286b8ffbe74191ac79a33b exact=native_old
    data    size=65536 sha256=de2f256064a0af797747c2b97505dc0b9f3df0de4f489eac731c23ae9ca9cc31 exact=stopped_guest

  unsynced partial_body_write
    control size=65536 sha256=9c5d9832fa52747618e9c5f96a2aeab740cb21d82551b7ac10d792052fa6fc8f exact=native_old
    wal     size=24912 sha256=6bba3a17323abf953100fce20cafbd8237299064f09b596d246b099eaa848c26 exact=stopped_guest,native_complete
    data    size=65536 sha256=de2f256064a0af797747c2b97505dc0b9f3df0de4f489eac731c23ae9ca9cc31 exact=stopped_guest

  synced partial_wal_write
    control size=65536 sha256=9c5d9832fa52747618e9c5f96a2aeab740cb21d82551b7ac10d792052fa6fc8f exact=stopped_guest,native_old
    wal     size=12861 sha256=7d4c4e0fda79152a48ddfa2801d4907e7db2e850aa6d9ad98952f5a636b8a888 exact=stopped_guest
    data    size=65536 sha256=de2f256064a0af797747c2b97505dc0b9f3df0de4f489eac731c23ae9ca9cc31 exact=stopped_guest

  synced partial_body_write
    control size=65536 sha256=9b967948dd1421b83bbc9db363472bdf6592237ca770720e526e697308dc1c8f exact=stopped_guest
    wal     size=24912 sha256=6bba3a17323abf953100fce20cafbd8237299064f09b596d246b099eaa848c26 exact=stopped_guest,native_complete
    data    size=65536 sha256=de2f256064a0af797747c2b97505dc0b9f3df0de4f489eac731c23ae9ca9cc31 exact=stopped_guest
  ```

  The unsynced WAL append was 389 bytes and the next boot showed the 12,472-byte
  native old WAL, so that stopped append was absent from the observed reboot
  input. With the explicit guest sync, the next boot showed the exact 12,861-
  byte stopped WAL. For the body event, the unsynced reboot showed the exact
  native old control image while retaining the complete WAL; the sync control
  showed the exact stopped partial control image and the complete WAL. The
  pre-reopen data input was the same zero image in all four cases, matching the
  stopped guest but not either final native data image. The independent
  `PRE_MARKER` ledger classified two clean SQL reopens in every run as the
  wholly unpublished old state, and both post-reopen data images matched the
  pinned old native digest
  `a65ea7a1542f4404591259940b3ba25014ce24a45f62f30eda3a9ef5fef96f21`. The
  body write still reports image-equivalent prefix candidates 8, 9, 10, and
  11, not an actual syscall byte count. These observations cover guest-visible
  bytes and later guest recovery; they do not establish a physical tear, host
  crash, or power loss.
- An offline false-pass regression supplies the same stable but wrong 65,536-byte
  image after both simulated native SQL reopens. The native reference rejects
  its SHA-256 against the pinned clean digest before that image can be used as
  the comparison target. Separate offline cases classify an already-clean
  restart input as unchanged and a different input followed by the exact
  reference image as an observed repair transition.
- Forty focused `tests/guest_restart/test_controller.py` tests passed,
  including invalid or incomplete COMMIT, wrong recovery images, dirty and
  intermediate image controls, malformed or output-bearing stop reports,
  exact pre-marker, post-write, and post-sync stop controls, six-response
  negative controls, both accepted `MARKER_UNCERTAIN` recovery states,
  mixed-state and drifting-reopen rejection, wrong digest on either reopen,
  fragmented failure diagnostics, stage evidence, schedule-specific init-script
  controls, exact partial-publication markers and input hashes, strict WAL and
  control prefixes, and wrong data on either old-state reopen.
- `BLOOD=$HOME/.blood/blood BLOOD_NO_VERDICT_CACHE=1 scripts/check` passed on
  the task branch. Blood passed 222/222, the process-ledger suite passed 44/44,
  offline oracle checks passed 12 fixtures, 3 extended exchanges, 20
  transaction queries and 44 protocol regressions, and benchmark contracts
  passed 31/31. The guest-restart suite passed 40/40. Linux interruption
  smoke passed all 18 staged stops, and the linux-partial smoke passed both
  publication events plus repair. `PG_BIN` was unset, so live PostgreSQL checks
  did not run.

Reproduce the focused offline regressions with:

~~~bash
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/guest_restart -p 'test_*.py'
~~~

The default schedule deliberately zeros the derived data file and syncs before
QEMU stop; its first reopen repairs that test input. The commit-stop schedule
does not dirty or measure the derived image before the stop and does not claim
that it repaired data. It stops after the probe has exited with a validated
COMMIT reply, so it is distinct from interrupting a transaction in flight.
The `commit-interrupt` schedule stops while COMMIT is in flight at the selected
marker boundaries before marker write, after marker write, and after marker
sync; it records the recovery guest's pre-reopen data image without treating it
as a repair witness. All schedules leave the host
kernel and its page cache running. They do not test a host reset, loss of host
page cache, a power cut, storage-cache loss, device ordering, or storage-device
behavior, and they imply no power-loss durability guarantee.
`recovery-write-interrupt` interrupts the actual repair path.
`recovery-partial-write` checks a staged first write capped at a 1,021-byte
request and separates the intermediate guest image, next-boot input image, and
the exact full image applied by two clean reopens. It does not report the
syscall's actual returned byte count. No case demonstrates a physical torn
sector, a spontaneous kernel short write, host power loss, storage-cache loss,
or a power-loss durability guarantee. The default-build stat/ISA failure also
remains unexplained.
