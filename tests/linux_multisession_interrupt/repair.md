# Staged interruption of locked multi-session repair

This slice builds a private, recovery-only copy of the multi-session candidate.
It caps each data repair `pwrite` request at 1,021 bytes and stops the first
reopen immediately after the first successful request at offset zero. The
builder reuses `build.py` for pinned Blood 0.0.26 and private workspace staging.
It adds no engine or controller changes.

The repair executable is built with the
`int4_probe.multisession_candidate.main` entry, which replaces the staged
publication entry. Its only accepted command
is:

```text
repair-probe reopen-interrupt <absolute-root>
```

That entry calls the existing locked reopen validator. It acquires the
exclusive nonblocking database lock before reading control, WAL, or data,
prepares from those reopened control and WAL bytes, and verifies the recovered
catalog and heap before returning. It has no fresh or publication mode. A
successful uninterrupted invocation writes exactly
`MSL_RECOVERED_END=<decimal>\n` to stdout. The selected repair stop writes
exactly one stderr line and sends `SIGSTOP` to itself:

```text
MSR_STOP=partial_repair_write offset=0 requested=1021 written=1021
```

The marker is emitted after the write result has passed the no-progress and
invalid-count checks and the loop has advanced by the actual returned count.
The controller requires the requested and returned counts to both equal 1,021.
A short write therefore fails the selected event contract. The stop precedes
the next write, `fsync`, readback, SQL session admission, and any stdout.

## Build and pure checks

Run from the repository root on Linux with the pinned Blood 0.0.26 compiler.
Output paths must be new absolute paths under an existing private directory.

```sh
set -eu
build_dir="$(mktemp -d /tmp/bloodpg-msi-repair.XXXXXXXX)"
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/repair_build.py "$build_dir/repair-probe"
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/repair_build.py --release "$build_dir/repair-probe-release"
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/linux_multisession_interrupt -p 'test_*.py' -v
```

The builder checks exact, function-scoped anchors and writes only into a
private staged workspace. A failed stage is retained beside the requested
output and named in the error. The pure tests check source drift, stop-marker
framing, exact file lengths, a changed prefix, an unchanged tail, and the full
partial-image equation. They also verify that original workspace sources stay
byte-identical and that the compiled entrypoint accepts only the locked reopen
mode.

## Controller handoff

The publication controller owns the two client streams, event stream, child
supervision, and retained failure artifacts. It should use the existing
`after_marker_sync` and `post_reply` publication cases, then invoke the repair
probe only after killing and reaping the original process.

For `after_marker_sync`, stop after A1 through A4 and B1 through B2, then send
B3 and require no COMMIT response. The existing pending evidence must show A
active at xid 4 and B publication-pending at xid 5, with matching pending and
prepared publication tokens. After the marker sync stop, classify B's lost
reply as published and require certified end 12,472. Recovered rows must be
`(1, 10), (2, 201)`; A's uncommitted `(1, 11)` must be absent.

For `post_reply`, receive and validate the complete B3 COMMIT and ReadyForQuery
response before stopping and killing the original process. A remains active
through that response. Recovery must retain the acknowledged B commit, return
end 12,472, and validate the same exact rows.

Before modifying the actual derived data file, make a clean reference in a
separate private root. Byte-copy the published lock, control, WAL, and data
files into distinct files; verify that none shares an inode with the original
root. Keep the control and WAL bytes identical. Run the clean publication probe
as `probe reopen-interrupt <reference-root>`. Require end 12,472 and retain its
fully repaired 65,536-byte data image as the expected image. The locked Blood
validator checks the catalog and exact B-committed rows in this reference run.

Seed the actual root's data file with the bitwise complement of every expected
byte. Read it back and verify all 65,536 bytes before starting the repair
probe. This makes every expected/dirty byte pair different. At the stopped
repair, use an independent lock descriptor to require nonblocking shared and
exclusive lock contention. Also launch a separate clean `probe
reopen-interrupt <actual-root>` process. It must fail to acquire the lock, and
control, WAL, and data bytes must match snapshots taken immediately before and
after that refused attempt. Do not resume the stopped repair child.

After the controller sends `SIGKILL` and reaps the direct child, check lock
reacquisition. Read the actual data image directly and require:

```text
observed == expected[:1021] + dirty[1021:]
```

The pure validator also rejects a no-op prefix, a complete image, changed tail
bytes, a hole in the prefix, incorrect image lengths, or a marker count other
than 1,021.

Then launch two distinct clean `probe reopen-interrupt <actual-root>` child
processes. Each must acquire the lock independently, return exactly
`MSL_RECOVERED_END=12472\n`, and pass the locked catalog and heap row checks.
Control and WAL must remain byte-identical to their post-publication snapshots.
The complete data images after both reopens must equal each other and the
separate clean reference image. Preserve raw output, return codes, wait status,
lock-probe results, and pre/post file snapshots on any failure.

## Scope and evidence limits

This tests locked startup recovery before session admission after a process
kill. It makes no online repair or architecture claim. `SIGKILL` leaves the
Linux kernel and page cache running. The 1,021-byte cap stages a caller request
boundary; it does not model spontaneous short writes, power loss, or device
failure. The expected image uses the merged local BloodPG recovery path and
must be paired with the controller's independent publication and client
acknowledgment evidence.

The staged code and SQL schedule use original BloodPG sources. The builder
uses Python's standard library, private temporary directories, local sockets,
and the pinned local Blood 0.0.26 compiler. No external fixture, production
endpoint, user data, real secret, paid service, or generated translation is
used.
