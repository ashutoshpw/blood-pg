# Linux bounded positional writes

This standalone test constrains the length of positional write requests in a
private staged copy of the Linux probe. It does not change any worktree Blood
source. The builder reuses `tests/linux_interrupt/build.py` and its
`stage_workspace`; all added anchors are exact and fail on source drift. One
binary keeps the existing test-only stop instrumentation without capped writes
as the clean reference. The other caps write requests and adds three partial
write stop events in that staged copy.

## Reproduce

Run on Linux with Blood 0.0.26. The requested output paths must be new paths
inside an existing private temporary directory.

```sh
set -eu
build_dir="$(mktemp -d /tmp/bloodpg-linux-partial.XXXXXXXX)"
PYTHONDONTWRITEBYTECODE=1 BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  python3 tests/linux_partial/build.py "$build_dir/clean-probe" "$build_dir/partial-probe"
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/linux_partial -p 'test_*.py'
PYTHONDONTWRITEBYTECODE=1 python3 tests/linux_partial/check.py \
  "$build_dir/clean-probe" "$build_dir/partial-probe"
rm -rf "$build_dir"
```

The focused check uses only private temporary roots and local subprocesses.
It compares a full seven-query COMMIT run through the clean and capped probes,
then seeds equal dirty data files and compares their completed reopen repairs.
Both comparisons require byte-identical database files and actual backend SQL
reply bytes. The repair comparison snapshots both databases after the first
reopen, then requires byte-for-byte stability after the second reopen.

The check also runs three deterministic interruption cases. The partial probe
self-stops after the first successful capped positional write in publication
three's WAL append, publication three's control body, and the first reopen data
repair. It uses the unchanged process-ledger supervisor, which confirms the
kernel SIGSTOP, independently observes exclusive and shared lock contention,
then sends and reaps SIGKILL. A separate lock probe requires the lock to be
available after that kill. The parent reads the files directly after the
supervisor returns. Because the stopped child is never resumed before SIGKILL,
those reads retain the exact bytes present at STOP. The check requires the
written bytes to form a strict contiguous prefix with no hole.

The two publication stops occur before the new control marker. Direct file
checks require the WAL request prefix or control-body prefix, an unchanged
zero marker, and unchanged bytes outside the written prefix. After each stop,
two separate clean reopen processes return actual SQL responses. The
independent process ledger requires the same old cross-table state both times.
For repair, the test first records an acknowledged COMMIT, then stops during a
partial data overwrite. Two clean SQL reopens must retain that committed state.

## Evidence and limits

The staged request caps are 389 bytes for publication WAL writes, 11 bytes for
control-body writes, and 1,021 bytes for data repair. The repair cap is not a
multiple of the 4,096-byte page size; repeated requests therefore cross a page
boundary at an unaligned offset. Every staged loop still advances by the
actual count returned from the OS call, rejects zero progress and invalid
counts, and retries until the original complete byte range has been written.
The stop events occur only after a successful write result. They do not fake a
returned count or change the complete-write loops.

Some control-body bytes are unchanged between the old and new slot. The file
alone therefore cannot identify one exact write count. The check reports the
full candidate set under the cap instead of selecting the largest candidate.
With the current third slot, counts 8, 9, 10, and 11 produce identical
observed control bytes.

This constrains caller request slices. It does not cause or characterize
spontaneous short syscalls, filesystem reordering, a machine crash, power loss,
or media failure. Successful local `fsync` calls and direct post-kill file
contents make no durability claim. The Linux path in `scripts/check` runs the five unit tests, staged builds
and process check. The commands above reproduce them independently.

On a failed check, the private fixture root is retained and its path is printed
to stderr. A failed build also retains and reports its staged source directory.
Successful temporary workspace cleanup errors fail the command with the path
and OS error.

The project code and synthetic SQL inputs are original BloodPG material. The
staged build copies only the local workspace members used by
`linux_interrupt/build.py`. It imports no pgrust code, fixtures, or generated
translations and contacts no production endpoint, user data source, database
service, or paid service. The staged build uses the pinned local Blood 0.0.26
compiler; the optional full check uses the private PostgreSQL 18.6 reference
build.

### Local run on 2026-12-30

Environment: Linux 5.15.0-198-generic x86_64, Python 3.14.5, Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`), PostgreSQL 18.6.

The focused unit and staged process checks passed. Capped completion produced
byte-identical database files and SQL replies. At the three stop points, the
direct WAL and data prefixes were 389 and 1,021 bytes. The control file matched
all four possible write lengths, 8 through 11 bytes, because the next three
body bytes were unchanged. The two publication cases recovered the old cross-table state;
interrupted repair retained the acknowledged COMMIT after two clean SQL
reopens. Each stop showed lock contention while stopped, parent SIGKILL, and
lock reacquisition afterward.

The requested uncached `scripts/check` command passed: 222/222 Blood tests,
the Linux lock, I/O, file, publication and repair checks, PostgreSQL 18.6 live
oracle checks, both process-ledger restart schedules, and 31 benchmark
contract tests. The command was:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```
