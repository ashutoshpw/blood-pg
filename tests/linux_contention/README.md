# Linux BloodPG writer contention check

This check runs a second, separate unmodified `int4_probe.linux.main` process
while the merged staged interrupt probe is kernel-stopped with the exclusive
database lock held. It owns only private temporary roots and local child
processes.

## Reproduction

From the repository root on Linux with the pinned Blood compiler:

```sh
set -eu
build_dir=$(mktemp -d /tmp/bloodpg-linux-contention-build.XXXXXXXX)
chmod 700 "$build_dir"
trap 'rm -rf "$build_dir"' EXIT
export BLOOD="${BLOOD:-$HOME/.blood/blood}" BLOOD_NO_VERDICT_CACHE=1
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/linux_contention -p 'test_*.py'
"$BLOOD" build int4_probe.linux.main -o "$build_dir/linux-probe"
python3 tests/linux_interrupt/build.py "$build_dir/interrupt-probe"
python3 tests/linux_contention/check.py \
  "$build_dir/interrupt-probe" "$build_dir/linux-probe"
```

The focused command above uses the existing staged builder. It applies the
interrupt hooks to a private copy and never changes the source probe or storage
implementation. The contender binary is built directly from the unmodified
`int4_probe.linux.main` entry.

## Cases and checks

The fixed schedule covers three stages:

| Stage | Staged stop | Required state after holder kill |
|---|---|---|
| Pre-marker COMMIT | `before_marker_write`, after six exact operation replies | Ledger classifies the COMMIT as unpublished |
| Acknowledged COMMIT | `after_reply`, after the complete seventh COMMIT reply | Ledger classifies the COMMIT as published |
| Repair | `before_repair_sync`, after the complete data image write and before `fsync` | Ledger classifies the prior COMMIT as published |

Each stop must be confirmed with Linux `waitid` as a direct child in `SIGSTOP`.
The existing process-ledger lock helper checks shared and exclusive opens of
the same lock file and requires kernel contention before and after the
contender. The actual contender is another unmodified BloodPG process. It
receives the valid changing request
`UPDATE items SET amount = 81 WHERE id = 7`, must exit with its normal failure
status `1` in at most 1.5 seconds, and must emit no stdout. The current
unmodified entry reports the outer error type
`blood failure: std.sys.IoError`; it does not print the underlying `WouldBlock`
errno. The merged lock helper observes `EAGAIN` or `EACCES` for its independent
kernel probes.

Before and after the refused request, the check compares complete bytes for
the lock, control, WAL, and data files. It also compares device and inode
identity, kind, mode, size, link count, owner, and group for those files and
both private directories. It rechecks the kernel stop state and verifies the
holder emitted no more bytes.

The supervisor kills and reaps only the direct staged holder it started. It
then runs two clean reopens and passes their actual SQL response bytes to the
merged independent acknowledgment ledger. With the lock free, the same
`UPDATE` must return `UPDATE 1`, change control and WAL bytes, and remain
visible as amount `81` after two more clean reopens. An unlocked missing-table
query is a negative control: it returns SQLSTATE `42P01` with no file changes,
which distinguishes a SQL error response from the lock refusal.

`test_check.py` has deterministic refusal, failure-artifact, and import-mode
controls. A signalled `-9` exit, unexpected stdout, a different process
status, or a different diagnostic must fail the locked-refusal predicate. The
suite also requires the merged `linux_interrupt.check` parser to load when this
controller is imported as top-level `check`. Additional cases require both the
original and trace-write errors to be reported, and require the private
workspace path to be reported when reference setup fails.

Failed runs preserve a mode-0700 private directory below `/tmp`, including the
root, child captures, and a trace manifest. Successful runs remove their
temporary files.

## Local evidence and limits

The focused check passed on Linux 5.15.0-198-generic x86-64, ext4
(`rw,relatime`), Python 3.14.5, and Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`). All three stages refused the locked
contender; ledger recovery was unpublished for the pre-marker stop and
published for the acknowledged-commit and repair stops. Each unlocked update
and invalid-SQL control passed, and the update survived two independent clean
reopens. All eight deterministic unit controls passed, including signalled
exit, unexpected stdout/status, trace-write failure, reference-setup path, and
top-level import-mode cases.

On 2026-12-30, the requested uncached root command passed with `PG_BIN` unset:
222/222 Blood checks; the Linux lock, I/O, file, publication, and repair
preflights; 44 offline Oracle regressions; 13 transaction tests; 44
process-ledger tests; both clean Linux process-ledger cases; all 18 staged
interruption schedules; 31 benchmark contract tests; the Blood client and
socket checks. No live PostgreSQL reference was run. The root script does not
invoke the eight new refusal, failure-artifact, and import-mode controls or
this owned contention check;
both are run with the focused command above.

The test demonstrates process exclusion while a second BloodPG process tries
to reopen one private database. The kernel and page cache remain alive. The
repair stop follows a successful full write and precedes its sync; no storage
error is injected. This does not model power loss, a device failure, short
writes, failed sync, cross-filesystem behavior, other operating systems,
network client delivery, or production service concurrency. Do not reopen
after a real filesystem I/O failure; this check only reopens after its
controlled process stops and the expected nonblocking lock refusal.

The SQL and wire inputs are the repository's fixed BloodPG process schedule.
The controller reuses `tests/linux_interrupt/check.py` reply parsing,
`tests/process_ledger/check_linux.py` layout and process helpers, and
`tests/process_ledger/ledger.py` response classification. The staged executable
comes from the merged `tests/linux_interrupt/build.py`; the contender comes
from the original `tests/int4/linux.blood`. The only non-Blood test logic is
Python standard-library orchestration. No pgrust code, foreign fixture,
generated translation, external service, production endpoint, user data, or
secret is used.

The shared root gate remains independently reproducible with:

```sh
unset PG_BIN
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check
```

This workstream owns only `tests/linux_contention/`; integrating the new check
into shared CI and updating shared milestone evidence remain with the
integration owner.
