# Linux process interrupt probe

This directory builds a test-only instrumented copy of the merged
`int4_probe.linux.main`. The builder copies the workspace members to a private
temporary directory, checks exact source anchors, applies instrumentation only
to that staged copy, and builds offline with the pinned Blood 0.0.26 compiler.
It does not edit the probe or storage sources in the worktree and does not
implement SQL, WAL, publication, or repair algorithms.

## Build and smoke check

```sh
build_dir="$(mktemp -d "/tmp/bloodpg-linux-interrupt-build.XXXXXXXX")"
trap 'rm -rf "$build_dir"' EXIT
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  python3 tests/linux_interrupt/build.py "$build_dir/probe"
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/linux_interrupt -p 'test_*.py'
python3 tests/linux_interrupt/check.py "$build_dir/probe"
```

The private `mktemp` directory supplies an absolute output path whose parent
exists. The builder refuses to overwrite an existing file. `BLOOD` must report exactly
`blood 0.0.26 (#9278c48e, store vintage #33f2e756)`. The build uses Blood's
`--offline` mode. If an anchor is missing or appears an unexpected number of
times, the build fails before invoking the compiler.

## Event contract

The instrumented executable accepts the same first two arguments as the Linux
probe (`fresh|reopen`, absolute root), followed by an event string. Its stdin
remains the probe's bounded sequence of `Q` frames followed by `X`. Stdout
contains only raw backend replies. Each reply is written once, immediately
after the corresponding receipt check. At a selected boundary, stderr gets
exactly `STOP <event>\n`, then the child sends itself `SIGSTOP`.

Publication events target only publication number three while running `fresh`:

`before_wal_write`, `after_wal_write`, `before_wal_sync`, `after_wal_sync`,
`before_body_write`, `after_body_write`, `before_body_sync`, `after_body_sync`,
`before_marker_write`, `after_marker_write`, `before_marker_sync`,
`after_marker_sync`, `before_reply`, and `after_reply`.

The reply events are restricted to reply seven. `before_reply` is after its
publication receipt has been checked and before its bytes are written;
`after_reply` is after the seventh response has been written. The fixed
COMMIT schedule in the harness emits six earlier responses, so all publication
events and `before_reply` must expose six replies, and `after_reply` must expose
seven.

Repair events target the first data repair during `reopen`:
`before_repair_write`, `after_repair_write`, `before_repair_sync`, and
`after_repair_sync`. The harness prepares each private root with the fixed
successful COMMIT schedule and writes a known dirty data image before reopen.
The repair stop must happen before any response is emitted. The special event
`none` disables stops and is used only to prepare these reopen fixtures.

Write events bracket the existing complete write operation (`write_all_at` for
publication and the full repair write loop). Sync events bracket the existing
sync call. They do not interrupt a short write halfway through the operation.
The harness waits with a bounded timeout, confirms the child is in a waitable
`SIGSTOP` state and sends `SIGKILL`. It parses each reply as an exact
`CommandComplete`/`ReadyForQuery` pair, checks all seven command tags and
transaction statuses, and compares publication-stop stdout byte-for-byte with
the corresponding prefix from a clean COMMIT run. Repair stops require raw
stdout to be empty. Captured stdout and stderr are each capped at 1 MiB while
draining, and every drain checks the process deadline, so continuous output
cannot extend the wait beyond its timeout.

The focused unit tests reject a `CommandComplete` without `ReadyForQuery`, a
trailing `CommandComplete` after reply six, a status-less `ReadyForQuery`, an
early COMMIT, and any repair stdout. They also accept the six-reply prefix and
the complete seven-reply sequence with COMMIT only in reply seven.

## Evidence and limits

On Linux with Python 3.14.5 and Blood 0.0.26, the staged binary built offline.
The strict local smoke harness passed all 18 event stops: 13 showed six exact
replies matching the clean-run prefix, one showed all seven exact replies, and
four repair stops showed empty stdout. Each stop was confirmed through
`waitid`, then the child received `SIGKILL`. The harness used private temporary
roots owned by the test process and only local child processes.

The focused `test_check.py` suite passed 9 tests for exact reply order,
malformed and trailing response rejection, empty repair output, and both drain
bounds.

On 2026-12-30, the requested uncached shared check also exited zero:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

It passed all 222 Blood checks, the Linux lock/file/publication/repair
preflights, the PostgreSQL 18.6 oracle checks, 13 transaction tests, 30
process-ledger tests, the Blood and libpq client checks, and 31 benchmark
contract tests. That run predated shared integration. On Linux, `scripts/check`
now runs the focused controls and smoke check, then invokes the
[separate recovery supervisor](../process_ledger/interrupt.md).

This checks event placement around successful host syscall phases and verifies
incremental reply visibility before killing the child. It does not inject
short writes, failed syscalls, or sync errors; it does not test recovery after
these kills or claim filesystem or power-loss durability. The source probe at
the starting revision `bf39d66` is the provenance for the staged entry. The
fixed COMMIT and SELECT schedule is local BloodPG test input; no pgrust source,
fixture, translation, external service, production endpoint, user data, or
secret is used.
