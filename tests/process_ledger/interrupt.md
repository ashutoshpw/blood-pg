# Linux process interruption ledger

Run the parent supervisor on Linux with absolute paths to the event-instrumented
and ordinary clean binaries:

```sh
python3 tests/process_ledger/check_interrupt.py \
  /absolute/path/to/instrumented-process-ledger-binary \
  /absolute/path/to/clean-process-ledger-binary
```

The instrumented binary accepts `[binary, fresh|reopen, absolute-root, event]`.
For every event the parent sends the existing simple-query `Q` stream and
`Terminate` frame, then closes stdin to deliver EOF. The parent drains stdout
and stderr concurrently under the existing ten-second child deadline. It
requires the exact `STOP <event>\n` stderr line, then uses
`waitid(P_PID, ..., WSTOPPED | WEXITED | WNOHANG | WNOWAIT)` to confirm that
the direct child is kernel-stopped by `SIGSTOP` without consuming a possible
exit status. An independent open-file description must get nonblocking
contention for both exclusive and shared `flock` attempts. This rejects a
child that holds only a shared lock. The parent then sends `SIGKILL` only to
that direct child, waits for it, and requires return code `-SIGKILL`. Captured
stdin, stdout, and stderr remain raw bytes.

## COMMIT publication schedules

Each of the following gets its own fresh synthetic root and an instrumented
`fresh` process running the six-query setup followed by `COMMIT`:

| Hook events | Ledger outcome |
| --- | --- |
| `before_wal_write`, `after_wal_write`, `before_wal_sync`, `after_wal_sync`, `before_body_write`, `after_body_write`, `before_body_sync`, `after_body_sync`, `before_marker_write` | `PRE_MARKER` |
| `after_marker_write`, `before_marker_sync` | `MARKER_UNCERTAIN` |
| `after_marker_sync`, `before_reply` | `MARKER_SYNCED_REPLY_LOST` |
| `after_reply` | `CLEAN` |

The first thirteen schedules must produce exactly six operation responses and
an empty, disconnected COMMIT response. `after_reply` must produce all seven
complete operation responses, including COMMIT, before the parent kills the
child. The parent seeds known dirty derived data, starts two separate clean
`reopen` processes, checks their actual SELECT response frames with the
existing `evaluate_process_run` ledger, and compares control and WAL bytes
after each reopen. The first reopen must replace the dirty data image; the
second must preserve the repaired data bytes exactly.

## Repair interruption schedules

For each repair event, a clean `fresh` process first acknowledges COMMIT. The
parent then overwrites the derived data with a known dirty image and starts an
instrumented `reopen` process using the two SELECT queries. The process must
emit no stdout and stop at one of:

- `before_repair_write`
- `after_repair_write`
- `before_repair_sync`
- `after_repair_sync`

For each hook event, the parent runs two successive interrupted `reopen`
processes on that same root without reseeding data between them. Each stop
must have its own exact event and lock checks, no stdout, and an evidence
snapshot with a distinct pass label. Both passes must leave WAL and control
unchanged. After both interrupted children are killed and reaped, the parent
runs two ordinary clean `reopen` processes. Their actual response frames must
both satisfy the clean COMMIT ledger, and the repaired data image must remain
byte-for-byte stable across the clean reopens.

## Failure artifacts and evidence limits

On a failed schedule the parent preserves a private `0700` scenario directory.
Its `failure-artifacts` subdirectory records the event and argv, kernel and
Python versions, matching `/proc/self/mountinfo` line, `statvfs` details,
raw stdin/stdout/stderr captures, raw control/WAL/data snapshots, and the raw
operation and recovery response bytes with their ledger classification or
failure. Failed clean child stdout, stderr, status, and timeout information
are captured through the existing process spawn seam. Reads of the current
database files are bounded by their contract limits; an oversized or invalid
file records its metadata and at most one bounded prefix. Artifact files are
mode `0600`. The parent removes the private workspace after all schedules
pass.

The standard-library tests use a small controlled Python executable. It
exercises the parent supervisor, response splitting, lock check, failure
artifacts, and independent ledger without relying on the unfinished BloodPG
instrumented binary. The local controlled executable is not storage evidence.
Until an instrumented BloodPG binary is supplied and run with the invocation
above, these checks make no claim about the engine's hook placement, file
ordering, Linux process recovery, filesystem behavior, or durability. A
`SIGKILL` leaves the kernel and page cache running and does not model power
loss.

On 2026-12-30, `python3 -m unittest discover -s tests/process_ledger -v`
passed all 44 tests, including the 18 controlled interruption schedules and
the negative supervisor checks. The requested full check exited zero:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

That run passed 222 Blood checks, Linux lock/file/publication/repair probes,
PostgreSQL 18.6 reference checks, and 31 benchmark contract checks. The
production-style interruption invocation above was not run because the
instrumented BloodPG binary is a separate dependency.

## Provenance

The supervisor and test executable double are original BloodPG test code using
Python 3.10+ standard-library subprocess, selector, file, and Linux `flock`
interfaces. Query order and reply semantics reuse the local process ledger and
Linux process controller. File names, sizes, and permissions follow the local
Linux file contract; publication boundaries follow ADR 0002 and the local WAL
and repair contracts. No pgrust code, fixtures, generated translations,
external implementation, production endpoint, user data, or secret is used.
No project license is asserted here.
