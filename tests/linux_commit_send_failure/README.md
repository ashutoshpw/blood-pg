# Linux COMMIT backend send failure

This focused check runs the existing, unmodified
`int4_probe.linux_socket.main` entry on a private Unix `socketpair`. It has a
clean COMMIT control and a case that shuts down the client read side before
sending a complete target COMMIT. Local `strace` launches and traces only each
new probe child; the test does not attach to an existing process or use
privilege.

## Run

From the repository root with the pinned Blood 0.0.26 compiler and Linux
`strace` installed:

```sh
set -eu
build_dir=$(mktemp -d "${TMPDIR:-/tmp}/bloodpg-commit-send-failure-build.XXXXXXXX")
trap 'rm -rf "$build_dir"' EXIT
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  "$HOME/.blood/blood" build int4_probe.linux_socket.main --offline \
  -o "$build_dir/probe"
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/linux_commit_send_failure -p 'test_*.py' -v
PYTHONDONTWRITEBYTECODE=1 python3 tests/linux_commit_send_failure/check.py \
  "$build_dir/probe"
```

The probe build is offline. The controller uses private mode `0700` temporary
roots, mode `0600` evidence files, a three-second socket timeout and a
five-second child timeout. The protocol response reader enforces the existing
1 MiB frame and total-response bounds while reading. `strace` prints at most
1 KiB of each syscall string so exact COMMIT frames stay visible while large
database buffers stay small. Child stdout and stderr are each checked against
1 MiB after `communicate` captures them; the syscall trace is checked against
4 MiB after the child exits and `strace` closes its file. Those two
post-capture checks do not bound peak memory or trace-file size during capture.
A failed check retains its raw evidence under a private `failure-evidence`
directory and prints its path.
Successful runs remove their temporary workspace.

## Schedule and evidence

Each of two fresh roots runs the same baseline:

1. Create `items`, insert `(7, 60)`, update to `70` in an explicit
   transaction, and receive the complete `COMMIT` plus idle `ReadyForQuery`
   response. The independent client ledger records only the exact bytes read.
2. Read `(7, 70)` through SQL in the same process and capture control, WAL and
   data bytes.
3. Begin a new transaction and stage `UPDATE items SET value = 99`.
   Control, WAL and data must still equal the acknowledged baseline.

The clean control receives and records the complete target COMMIT response,
then exits normally after `Terminate` with empty stdout and stderr. Its full
trace must contain successful, exact baseline and target COMMIT sends and the
ordered WAL, control, control publication barriers on the exact database file
paths.

For the failure case, the client calls `shutdown(SHUT_RD)` immediately before
sending the complete target COMMIT query. It does not call `recv` after that
shutdown. Its ledger stores no response bytes for the target (`null`), so
local read shutdown is not misreported as peer EOF or as server evidence. The
server evidence comes from the child-only strace: the exact baseline COMMIT
send succeeds, the ordered successful WAL, control, control barriers follow
the staged UPDATE reply on the exact database paths, and the exact target
COMMIT response send returns `EPIPE`. The child exits normally with status 1
and exactly `blood failure: std.os.Errno\n` on stderr. A zero or signal exit,
unexpected diagnostics, wrong payload, absent or reordered publication
barriers, missing send, or SIGPIPE is rejected or reported as a blocker.
SIGPIPE is never ignored or converted into EPIPE. Before any post-target file
snapshot or SQL reopen, the verifier scans the entire child trace and rejects
failed database I/O, including mutation, sync, and close calls, even when a
later barrier succeeds.
The unmodified server order in
[`tests/int4/linux_socket.blood`](../int4/linux_socket.blood) calls publication,
assigns the proposed engine, and then sends the response at lines 128 through
144; the traced successful WAL and control barriers plus the target response
syscall check that order in the real process.

After the target outcome is established, control changes and the WAL extends
the baseline prefix. Each root then gets three separate `reopen` processes.
Each process performs an actual SQL `SELECT` and returns `(7, 99)`. The first
reopen supplies a clean 65,536-byte data image. Before each of the next two
processes, the test writes and verifies a deterministic dirty data image; the
reopen must repair every byte to the clean reference while preserving exact
control and WAL bytes. The target COMMIT is therefore recovered even though
the independent client ledger did not acknowledge it.

Each query exchange has its own evidence label. The exact baseline ledger is
saved immediately after its acknowledgment is observed, then a separate final
ledger records whether the target response was acknowledged. A rejected trace
cannot call the post-target snapshot and SQL-reopen path.

The offline unit suite has 16 tests and exercises 15 controller controls.
Regressions reject signal termination, unexpected diagnostics, failed database
sync, mutation or close calls, swapped WAL/control barriers, and any attempt
to enter recovery after a rejected trace. Other cases cover false-success
status, a successful send after read shutdown, a wrong COMMIT payload, a
missing target send, EPIPE in the clean control, and the independent
acknowledgment ledger.

## Recorded local evidence

Environment: Linux 5.15.0-198-generic x86-64, Python 3.14.5, strace 5.16,
Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`).

| Check | Result |
|---|---|
| `PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tests/linux_commit_send_failure -p 'test_*.py' -v` | 16 tests passed, including trace-order, failed database I/O, exact EPIPE diagnostics, signal rejection, and no-recovery regressions. |
| `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build int4_probe.linux_socket.main --offline -o "$build_dir/probe"` | Built the existing socket entry from this checkout. |
| `PYTHONDONTWRITEBYTECODE=1 python3 tests/linux_commit_send_failure/check.py "$build_dir/probe"` | Passed: clean control `SUCCESS`, failed target send `EPIPE`, 15 offline controls, and six SQL reopen processes across both roots. Four dirty-data repairs matched the clean 65,536-byte data images. |
| `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check` | Passed: 222/222 Blood checks, 44 oracle offline regressions and the existing offline/Linux gates. PostgreSQL live checks were skipped because `PG_BIN` was unset. This run preceded integration of the 16 offline tests. The live `strace` controller still runs separately. |

An initial live run with `strace -s 65536` captured an 8,098,743-byte trace,
which failed the 4 MiB post-capture check before any post-target snapshot or
SQL reopen. Its private raw evidence remains at
`/tmp/bloodpg-linux-commit-send-failure-8wrcl8r3`. Reducing the per-string
strace display limit to 1,024 bytes retained complete COMMIT frames and exact
fd paths; the focused and shared checks passed on rerun.

The process and file results cover the current Linux host and running kernel.
They do not establish device durability, controlled restart, power-loss
survival, concurrent-writer behavior, other kernel versions, or behavior on
non-Linux transports. `EPIPE` is a backend socket write failure after
publication. It is not a storage failure and is not the successful-send relay
loss schedule in `tests/linux_reply_loss/README.md`. The check only reopens a
root after the trace proves successful publication barriers and the target
send failure; a root with a storage syscall failure remains unopened.

## Provenance

The controller and unit cases are original BloodPG Python using Python 3.10+
standard-library APIs. They reuse the merged frame, response and SQL reopen
helpers in `tests/int4/linux_socket_check.py` and
`tests/linux_reply_loss/check.py`. The tested Blood entry is the existing
`tests/int4/linux_socket.blood` source and is not modified or instrumented.
The test vendors no third-party source, pgrust code, external fixture or
generated translation, and uses no service, production endpoint, user data,
credential or secret. The Blood compiler remains the repository-pinned local
tool. Distribution licensing remains the project-owner decision in
[`docs/adr/0001-foundations.md`](../../docs/adr/0001-foundations.md).

The shared Linux `scripts/check` suite runs the offline unit tests. Run
the live controller separately using the commands above on a host that
permits tracing private child processes.
