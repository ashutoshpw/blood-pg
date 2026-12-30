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
five-second child timeout. The response reader is capped at 64 KiB, child
output at 1 MiB and syscall trace at 4 MiB. A failed check retains its raw
evidence under a private `failure-evidence` directory and prints its path.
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
then exits normally after `Terminate`. Its trace must contain successful,
exact baseline and target COMMIT sends.

For the failure case, the client calls `shutdown(SHUT_RD)` immediately before
sending the complete target COMMIT query. It does not call `recv` after that
shutdown. Its ledger stores no response bytes for the target (`null`), so
local read shutdown is not misreported as peer EOF or as server evidence. The
server evidence comes from the child-only strace: the exact baseline COMMIT
send succeeds, a successful WAL barrier and two successful control barriers
follow the staged UPDATE reply, and the exact target COMMIT response send
returns `EPIPE`. The child exits nonzero. A zero exit, wrong payload, absent
publication barriers, missing send, or SIGPIPE is rejected or reported as a
blocker. SIGPIPE is never ignored or converted into EPIPE.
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

The offline unit suite has 9 tests and exercises 8 controller controls. Five
reject invalid outcomes: false-success status, a successful send after read
shutdown, a wrong COMMIT payload, a missing target send, and EPIPE in the clean
case. Three validate the clean trace, EPIPE classification and independent
acknowledgment ledger. A separate unit test confirms SIGPIPE is classified
without masking it.

## Recorded local evidence

Environment: Linux 5.15.0-198-generic x86-64, ext4 (`rw,relatime`), Python
3.14.5, strace 5.16, Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`).

| Check | Result |
|---|---|
| `PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tests/linux_commit_send_failure -p 'test_*.py' -v` | 9 tests passed. |
| `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build int4_probe.linux_socket.main --offline -o "$build_dir/probe"` | Built the existing socket entry from this checkout. |
| `python3 tests/linux_commit_send_failure/check.py "$build_dir/probe"` | Passed. Clean control and target COMMIT sends classified `SUCCESS` and `EPIPE`; all 8 offline controls passed, including 5 invalid-outcome rejection checks. Both roots passed 3 SQL reopen processes each, including 4 dirty-data repairs total. |
| `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check` | Passed on this host: 222 Blood checks and the existing offline/Linux gates passed. PostgreSQL live checks were skipped because `PG_BIN` was unset. This assigned-directory test is run separately and is not wired into the shared script. |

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

The parent integration owner can add this local gate to shared CI after review;
this PR changes only `tests/linux_commit_send_failure/`.
