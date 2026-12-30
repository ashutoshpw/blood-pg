# Linux process restart controller

Run the controller on Linux with an absolute path to the process-ledger Blood
binary:

```sh
python3 tests/process_ledger/check_linux.py /absolute/path/to/process-ledger-binary
```

For each of `COMMIT` and `ROLLBACK`, the controller creates a fresh empty root
with mode `0700` and its own uid, then starts one `fresh` process and two
separate `reopen` processes with the same root. Each process receives the
fixed simple-query sequence as `Q` frames followed by `X`. The exact argv is
`[binary, fresh|reopen, absolute-private-root]`. The controller sets umask
`0000`, requires exit status zero and empty stderr, accepts only raw backend
reply frames on stdout, and times out each process after ten seconds. Temporary
workspace content is removed on success and failure.

The controller checks the outer root and `<root>/database` are owned private
directories with mode `0700`. The database directory must contain exactly four
distinct regular files named `lock`, `control`, `wal`, and `data`, each owned
by the controller, mode `0600`, and with one hard link. The lock must be empty,
the control file must be exactly 65,536 bytes and start with `BPGCTL01`, the
data file must be exactly 65,536 bytes, and the WAL must be between one byte
and 1 MiB. Fresh data may be zero or stale; recovered data must be nonzero.

After the fresh process exits, the controller saves the control and WAL bytes.
Fresh data may be zeroed or stale, so it is not used as the recovery
expectation. The controller writes a known full dirty image before
the first reopen. The first reopen must replace it with nonzero bytes. The
second reopen must preserve those repaired bytes exactly. Both reads must leave
the control and WAL byte-for-byte unchanged. The controller splits each actual
stdout stream at `ReadyForQuery` and passes all seven operation replies and
both pairs of recovery SELECT replies to the existing independent
`evaluate_process_run` ledger.

## Controller tests

The synthetic controller tests pass a controlled spawn double that creates
private test files and supplies local raw protocol frames. They check the
positive COMMIT and ROLLBACK schedules from zero-initialized data and a stale
nonzero initial image. They reject nonzero exit, stderr, timeout, malformed
stdout, an unexpected file, an oversized WAL from its stat size, nonprivate
file mode, WAL or control mutation, all-zero repair, missing repair, and data
drift on the second reopen. These cases do not invoke or depend on a Blood
driver.

## Evidence and limits

On 2026-12-30, `python3 -m unittest discover -s tests/process_ledger -v`
passed 30 tests: 15 ledger controls and 15 controller controls. The controller
was not run against a real process-ledger binary in this slice. The supplied
`BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1
PG_BIN=/tmp/bpg-ref/pg/bin scripts/check` command also exited zero. It included
the same 30 process-ledger tests, the Blood check/test suite, Linux file and
lock probes, PostgreSQL 18.6 reference checks, transaction checks, and
benchmark contract tests. The shared Linux gate now runs the [Blood process probe](../int4/linux.md)
separately from these synthetic controls. See the [integration evidence](../../docs/plan.md#m3-clean-linux-process-restarts).

This check observes ordinary process exits and subsequent opens on the current
Linux host. It does not kill a writer at WAL, control, marker, sync, or response
boundaries, inject filesystem errors, or test power loss. A repaired byte image
observed by the next process is not a durability guarantee. No power-loss,
production, or filesystem-wide claim follows from these checks.

## Provenance

The Python controller and its synthetic doubles are original BloodPG
standard-library test code. The query order and expected response semantics
come from the local publication atomicity tests and process ledger. The fixed
file names, sizes, and modes come from the local `storage.linux_files`
contract. The input framing follows the local simulated process-ledger
controller. No pgrust code, fixture, generated translation, external
implementation, production endpoint, user data, or secret is used. No project
license is asserted here.
