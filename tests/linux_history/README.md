# Seeded Linux SQL histories

This controller exercises the merged `int4_probe.linux.main` binary with three
recorded deterministic seeds: `3`, `13`, and `29`. Each seed gets a private
database root. The first process uses `fresh`; two later writer processes use
`reopen`. The first query in each reopened writer process selects the last
acknowledged committed rows before any updates or deletes run. The history
contains committed inserts, rolled-back inserts, an insert followed by a
missing-relation error and a rejected statement in a failed block, committed
updates, and a rolled-back delete plus insert.

The Python parent owns an acknowledged row model. It changes committed state
only after checking the exact raw response for each operation, including the
CommandComplete tag and ReadyForQuery status. It checks row descriptors,
DataRow bytes, command tags, response kinds, and transaction statuses. SELECT
row order is treated as unspecified because these queries have no `ORDER BY`;
the expected DataRow bytes are compared as a multiset.

After the writer sessions, each seed runs three additional `reopen` processes.
Before each process, the controller writes a full known dirty 65,536-byte data
image. Both SELECT replies in every process must match the independent model.
Each repair must replace the dirty image, and the repaired bytes must agree
across passes. The final model check requires every committed insert to remain
present and every insert from a rolled-back or failed block to remain absent.
The shared `tests/process_ledger` helpers provide frontend framing, response
splitting, private file-layout checks, dirty-data seeding, and the generic raw
response decoder.

The runner's negative controls reject a wrong command tag, wrong ReadyForQuery
status, omitted expected row, duplicate row, wrong SQLSTATE, and truncated
backend frame. A positive control accepts reversed row order for high adjacent
IDs. Failure-artifact controls verify that an existing supplied directory
keeps its mode, that a unique child is `0700`, and that its schedule file is
`0600`. If an actual seed fails, its complete SQL schedule and failure
description are written to a unique private child under
`tests/linux_history/failures/`. Set `BLOOD_HISTORY_FAILURE_DIR` to choose a
different parent directory. Existing supplied directory modes are preserved.

## Reproduce

On Linux, build the finite process probe from this checkout and run the focused
history controller:

```sh
history_tmpdir=$(mktemp -d)
trap 'rm -rf "$history_tmpdir"' EXIT
(
  cd tests/int4
  BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build int4_probe.linux.main \
    -o "$history_tmpdir/probe"
)
python3 tests/linux_history/check.py "$history_tmpdir/probe"
```

The query stream is capped at 8 KiB, each response is capped at 64 KiB, the
control and data files remain 65,536 bytes, and WAL is capped at 1 MiB. The
three seeds use separate roots, with only a few transactions and rows per
root. The runner reports the maximum observed WAL length. A failing artifact
contains the seed and ordered query schedule needed to replay the failing case.

## Provenance and limits

The SQL shapes and response contracts come from the repository's original
`src/session/transaction.md`, `tests/int4/linux.md`,
`tests/process_ledger/ledger.py`, and `tests/process_ledger/check_linux.py`.
This change adds original Python standard-library scheduling and row-model
code. It uses no pgrust code or fixtures, external service, production
endpoint, user data, paid service, or secret.
No external source code or fixture was imported, so this change adds no
third-party license material.

These are real Linux process checks across clean exits. They dirty and repair
the derived data file between processes, but they do not kill a process during
publication or repair, inject syscall failures, reboot the kernel, or test
power loss. They establish neither crash durability nor device durability.

## Local results

Recorded on 2026-12-30 on Linux 5.15.0-198-generic x86_64 with Python 3.14.5,
Blood 0.0.26 (`#9278c48e`, store `#33f2e756`), and PostgreSQL 18.6.

- `BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood build int4_probe.linux.main -o /tmp/bpg-linux-history-probe` built the binary from the clean base `e88115b0fe94f3b42b454c19c80f053b7cec6325`.
- A `mktemp -d` build from `tests/int4`, followed by `python3 tests/linux_history/check.py "$history_tmpdir/probe"`, passed six negative controls, the adjacent-high-ID and reversed-row-order positive controls, both failure-artifact permission controls, and all three seeds. It ran 18 processes, including nine dirty-data repair reopens, and observed a maximum 20,808-byte WAL against the 1 MiB cap.
- `BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check` passed 222/222 Blood tests, 44 oracle checks, 13 transaction comparator checks, 44 process-ledger tests, 31 benchmark contract checks, the Linux preflights, and the PostgreSQL 18.6 live checks (12 simple fixtures, 20 transaction queries, and 3 extended exchanges).

The shared `scripts/check` command does not invoke this new directory's
controller; the focused command above is a separate real-process gate. The
checks ran against clean child exits and dirty-data repairs only. Interrupted
publication/repair, kernel crash, and power-loss behavior remain unverified.
