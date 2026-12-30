# Linux DELETE persistence regression

This owner-slice check runs the unmodified `int4_probe.linux.main` executable
against private Linux roots and compares every simple Query response with a
private PostgreSQL 18.6 database. It covers duplicate matching rows, an explicit
committed delete, `DELETE 0`, a rolled-back delete, a committed delete to empty,
and reinsertion of the deleted row.

The reference and probe use the merged
[`tests/linux_history_oracle/check.py`](../linux_history_oracle/check.py)
controller for private PostgreSQL startup and teardown, raw per-session reply
comparison, relation OID tracking and the narrow unordered DataRow multiset
policy. The Linux probe root is private and independent for each of seeds 3,
13 and 29. Each query is sent on one physical PostgreSQL connection or one
finite probe process for that session.

## Reproduce

From the repository root on Linux, build the existing probe and run the live
comparison:

```sh
delete_tmpdir=$(mktemp -d)
trap 'rm -rf "$delete_tmpdir"' EXIT
(
  cd tests/int4
  BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build int4_probe.linux.main \
    -o "$delete_tmpdir/probe"
)
PG_BIN=/tmp/bpg-ref/pg/bin \
  python3 tests/linux_delete/check.py "$delete_tmpdir/probe"
```

Offline regressions require only Python 3.10+ standard library:

```sh
python3 -m unittest discover -s tests/linux_delete
```

The owner-slice records successful and failed raw session replies under the
ignored `tests/linux_delete/evidence/` directory. The parent and run directories
are mode `0700`; JSON files are mode `0600`. Set
`BLOOD_LINUX_DELETE_EVIDENCE_DIR` to use another absolute private directory.
When a valid response stream differs, the complete PostgreSQL and probe replies
are retained and the comparison failure is marked in that session artifact.

## Independent expected state and comparison

The standard-library `ExpectedLedger` separately tracks a multiset of `(id,
amount)` rows and explicit transaction snapshots. It computes expected `DELETE
n` tags from the number of matching rows, including two byte-identical duplicate
rows, and checks every SELECT multiset on both peers. The shared comparator also
checks full protocol replies, descriptors, command tags, errors and transaction
status, while normalizing only approved PostgreSQL error source fields and
consistent table relation OIDs. Complete DataRow frames are compared as
multisets with multiplicity; all non-DataRow frames stay ordered and exact.

Each read-only phase has both a clean reopen and a separate reopen after the
controller overwrites the derived data file with a known nonzero image. A clean
reopen receives no controller-side data mutation and may replay newly committed
WAL into the derived file. Its complete after-image becomes the repair baseline
for the next dirty reopen with unchanged control and WAL. That reopen must
restore every byte exactly, so even a one-byte difference fails. Reads after
duplicate deletion, rollback, deletion to empty and reinsertion check that old
rows do not return through either a clean or repaired reopen.

Offline controls accept an exact 65,536-byte repair image and reject a copy
whose final byte differs. Summary tags and row counts come from observations
that already passed both the PostgreSQL comparison and independent expected
state checks. The live runner also verifies its callback completed all expected
seeds, sessions, queries and dirty reopens.

## Provenance and limits

This adds only Python standard-library controller and unittest code. It imports
the repository's merged history-oracle and process-ledger helpers. It does not
copy PostgreSQL or pgrust code, fixtures, cluster implementation or generated
translations. PostgreSQL behavior is supplied by the local PostgreSQL 18.6
source release using its PostgreSQL License.

The schedule is finite and single-threaded. It does not test a BloodPG network
server, concurrent transactions, crash interruption, host failure, power loss,
broader SQL behavior or production durability. A match is evidence only for
these statements and process/reopen boundaries.

## Local results

At source commit `6f3ef96b4ce438fd1e7a0b695ef25c35d0578203` on 2026-12-30, the
focused run used Blood 0.0.26, PostgreSQL 18.6 and Python 3.14.5 on Linux
5.15.0-198-generic x86_64. The unmodified probe SHA-256 was
`78f10a07d523805e6ed7660b3a25ed8a3ebceff505f935a6252d438bc0f5b024`. Seeds
3, 13 and 29 each passed 14 sessions and 31 replies, including four dirty-data
repair reopens. All 42 session transcripts and 93 query replies matched. Each
dirty repair reproduced the exact full data image captured after the clean
reopen for the same unchanged control/WAL prefix. The checked summary values
were `DELETE 3`, three deleted duplicate rows, `DELETE 0`, zero matching rows,
one rollback-restored row, zero rows after delete-to-empty, and one row after
reinsertion. The observed PostgreSQL/probe relation OIDs were 16385/16384,
16389/16384 and 16393/16384. Both accepted normalization controls and all eight
drift controls passed. The private evidence bundle is
`tests/linux_delete/evidence/run-9l1hwneg`; it is ignored by Git and stores
private raw reply artifacts.

The focused command built `int4_probe.linux.main` from `tests/int4` and then
ran:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin python3 tests/linux_delete/check.py /tmp/bpg-linux-delete-final.gauBxX/probe
```

All 10 owner-slice offline regressions passed with:

```sh
python3 -m unittest discover -s tests/linux_delete -v
```

The requested uncached repository check also exited successfully:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

It passed all 222 Blood tests, 44 oracle regressions, 12 live simple fixtures,
20 live transaction-query responses, three extended exchanges, the existing
Linux process/history/corruption/capacity/interruption/contention/recovery
checks, and 31 benchmark contract tests. The repository script does not invoke
this owner-slice controller; its focused and offline commands above ran
separately.

An initial controller attempt incorrectly expected a clean reopen to preserve
derived data bytes. Reopen can replay newly committed WAL into that file, so
the check was corrected to require SQL agreement and unchanged control/WAL
bytes; the raw replies from that controller-only failure remain in the ignored
local artifact `tests/linux_delete/evidence/run-8_kezp0u`. No engine/reference
response mismatch occurred in the passing runs.
