# Linux redo repair runtime check

Run the isolated runtime check from the repository root with Blood 0.0.26 and
Python 3.10 or later:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 python3 tests/linux_repair/check.py
```

The runner rejects non-Linux hosts and other Blood versions. It creates a
private temporary root, copies only the Blood package source into a staged
package, builds offline, runs the probe with umask `0000`, independently checks
file types, modes and contents, then removes the temporary tree. It does not
use PostgreSQL, the repository as scratch space, or production data.

The Blood driver opens a private experiment directory, acquires a nonblocking
exclusive lock, and checks that lock, control, WAL and data descriptors refer
to distinct files. Its synthetic history has a committed catalog and heap
image, an aborted heap image, a later committed heap image, and a complete
unpublished commit at the WAL tail. On each restart it syncs WAL before
control, reads both files back, and prepares repair from those bytes. It writes
a prefix of the expected image over a dirty prior data file, checks full
repair, closes and reopens the data file, then repeats the complete recovery.

Negative cases verify rejection of an undersized regular file and a directory
descriptor before writes, plus a real `EBADF` from trying to write through an
`O_RDONLY` file descriptor. The caller treats every such error as quarantined
and closes the descriptor with the checked close path. Python independently
compares the final data file with the canonical image returned by the Blood
driver and confirms that the negative-case files were unchanged.

This is a local Linux API and ordinary file-I/O check. It does not inject
short writes, `fsync` failure, process death in the middle of repair, kernel
crash, or power loss. A passing run establishes no production durability
claim.

## Provenance

The driver and test data are original BloodPG code generated from the merged
BloodPG codecs and simulator. The Python runner uses only the standard
library. No borrowed PostgreSQL implementation or fixtures, pgrust code,
generated translations, production endpoint, user data, paid service or real
secret is involved.

## Local run record

Recorded on 2026-12-30 on Linux 5.15.0-198-generic x86_64, Python 3.14.5,
Blood 0.0.26 (`#9278c48e`, store `#33f2e756`) and PostgreSQL 18.6 (`180006`).
The focused command above passed. From `src/storage`, uncached `blood check`
passed, and uncached normal and release suites each passed 222/222 tests. The
requested repository gate also passed:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

That run passed 222 Blood tests, 44 oracle regressions, 13 transaction
comparator tests, 15 process-ledger tests and 31 benchmark contract checks.
Live PostgreSQL evidence passed 12 fixtures, 20 transaction queries and 3
extended exchanges. The private PostgreSQL cluster was stopped and removed.
These gates do not exercise a process crash during real repair or power loss.
