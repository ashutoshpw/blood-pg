# Staged Linux file lifecycle check

Run the standalone runtime check from the repository root:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 tests/linux_files/check
```

The Python 3.10+ standard-library runner rejects non-Linux hosts and checks the
pinned Blood 0.0.26 version. It copies the existing storage sources needed by
the adapter plus the local driver into a private temporary package, builds
offline with an isolated compiler database, and runs all filesystem cases
below a separate mode-`0700` temporary root. The root is disposable and contains
no production files or user data. The runner and Blood children have bounded
timeouts; the controller only stops the child process it started.

The driver creates the fixed database directory and four fixed files using
create-new opens, then keeps its exclusive nonblocking lock while initialization
and raw reopen complete. Every descriptor has a deferred checked close. Python
independently checks exact names, regular-file and directory kinds, modes, and
all fresh bytes. The driver requires exactly those four entries, one link per
file, and distinct open file identities before file writes, barriers, or reads.
Reopen is run in a new Blood process and the controller checks that no byte
changed.

The process test starts a Blood lock holder, requires a second Blood process to
report contention, releases the holder and requires another process to acquire
the lock while the holder is still alive after close. The subprocess and both
handshakes have five-second limits.

Independent reopen rejection cases cover a symlink database directory, a
symlink lock, control, WAL, and data entries, a directory in place of control,
WAL, or data, incorrect directory/file modes including special bits, an extra
entry, a nonempty lock file, short and long control/data lengths, a WAL one byte
above the configured bound, and hard links replacing data/control and WAL/lock.
Each case requires its exact checked rejection and compares a full filesystem
fingerprint before and after to prove rejection left contents, types, modes,
links, and identities unchanged. Fresh setup also rejects an existing database
with the exact `Exists` error, rejects an extra entry before writing bytes, and
rejects a repeated control descriptor before writing bytes. The fresh and
reopen repeated-descriptor cases exercise identity checks directly.

## Local evidence on 2026-12-30

Linux 5.15.0-198-generic x86-64, Python 3.14.5, and Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`): the command above passed with:

```text
linux_files staged check passed with /home/ashutosh/.blood/blood: fresh/reopen, unchanged bytes, create-new, lock exclusion, 25 invalid type/mode/length cases, exact-entry and repeated-descriptor rejection
```

The short-positive-write loop retries from the next positional offset. The
runtime check does not inject a short positive write count.

The full uncached storage normal and release suites each passed 217/217 tests.
At the time of this run, the lifecycle probe ran separately from the passing
PostgreSQL 18.6 `scripts/check` run. On Linux, `scripts/check` now includes
this probe alongside the [publication and repair probes](../../docs/testing.md#linux-file-adapters).

## Limits

These checks do not inject short writes, EIO, ENOSPC, writeback errors, process
crashes during file sync, torn writes, or power loss. They do not parse WAL or
control metadata, repair data, evaluate pending transactions, compare against
an acknowledgment ledger, or make a durability claim. A passing run establishes
only that the pinned calls and checks worked on the host used for the run.

The staged code and test controller are original BloodPG code. The only copied
inputs are this repository's current storage source files and the installed
Blood 0.0.26 standard library. No pgrust code, fixtures, or generated
translations are used.
