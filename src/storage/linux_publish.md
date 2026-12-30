# Linux WAL publication adapter

`storage.linux_publish.publish` is the bounded real-file counterpart to the
byte simulator in [`wal_publish.blood`](wal_publish.blood). It accepts borrowed
control and WAL descriptors plus the candidate transaction bytes. It accepts no
path and no prepared slot or receipt supplied by the caller.

## Contract

The caller opens the intended regular files and holds the exclusive writer lock
through the call and its surrounding lifecycle. The caller owns descriptor
close, recovery, SQL visibility and acknowledgment policy. Every returned error
requires the caller to stop admission and quarantine the run. The adapter does
not acquire or release a lock, close either descriptor, truncate or replace a
file, manage a data file, or perform SQL work.

Before reading file contents, it obtains metadata with `Fs.stat_fd` on both
descriptors and compares their `Stat.file_id` values. Identical file identities
are rejected, including when both arguments are the same descriptor or two
separate opens of one inode. A missing file identity is also rejected because
the adapter cannot prove the files are distinct. Descriptor stat errors retain
their `ControlStat` or `WalStat` phase.

Before mutation, the adapter reads the exact 65,536-byte control file and the
whole WAL only after checking that its descriptor-reported size is at most the
1 MiB cap. Reads use the borrowed descriptors and exact positional reads. It
passes those bytes and the candidate to `storage.wal_publish.prepare`, which
validates the currently certified prefix, ignores any stale physical suffix,
and constructs the next slot metadata internally. Invalid state or candidate
bytes return before the first write.

The write order is:

1. Write the candidate at the validated certified WAL end. Retry positive
   short counts at the next exact offset and reject zero or impossible counts.
   Request `SyncMode.Stable` on WAL.
2. Write exactly the 32-byte control slot body with the marker excluded. Request
   `SyncMode.Stable` on control.
3. Write only the one-byte `0xA5` marker. Request `SyncMode.Stable` on control.
4. Return a committed or aborted receipt only after all three barriers return
   successfully.

Every I/O error identifies its phase. Write progress failures include the
offset and remaining or requested count. The caller must treat errors from any
phase as uncertain file state and quarantine the run, including a failed final
barrier. The adapter makes no crash, power-loss, or filesystem durability claim.

## Verification

Run the standalone Linux harness with the pinned compiler:

```sh
BLOOD="$HOME/.blood/blood" python3 tests/linux_publish/check.py
```

The harness stages the storage package and a standalone Blood driver under a
private temporary directory. The driver holds an exclusive lock on a third
private file throughout setup and publication. It compares exact final control
and WAL bytes and receipt fields with `storage.wal_publish.Simulator` for
commit and abort. Both
cases start from a committed prefix followed by a longer valid but unpublished
suffix; the candidate is shorter, so the resulting physical tail verifies that
publication starts from the certified boundary without truncation. The driver
also checks that, with an initialized `BPGCTL01` control file and certified end
zero, the same descriptor passed twice and separate descriptors for the same
inode are rejected before mutation. It compares both files before and after
each rejection, checks that a truncated candidate leaves both files unchanged,
and checks that a read-only WAL descriptor produces a real WAL-write error
without changing either file.

The harness tests the current host's syscall returns and byte ordering only.
It does not inject short writes, zero progress, sync errors, process crashes,
power loss, media corruption, multiple writers, directory-entry changes, or
stat errors, recovery and data repair. A successful `Stable` return is the
observed barrier event, not proof of persistence through a crash. This adapter
is not integrated into the server or caller lifecycle.

## Provenance and dependency

The adapter is original BloodPG code and uses the merged local
`storage.wal_publish.prepare`, `storage.wal_control`, and the pinned Blood
0.0.26 `std.sys.Fs` descriptor operations. The standalone fixture uses local
WAL, page, heap, and catalog encoders. It imports no pgrust code, foreign
fixtures, generated translations, or third-party implementation. The external
API signatures were checked with `blood guide std`, `blood map
'std.sys.Fs' --sig --all --limit 500`, and `blood map` documentation for
`Fs.stat_fd`, `Stat.file_id`, `Fs.size`, `Fs.read_exact_at`, `Fs.write_at`, and
`Fs.sync`.

Next dependency: integration-owner review and a separate caller change that
holds the process lock, owns descriptor and quarantine lifecycle, and decides
when successful outcomes become visible to SQL.

## Local run record

On 2026-12-30 this ran on Linux 5.15.0-198-generic x86_64. `/tmp` reported
`ext2/ext3`; Python was 3.14.5; Blood was 0.0.26 (`#9278c48e`, store
`#33f2e756`); PostgreSQL was 18.6 (`180006`).

| Command | Result |
|---|---|
| `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 python3 tests/linux_publish/check.py` | Passed descriptor identity rejection for one and two opens, simulator byte and receipt comparisons for commit and abort, rejected-candidate immutability, stale suffix, and real read-only WAL write error. |
| `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check` from `src/storage` | Passed. |
| `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test` from `src/storage` | 220/220 passed. |
| `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release` from `src/storage` | 220/220 passed. |
| `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check` | Passed: 220 Blood tests, 44 oracle checks, 12 live simple fixtures, 3 extended exchanges, 9 libpq simple cases, 3 libpq extended cases, 20 transaction queries, 13 transaction comparator tests, 31 benchmark contract checks, and existing Linux lock and I/O preflights. |

These are local checks only. They are not a process-crash or power-loss test,
and the adapter has not been connected to a caller or SQL session.
