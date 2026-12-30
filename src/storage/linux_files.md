# Linux file lifecycle experiment

This module provides the file setup and read-only reopen boundary for the
bounded single-writer Linux experiment in [the OS contract](os_contract.md).
It does not publish WAL, interpret control metadata, repair data, serve SQL, or
claim crash or power-loss durability.

## Fixed layout

The caller supplies a private harness-owned temp root whose final path is a
real directory with mode `0700`. `validate_directory` uses `lstat`, so a
symlink at that path is rejected. Under it, the caller creates the fixed
`database` directory with mode `0700`. The module requires exactly four
directory entries named `lock`, `control`, `wal`, and `data`, all regular files
with mode `0600`. Their permission checks include the special bits by masking
with `07777`. Each file must have exactly one hard link, and all four open file
descriptors must have distinct `Stat.file_id()` identities. The lock file must
stay empty.

The control file has exactly `storage.wal_control.CONTROL_FILE_BYTES` bytes.
Fresh setup writes `storage.wal_control.initialized_bytes()` to it. WAL starts
empty and reopen caps it at `storage.wal_scan.MAX_INPUT_BYTES`. The derived
data file uses `storage.redo_apply.DATA_FILE_BYTES` and starts as all zeroes.

## Caller-owned lifecycle

Public descriptor functions borrow `std.os.Fd`; they never close a descriptor
or unlock it. The caller opens the files, acquires the nonblocking exclusive
lock, keeps that lock held across this module and any later validation or
repair, and uses checked deferred closes such as:

```blood
let lock_fd = std.sys.Fs.open_mode_os(std.path.OsPath.from_str(lock_path), .ReadWriteNoFollow, 0)?
defer std.sys.Fs.close(move lock_fd)?
storage.linux_files.validate_lock_fd(lock_fd)?
std.sys.Fs.lock(lock_fd, .ExclusiveNonBlocking)?
```

For fresh setup, create the database directory exclusively below the private
root, call `sync_directory(root)`, then create each named file with
`.ReadWriteCreateNew` and mode `0600`. Acquire the lock file before inspecting
the other files. `initialize_fresh_locked` checks the directory and all file
entries, validates kinds, `07777` modes, link counts and distinct file IDs
before it writes or requests a file barrier, then requires empty files. It
writes the full control and zero-data images through positional completion
loops. Each positive partial count advances to the next byte and retries; a
zero count or syscall error fails closed. It requests stable sync for the
lock, control, WAL, and data files, checks the resulting fixed lengths, and
syncs the database directory after its entries are present. The host check
does not inject a short positive write count, so that loop is source-reviewed
but not independently triggered by this run.

For reopen, validate the root and database directory, open the lock file with
`.ReadWriteNoFollow`, and acquire the exclusive lock before opening or reading
the three mutable files. Open control, WAL, and data with
`.ReadWriteNoFollow`. `read_reopen_locked` checks the lock, regular-file kinds,
exact `07777` modes, one-link counts, distinct file IDs, and the exact four
directory entries before any file sync or read. It checks exact control and
data lengths and the bounded WAL length. It requests stable sync on WAL and
then control, then performs exact positional reads of WAL, control, and data.
A short read is continued at the next byte; zero progress fails. The returned
`Snapshot` is raw bytes only. No pending-work or recovery conclusion is
inferred from them.

The caller must keep the lock descriptor alive after `read_reopen_locked`
returns if later validation or repair will use the snapshot. All descriptors
remain caller-owned until their checked closes run. The standalone driver
demonstrates that lifetime and confirms another process gets lock contention
until the owner closes the lock descriptor.

## Scope and next dependency

This is host API evidence for one disposable Linux filesystem. A successful
`SyncMode.Stable` or directory-sync return is only the requested barrier event;
it is not evidence that bytes survived a crash or power loss. This module does
not implement the M3 publication sequence, recovery validation, redo, repair,
or a transaction acknowledgment ledger. The integration owner must connect
these caller-owned descriptors to reviewed validation and repair, then run the
separate process-crash gate from `os_contract.md`. Power-loss testing remains a
separate gate.

## Local evidence on 2026-12-30

Environment: Linux 5.15.0-198-generic x86-64, Python 3.14.5, Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`), PostgreSQL 18.6 in
`/tmp/bpg-ref/pg/bin`.

The focused staged check passed with 25 invalid type, mode, length, hard-link,
and directory-entry cases, plus fresh initialization, reopen, unchanged bytes,
create-new refusal, repeated-descriptor checks in both lifecycle paths, and
cross-process lock exclusion. Rejected reopen cases were required to return the
exact expected error marker and preserve a before/after tree fingerprint. The
exact focused and package commands were:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 tests/linux_files/check
(cd src/storage && BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check)
(cd src/storage && BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --show-output --slowest 10)
(cd src/storage && BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release --show-output --slowest 10)
```

The storage check passed, and both test commands passed 217/217.

The requested uncached full command also exited successfully:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

It reported 217 Blood tests, the merged Linux I/O and lock probes, 44 oracle
regressions, 12 live simple fixtures, 3 live extended exchanges, both libpq
sessions (9 simple and 3 extended cases each), 20 PostgreSQL transaction
queries, 13 transaction comparator checks, and 31 benchmark contract checks.
The focused `tests/linux_files/check` ran separately because the shared gate
was not changed in this slice.

## Provenance

The Blood code is original to BloodPG. The implementation uses the installed
Blood 0.0.26 standard-library `Fs` APIs for no-follow opens, `stat_fd`,
`lstat`, positional reads and writes, stable file sync, directory sync, and
exclusive locking. Their names and types were checked with `blood guide std`
and `blood map 'std.sys.Fs' --sig --all --limit 500` plus
`blood map src/storage/linux_files.blood --sig --docs`; this records API
declarations, not general filesystem behavior. Existing storage constants are
reused for the control, WAL, and data bounds. No external implementation,
fixture, or generated translation is included.
