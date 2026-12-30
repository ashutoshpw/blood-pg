# Linux filesystem contract for the M3 experiment

This is a proposal for a bounded, single-writer Linux experiment. It does not
implement an OS adapter or claim production durability. Keep the ADR 0002 data
shape and publication order so the real-file run can be compared with the
existing byte simulator.

## Evidence and limits of the simulator

`storage.fault_file.File` owns in-memory volatile and stable byte vectors. Its
successful `sync` copies the whole volatile file; `fail_sync` can persist
selected ranges and fences the file; `power_loss_reopen` restores stable bytes
and clears that fence. It makes no operating-system call ([source](fault_file.blood)).

`storage.wal_publish.Simulator` applies WAL write/sync, control-body write/sync,
marker write/sync, and then reply eligibility. It retries modeled short writes,
rejects zero progress, and fences uncertain outcomes. Its files are explicitly
in-memory ([source](wal_publish.blood)). `redo_apply` likewise checks its
simulated full-data sync and leaves reopening and session fencing to its caller
([notes](redo_apply.md)). These are model results, not Linux filesystem results.

The current pin reports `blood 0.0.26 (#9278c48e, store vintage #33f2e756)`.
`blood guide std` documents `std.r#test.TempDir` and the `std.sys.Fs` host
service. The pinned `$HOME/.blood/share/skill/std.sig` declares:

- `Fs.create_dir_mode_os(OsPath, u32)` and `Fs.open_mode_os(OsPath, OpenHow,
  u32) -> Fd`; `OpenHow` includes create-new and no-follow variants.
- `Fs.sync(Fd, SyncMode)`, `Fs.sync_dir_os(OsPath)`, and `DirFd.sync`.
- `Fs.read_at(Fd, u64, u64, mut Bytes) -> u64` and
  `Fs.write_at(Fd, u64, [u8]) -> u64`, plus `Fs.close`.
- `Fs.lock(Fd, FlockMode)` with `ExclusiveNonBlocking`.
- Separately, `std.os.DirFd.sync` needs `std.os.Libc` and fails with
  `std.os.Errno`; it is not part of the `std.sys.Fs` error surface.

The listed `std.sys.Fs` operations fail with `std.sys.IoError`.
`Fs.write_all` has no positional offset, so it cannot replace the `write_at`
completion loop. The proposed adapter uses `Fs.sync_dir_os`; the direct
`DirFd.sync` route would need its separate `Libc` service and `Errno` handling.

These declarations establish available names and types, not syscall semantics,
filesystem behavior, or persistence after a crash. An early temporary probe failed to compile.
The [I/O probe](../../tests/os_io/README.md) and [lock probe](../../tests/os_lock/README.md)
subsequently exercised the host APIs on Linux. They cover separate private
test files. The combined database lifecycle still requires an adapter. ADR 0001 already marks
file sync, directory sync, and partial I/O as experimental until probed
([ADR 0001](../../docs/adr/0001-foundations.md)).

## Proposed experiment contract

Use a fresh private temporary root on one recorded local Linux filesystem.
Create the experiment directory with mode `0700`; create files with mode
`0600`. Check file kinds, lengths, and effective permission bits after opening.
Use fixed names under this owned directory, reject unexpected existing entries,
and test the create-new and no-follow modes before relying on them. Do not use
production paths or data.

Keep the ADR 0002 bounds: one process writer, a preinitialized 65,536-byte
control file, append-only WAL capped at 1 MiB, and no truncation, replacement,
compaction, checkpoint, or reuse of published space. Treat data pages as
derived from the certified WAL. The separate acknowledgment ledger stays with
the test controller.

Before first use, create the experiment directory and sync its parent. Create
the control, WAL, data, and lock files with create-new semantics. Write every
initial control and data byte, and sync each initialized file; sync the WAL and
lock file too. Then sync the experiment directory so the file entries are
covered before the experiment starts. A failure at any of these steps fails
setup.

For file contents, use positional I/O at explicit offsets. `write_at` and
`read_at` report counts, so loop from the first untransferred byte and advance
the file offset and destination after every positive partial result. A
zero-byte write before completion is an error. A zero-byte read before the
required file length is an unexpected EOF. Never treat a non-error return as
proof that the whole request moved.

For each transaction, preserve this order:

1. Write the transaction at the last validated WAL end; complete the positional
   write loop; sync the WAL.
2. Write the next control slot body with its marker still zero; complete the
   write loop; sync the control file.
3. Write only the publication marker; complete the write loop; sync the control
   file again.
4. Only after step 3 succeeds may the new state become visible and a committed
   transaction be acknowledged. An abort is never acknowledged as committed.

On any actual OS write or sync error, zero progress, or exhausted short-I/O
loop, fence the writer, stop admission, record the failing phase and error, and
quarantine that run with its files and acknowledgment ledger preserved. Do not
use close/reopen or a derived-data sync to clear an I/O error. After EIO, reopen
can still read cached bytes, and syncing derived data cannot certify the
separate WAL or control files. Any later forensic inspection is read-only and
does not turn the run into a passing recovery result. Do not infer cross-file
atomicity from an individual file sync. A successful `SyncMode.Stable` or
directory-sync return is the barrier event under test; the return alone is not
measured proof that the filesystem and device retained the bytes.

Acquire one nonblocking exclusive lock on the experiment's lock file before
reading mutable state. Hold it through restart validation, recovery, repair,
and the decision to admit work. Every process that can open the same database
must honor that lock. A lock conflict or lock error fails startup. The API is
advisory, so a process that ignores it is outside this experiment.

## Falsifiable gates

**API preflight.** On the pinned Blood build, compile and run a private-temp
probe that creates the directory and files with the requested modes, syncs a
file and its parent directory, closes and reopens files, checks exact positional
bytes, and records short counts and errors. Verify create-new rejection of an
existing entry and verify that two independent processes cannot both acquire
the writer lock. Fail this gate if an operation is unavailable, its returned
count is ignored, the lock admits two owners, or required errors cannot be
observed. Static signatures alone do not pass it.

**Process-crash/restart gate.** Use a child writer and an independent parent
ledger. Kill the child with `SIGKILL` before and after each WAL, control-body,
marker, repair, sync, and response boundary; reopen in a fresh process and
repeat crashes during repair. For a restart with no prior OS I/O error, acquire
the writer lock before reading files and keep it through recovery. Sync the WAL
successfully, then sync the control file successfully before admitting work,
even when a complete marker is visible although the old process did not return
from its marker sync. Validate the files after those barriers, rebuild the
derived data, and separately sync that data before admission. Any barrier error
quarantines the run. Save the operation schedule, filesystem and mount details,
file images, and ledger. Every acknowledged commit must recover;
aborted transactions must be absent; a disconnected in-flight transaction may
be wholly present or absent; no partial transaction may be visible; and a
second writer must remain blocked until the first exits and recovery completes.
Any lost acknowledged commit, visible abort, partial state, accepted ambiguous
metadata, or write admitted after an uncertain error fails the gate.

A killed process is not a power failure: the kernel and page cache remain
running, and unsynced data may still be visible to the next process. Passing
this gate tests ordinary process restart and ordering. It does not exercise a
writeback error and does not prove that a successful sync survived power loss.

**Power-loss gate.** Keep this separate. Make no operational power-loss claim
until a controlled abrupt reset of a disposable VM or test device exercises the
same boundaries, with the acknowledgment ledger outside the reset storage and
the filesystem, mount, virtual-disk, and cache configuration recorded. A fake
device, process kill, or ordinary reopen cannot pass this gate. This matches the
existing [failure-gate boundary](../../docs/testing.md#failure-gates).

## Provenance

This contract follows BloodPG's [ADR 0002](../../docs/adr/0002-simulated-publication.md),
the merged storage simulators, and the installed Blood 0.0.26 API declarations.
It imports no external implementation, fixture, or generated translation.
