# Linux redo repair

`storage.linux_repair.apply` applies a sealed
`storage.redo_apply.PreparedRepair` to a borrowed Linux data descriptor. It
does not accept an arbitrary image or a path. Preparation remains the pure
`storage.redo_apply.prepare` step over caller-read control and WAL bytes.

## Local API and ordering

```blood
storage.linux_repair.apply(
    data_fd: std.os.BorrowedFd,
    prepared: storage.redo_apply.PreparedRepair,
) -> Result<storage.linux_repair.VerifiedRepair, storage.linux_repair.Error>
```

The adapter checks that the target is a regular file of exactly
`storage.redo_apply.DATA_FILE_BYTES` (65,536 bytes) before it writes. It then
loops over `pwrite` at explicit offsets until the full canonical image is
written, requests Linux `fsync(2)`, reads the whole file back, and compares each
byte with the prepared image. A successful `VerifiedRepair` includes the
recovery metadata and exact verified readback bytes for the caller's later
session restore.

Every error identifies a `Phase`; I/O errors also retain the `std.os.Errno`,
and write/readback failures identify their offset. Zero write progress, an
invalid count, a short read, a non-regular descriptor, a wrong length, and a
byte mismatch all fail closed. The function returns immediately on error and
never closes the borrowed descriptor.

The caller must hold the experiment's exclusive lock, keep lock/control/WAL/
data descriptors distinct, and preserve the restart order. After opening the
files for recovery, sync WAL with `.Stable`, then sync control with `.Stable`,
read those bytes, and pass those exact bytes to `storage.redo_apply.prepare`.
Only then call `apply`. The data descriptor must be writable and must not have
`O_APPEND`. The caller owns checked close and reopen. Any OS error or mismatch
quarantines that attempt; keep sessions fenced and do not retry an uncertain
write or sync through the same open descriptors. A later recovery after a
process interruption without a reported I/O error starts with fresh WAL and
control barriers and a new preparation from reopened bytes.

`std.os.BorrowedFd` has positional I/O and `fstat`, but the pinned stable-sync
wrapper takes an owned `std.os.Fd`. For this borrowed API the adapter calls the
documented Linux `std.os.Libc.fsync` service on the borrowed descriptor's raw
number. No path, lock, control-file or WAL-file operation occurs in the engine
module.

## Focused Linux runtime check

Run the standalone private-file probe with the pinned Blood 0.0.26 compiler:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 python3 tests/linux_repair/check.py
```

The runner stages the storage package's Blood sources and a driver under a
private temporary directory, builds offline, runs with a restrictive test
directory and verifies the resulting file modes and bytes independently from
Python. The driver uses a locked temporary experiment directory and distinct
lock, control, WAL and data files. It publishes committed and aborted synthetic
history with the merged BloodPG simulator, appends a complete unpublished WAL
tail, syncs and reopens WAL before control, prepares from those reopened bytes,
and applies to a dirty file containing a partial earlier image. It checks the
returned readback, checked close/reopen, an idempotent second repair, a short
destination, a directory descriptor, and a real `EBADF` write error through a
read-only descriptor. Details are in
[`tests/linux_repair/README.md`](../../tests/linux_repair/README.md).

This test covers successful process-level file operations on the current
Linux host. It does not kill a process during repair, inject short or failed
kernel writes, force an `fsync` error, exercise filesystems on device loss, or
establish power-loss durability. A successful `fsync` return is only the
barrier event under test, not evidence about the filesystem or device after a
crash.

## Provenance and next dependency

The module is original BloodPG code using the merged `storage.redo_apply`
contract and the pinned Blood 0.0.26 stdlib API. The test driver constructs
synthetic page, catalog, heap and WAL records with merged BloodPG codecs. The
runner uses Python's standard library. No pgrust code or fixtures, generated
translations, PostgreSQL fixture bytes, production endpoint, user data or real
secret is used. Parent review and integration after green checks are the next
dependency.
