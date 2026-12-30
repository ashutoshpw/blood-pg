# Linux I/O error fencing regression

This standalone Linux check uses the installed Blood 0.0.26 compiler to build
the existing, unmodified `int4_probe.linux.main`. It wraps only newly launched
probe children in `strace` 5.16. It never attaches to a process, changes
privileges, edits the probe, or uses production or external data.

Run the local regression and its parser controls with:

```sh
python3 -m unittest discover -s tests/linux_io_errors -v
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  python3 tests/linux_io_errors/check.py
```

The runner first verifies a clean successful `COMMIT` process using the fixed
query prefix in `tests/process_ledger/check_linux.py`, then runs both fixed
recovery `SELECT`s in two separate reopen processes. It passes those actual
backend reply bytes to the merged independent `tests/process_ledger/ledger.py`
and requires a published committed state.

The successful `strace -yy` baseline identifies the file descriptors, paths,
positional offsets, syscall types, and per-syscall occurrence ordinals. The
runner derives targets from that trace for the final transaction's WAL write
and sync, control body write and sync, and publication marker write and sync.
It separately derives reopen WAL and control syncs, followed by derived-data
repair write, sync, and readback. Each injected run checks that exactly one
`EIO (INJECTED)` happened at the same baseline syscall, ordinal, private file,
and offset/count where applicable. A mismatch fails the positive case.

Two live negative controls inject EIO at a prior WAL write while claiming the
final transaction WAL write, and at the final control body sync while claiming
the final marker sync. The harness must recognize the real EIO and reject each
wrong phase. Unit tests also reject wrong files, offsets, sync ordinals,
missing or duplicate injection markers, signal exits, unrelated diagnostics,
and post-error database writes. Disposable Python children check timeout and
interrupt cleanup for the whole private process group. Snapshot tests verify
file type and size before reading image bytes.

Every error case requires exit code 1, the exact phase diagnostic, empty stdout
from the buffered driver, and no later traced database mutation or sync. These
are observations of process output and traced syscalls. Every case gets a
separate private root. A failed root is never reopened by the Blood probe; the
parent reads only its file images to preserve evidence.

## Preserved evidence

The runner prints the new private evidence directory and keeps it on success
and failure. Each case stores its phase and injection directive, complete
`-yy` syscall trace, stdout and stderr, raw decoded response records, and
post-error lock, control, WAL, and data images. Reopen cases also keep the
private input images from immediately before the child starts; fresh cases
record that their roots were empty. The successful baseline stores both
recovery response sets and its ledger result. Evidence files use mode `0600`
and the executable is private; evidence and database directories use mode
`0700`.

After reviewing the printed path, remove that exact run with:

```sh
rm -rf -- /tmp/bloodpg-linux-io-errors-REPLACE_WITH_PRINTED_SUFFIX
```

Do not delete the path until the evidence is no longer needed.

## Scope and limitations

`strace --inject` substitutes the selected child syscall result with `-1 EIO`.
For the injected call, the kernel operation is skipped. This verifies the
Blood code's reported error path, empty buffered-driver stdout, and absence of
later database mutations or syncs visible in the trace. It does not create an
actual filesystem, kernel writeback, or device error. In particular, it does not
prove power-loss behavior, hardware writeback, cross-file atomicity, or the
survival of successful `fsync` calls. The parent-side file images are ordinary
post-process observations, not a recovery attempt or durability proof.

The Linux gate runs the unit controls without invoking strace. The injection
matrix remains a separate local check requiring strace 5.16.

## Provenance

All added Python and documentation are original BloodPG work. The runner
imports the merged local process-ledger schedule and validator; it does not
copy their implementation. Python and `strace` are installed tools, and no
third-party source or fixture is included or redistributed.

The query order and response expectations come from the merged local process
ledger. The runner uses Python 3.10+ standard-library modules and installed
`strace` 5.16. The syscall phases follow the existing
`src/storage/linux_publish.blood`, `src/storage/linux_files.blood`, and
`src/storage/linux_repair.blood` implementations. `blood guide std` and
`blood map` were used to check the pinned standard-library and adapter
signatures. No PostgreSQL or pgrust code, fixture, generated translation,
external implementation, endpoint, user data, paid service, or secret is
used.
