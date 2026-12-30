# Linux I/O error fencing regression

This standalone Linux check uses the installed Blood 0.0.26 compiler to build
the existing, unmodified `int4_probe.linux.main`. It wraps only newly launched
probe children in `strace` 5.16. It never attaches to a process, changes
privileges, edits the probe, or uses production or external data.

Run the offline unit controls, the default EIO matrix, and the separately
selected ENOSPC matrix with:

```sh
python3 -m unittest discover -s tests/linux_io_errors -v
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  python3 tests/linux_io_errors/check.py
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  python3 tests/linux_io_errors/check.py --errno ENOSPC
```

The EIO matrix remains the default. It checks six final transaction publication
phases and five reopen phases, including the derived-data readback. The ENOSPC
matrix checks the same six publication phases, both reopen preflight syncs, and
the derived-data repair write and sync. It does not inject ENOSPC into the
readback because that phase is not a write or sync. Both matrices derive their
targets from a successful `strace -yy` baseline and preserve the syscall
occurrence ordinal, private file path, and positional offset/count when present.

Each matrix first verifies a clean successful `COMMIT` process using the fixed
query prefix in `tests/process_ledger/check_linux.py`, then runs both fixed
recovery `SELECT`s in two separate reopen processes. It passes those actual
backend reply bytes to the merged independent `tests/process_ledger/ledger.py`
and requires a published committed state.

Every injected case verifies exactly one `(INJECTED)` event with the selected
errno, the baseline syscall and ordinal, the intended phase and file, exit code
1, the exact phase diagnostic, empty stdout from the buffered driver, and no
later traced database mutation or sync. The default EIO run retains the two
existing wrong-phase controls: an earlier WAL write claimed as the final WAL
write, and the final control body sync claimed as the marker sync. The ENOSPC
run has those same phase controls plus a wrong-errno control that injects EIO
at the correct final WAL write while expecting ENOSPC. The runner must reject
that errno mismatch.

Every error case gets a separate private root. A failed root is never reopened
by the Blood probe; the parent reads only its file images to preserve evidence.
Unit tests also reject wrong files, offsets, sync ordinals, errno, missing or
duplicate injection markers, signal exits, unrelated diagnostics, and
post-error database writes. Disposable Python children check timeout and
interrupt cleanup for the whole private process group. Snapshot tests verify
file type and size before reading image bytes.

## Preserved evidence

Each matrix prints a new private evidence directory and keeps it on success and
failure. The default is under `/tmp/bloodpg-linux-io-errors-*`; the directory
and private database roots use mode `0700`, evidence files use mode `0600`, and
the runner does not remove the evidence. Each case stores its expected phase,
errno, injection directive, complete `-yy` syscall trace, stdout and stderr,
response records, and post-error lock, control, WAL, and data images. Reopen
cases also keep the private input images from immediately before the child
starts; fresh cases record that their roots were empty. The successful baseline
stores both recovery response sets and its ledger result. `summary.json`
records the matrix selection, case results, evidence path, and limits.

Keep the printed path until its evidence is no longer needed. After reviewing
it, remove only that exact run with:

```sh
rm -rf -- /tmp/bloodpg-linux-io-errors-REPLACE_WITH_PRINTED_SUFFIX
```

## Scope and limitations

`strace --inject` substitutes the selected child syscall result with `-1 EIO`
or `-1 ENOSPC`; the kernel operation is skipped. These tests check the Blood
code's reported error path, process output, and absence of later database
mutations or syncs visible in the trace. They do not create an actual
filesystem, kernel writeback, or device error. They do not prove power-loss
behavior, hardware writeback, cross-file atomicity, or the survival of
successful `fsync` calls. Parent-side file images are ordinary post-process
observations, not a recovery attempt or durability proof.

The Linux gate runs the unit controls without invoking strace. Both injection
matrices are separate local checks that require Linux, the pinned Blood 0.0.26
compiler, and strace 5.16. `scripts/check` runs the offline unit suite; it does
not run either live syscall-injection matrix.

## Recorded verification

On 2026-12-30, Linux `5.15.0-198-generic` and Python 3.14.5 passed these
commands with Blood 0.0.26 and strace 5.16:

| Command | Result | Preserved evidence |
| --- | --- | --- |
| `PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tests/linux_io_errors -v` | 15 tests passed | Offline parser, errno, process cleanup, and snapshot controls |
| `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 python3 tests/linux_io_errors/check.py` | EIO: 11 injected cases and 2 wrong-phase controls passed; baseline ledger was published | `/tmp/bloodpg-linux-io-errors-g1bsx2dp` |
| `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 python3 tests/linux_io_errors/check.py --errno ENOSPC` | ENOSPC: 10 write/sync cases, 2 wrong-phase controls, and 1 wrong-errno control passed; baseline ledger was published | `/tmp/bloodpg-linux-io-errors-_korhr2u` |
| `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check` | Exit 0; repository offline gate passed, including all 15 Linux I/O error unit tests | The script removed its temporary build directory on exit |

The recorded `scripts/check` run did not run PostgreSQL live comparisons because
`PG_BIN` was unset. The focused strace evidence directories remain private and
are mode `0700`; their summaries and per-case traces identify the exact errno,
phase, ordinal, child output, and post-error mutation count.

## Provenance

All Python and documentation in this directory are original BloodPG work. The
runner imports the merged local process-ledger schedule and validator; it does
not copy their implementation. Python and `strace` are installed tools, and no
third-party source or fixture is included or redistributed.

The query order and response expectations come from the merged local process
ledger. The runner uses Python 3.10+ standard-library modules and installed
`strace` 5.16. The syscall phases follow the existing
`src/storage/linux_publish.blood`, `src/storage/linux_files.blood`, and
`src/storage/linux_repair.blood` implementations. `blood guide std` and
`blood map` were used to check the pinned standard-library and adapter
signatures. No PostgreSQL or pgrust code, fixture, generated translation,
external implementation, endpoint, user data, paid service, or secret is used.
