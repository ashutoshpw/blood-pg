# Bounded derived-data recovery

`storage.redo_apply.recover` repairs one fixed in-memory data file from the
reopened stable control and WAL byte images. It validates the full published
prefix with `storage.wal_control.validate`, then builds the entire checked
repair plan with `storage.redo_plan.build`, before it writes any data byte.
Control or WAL validation errors and invalid required page/catalog/heap images
leave the data file unchanged.

## Local API

```blood
storage.redo_apply.recover(
    control: [u8],
    wal: [u8],
    mut data: storage.fault_file.File,
    write_modes: [storage.fault_file.WriteMode],
    sync_mode: storage.redo_apply.SyncMode,
) -> Result<storage.redo_apply.Recovery, storage.redo_apply.Error>
```

The caller supplies control and WAL bytes read from the stable contents after
reopening those files. The derived data file must have exactly 65,536 bytes of
capacity, volatile content and stable content. Recovery never reads or trusts
those existing contents. It builds 16 page positions at `page_id * 4,096`,
copies the latest committed image into each occupied position, and leaves each
unoccupied position as canonical zero bytes. It writes the full 65,536-byte
result and returns success only after `File.sync` succeeds.

The result reports the certified WAL end, published slot count and number of
occupied pages repaired. The control validator excludes an unpublished suffix
from its scan. The scanner omits aborted images, so neither aborted images nor
complete transactions after the published end enter the repair plan.

`write_modes` is bounded to 256 entries. Each entry controls one low-level
write call; calls after the list use `Complete`. A `Short` result is retried at
the first unwritten byte. `Zero` returns `WriteMadeNoProgress`; EIO and ENOSPC
return `WriteFailed` with the failing offset. These write errors can leave
volatile data bytes changed, so callers must keep sessions fenced and reopen
files before retrying.

`SyncMode.Complete` models one successful full sync. `SyncMode.Fail` supplies
the ranges the fault file persists before reporting EIO. It returns an error
and leaves the data file fenced even when the supplied ranges cover all
65,536 bytes. Callers must reopen all files after any error, reread stable
control and WAL contents, and retry recovery before admitting sessions.
Recovery performs no control publication, acknowledgment, SQL, or ledger work.

## Tests and commands

`redo_apply_tests.blood` constructs original WAL, catalog and heap bytes using
the merged BloodPG codecs. It publishes three control slots through
`wal_control.prepare_next`: catalog plus heap commit, heap update commit, and
heap update abort. It appends a fourth complete commit without publishing it.
Recovery is compared against all 65,536 expected data bytes after reopen,
including zeroed empty page positions; the repaired catalog and heap are also
decoded and the resulting row checked.

The tests cover short writes, zero progress, EIO, ENOSPC, partial failed-sync
persistence, complete persistence reported as failed, repeated crash/reopen
cycles during torn overwrite, and a final idempotent retry. Corrupt control,
required WAL, and a malformed required page image with valid outer WAL and
control checksums are each rejected before data changes.

Run from the repository root with Blood 0.0.26 and PostgreSQL 18.6 available:

```sh
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --show-output --slowest 10
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release --show-output --slowest 10
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

Executed on 2026-12-30 with Blood 0.0.26 (`#9278c48e`, store
`#33f2e756`) and PostgreSQL 18.6 (`180006`). Uncached `blood check` passed;
normal and release suites each passed 168/168 tests. The full `scripts/check`
passed 168 Blood tests, 44 oracle regressions, 12 live PostgreSQL fixtures,
20 transaction queries, 3 extended exchanges, both Blood client checks, 11
client peer regressions and 31 benchmark contract checks. The disposable
PostgreSQL cluster was stopped and removed. No performance trial ran.

## Assumptions, limits, and provenance

This is an original BloodPG simulator over `storage.fault_file.File`, not an
operating-system file writer. It models the fixed initialized 64 KiB data file,
bounded page formats and fault-file persistence behavior only. It makes no
claim about real filesystem sync, directory sync, atomicity across files,
media error behavior, server session fencing or production recovery safety.
The caller owns session fencing, reopening all files after errors, and reading
the stable control/WAL inputs again for each retry. The catalog and heap subset
is the currently merged `int4_catalog` and `int4_heap` format.

The implementation and tests are original BloodPG code and use only merged
BloodPG APIs and the pinned Blood 0.0.26 `std.bytes` library. Test WAL, catalog,
heap and page images are independently constructed in Blood tests. No
PostgreSQL or pgrust code, fixtures, external WAL, generated translations,
production endpoint, user data or real secret was used.

The next dependency is parent review and integration after green hosted checks.
