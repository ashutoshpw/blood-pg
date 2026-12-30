# Bounded derived-data recovery

`storage.redo_apply.prepare` validates the full published prefix with
`storage.wal_control.validate`, then builds the entire checked repair plan with
`storage.redo_plan.build` and constructs a complete canonical data image.
`storage.redo_apply.recover` uses this same preparation before it checks the
destination or writes any data byte. Control or WAL validation errors and
invalid required page/catalog/heap images leave the data file unchanged.

## Local API

```blood
storage.redo_apply.prepare(
    control: [u8],
    wal: [u8],
) -> Result<storage.redo_apply.PreparedRepair, storage.redo_apply.Error>

storage.redo_apply.recover(
    control: [u8],
    wal: [u8],
    mut data: storage.fault_file.File,
    write_modes: [storage.fault_file.WriteMode],
    sync_mode: storage.redo_apply.SyncMode,
) -> Result<storage.redo_apply.Recovery, storage.redo_apply.Error>
```

`PreparedRepair` contains a 65,536-byte image, the certified WAL end, the
published slot count and the number of occupied pages repaired. All four
fields are `priv`; callers read them through immutable accessors
`PreparedRepair.data_image()`, `certified_end()`, `published_slot_count()` and
`repaired_page_count()`. Only code in `storage.redo_apply` can construct the
type, so callers cannot supply an image or change validated metadata. It
performs no file operation and returns no completion receipt. `recover` returns
`Recovery` only after all image bytes are written and `File.sync` succeeds.

The caller supplies control and WAL bytes read from the stable contents after
reopening those files. The derived data file must have exactly 65,536 bytes of
capacity, volatile content and stable content. Recovery never reads or trusts
those existing contents. Preparation builds 16 page positions at
`page_id * 4,096`, copies the latest committed image into each occupied
position, and leaves each unoccupied position as canonical zero bytes.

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
Preparation is compared byte-for-byte with both the fixture's full expected
image and the applied, reopened recovery image. The test checks the heap page
LSN to exclude the aborted and unpublished tail images and checks every unused
page byte is zero. It also checks malformed control/WAL prefixes and invalid
required page images fail preparation. Applied recovery decodes the resulting
catalog and heap and checks the recovered row.

Compiler-boundary probes ran in disposable copies of the repository, with
probe code added only to `storage.redo_apply_tests`. A struct-literal forgery
was rejected with `privacy_violation`. Writes to each metadata field and the
image field were rejected with `sealed_field_write`; writes through the
returned image slice were rejected with `cannot_mutate_immutable_borrow` (an
assignment directly to the accessor call was rejected with `invalid_place`).
An initial probe with omitted visibility compiled, confirming Blood's default
package access; the fields use explicit `priv` as a result. The temporary
copies were removed and no negative probe source is retained in the repository.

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
normal and release suites each passed 219/219 tests. The full `scripts/check`
passed 219 Blood tests, the Linux lock preflight, 44 oracle regressions, 13
transaction tests, 12 live PostgreSQL fixtures, 20 transaction response
streams, 3 extended exchanges, 11 client peer regressions and 31 benchmark
contract checks. The disposable PostgreSQL cluster was stopped and removed.
No performance trial ran.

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
