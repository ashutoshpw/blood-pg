# Bounded deterministic redo plan

`storage.redo_plan.build(scan)` accepts a successful
`storage.wal_scan.ScanResult` and returns `Result<Plan, Error>`. The caller
supplies the scanner result after obtaining and certifying its WAL boundary.
This module does not choose that boundary or change scanner policy.

## API and behavior

- `Plan.images` contains the latest complete committed image for each page,
  sorted by global page ID. Each `PlannedImage` carries its page ID, image LSN,
  and original 4,096-byte image. An empty committed scan returns an empty plan.
- Every committed image is checked, even if a later transaction replaces it.
  The page codec verifies exact size, checksum, page ID, and the match between
  embedded page LSN and WAL image LSN. Page 0 must be a catalog page. Pages 1
  through 15 must be heap pages.
- Catalog and heap payloads are decoded with `storage.int4_catalog` and
  `storage.int4_heap`. For each committed transaction, the resulting catalog
  must retain every prior descriptor unchanged and may append new relations.
  Every catalog relation must have one matching heap image, and every retained
  heap image must belong to a catalog relation with the same relation OID.
- Catalog and heap images can appear in either order inside one transaction.
  Heap-only updates are accepted for existing relations. A new relation must
  have its heap image in the transaction that introduces it. DROP, ALTER,
  orphan heaps, missing heaps, and relation identity reassignment are rejected.
- Aborted images are absent from `ScanResult` by scanner contract, so the
  planner does not inspect them. The result is only a pure repair plan; the
  caller owns file writes and synchronization.

The planner never reads or writes files and does not publish control metadata,
truncate WAL, or acknowledge transactions. It returns no plan when any
committed image or transaction boundary is invalid.

## Tests and local evidence

The tests build records with the repository WAL codec, scan them with
`storage.wal_scan`, and pass the successful result to the planner. They cover
empty and aborted scans, checksum and identity failures, wrong kind and LSN,
valid-CRC malformed inner payloads, a malformed image superseded by a later
image, multi-transaction replay, both image orders, heap-only updates, missing
and orphan heaps, heap OID mismatch, catalog rewrite rejection, sorted output,
and repeated deterministic planning.

Executed from `src/storage` with the installed Blood 0.0.26 toolchain on
2026-12-30:

```sh
"$HOME/.blood/blood" check
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --show-output --slowest 10
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release --show-output --slowest 10
```

All three commands passed. Both uncached test modes executed 154 tests with
154 passed, 0 failed, 0 skipped, and 0 refused. The package API was inspected
with `blood map --in src/storage --sig --all`, and Blood standard signatures
were checked with `blood guide std`.

The repository-wide check was run from the repository root:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

It passed Blood check and 154/154 Blood tests, 44 oracle tests, the
PostgreSQL 18.6 checks (12 fixtures and 20 transaction queries), the client
and socket replays, 11 Blood client regressions, and 31 benchmark contract
tests. The disposable PostgreSQL cluster was stopped and removed by the
script. These checks do not exercise filesystem durability or a production
recovery caller.

## Limits and next dependency

The planner handles the current v1 page format and bounded int4 catalog/heap
subset only. It assumes its `ScanResult` came from the merged scanner and does
not independently certify the durable end, WAL contiguity, abort filtering, or
control metadata. CRC-32C detects accidental corruption and does not
authenticate images. No real filesystem, crash, durability, or performance
claim follows from this code or its unit tests.

The next dependency is a reviewed caller that obtains the certified end from
the publication contract, builds this plan before modifying the derived data
file, writes the complete plan, and synchronizes it. The integration owner
retains the control metadata, fault-file, and acknowledgment-ledger work.

## Provenance

The planner, tests, and this document are original BloodPG work. Tests generate
WAL and page images using this repository's `storage.wal_codec`,
`storage.page_codec`, `storage.int4_catalog`, and `storage.int4_heap`. No
PostgreSQL or pgrust source, fixtures, generated translations, external WAL,
production endpoint, or user data was used. The only external library is
`std.bytes` from the pinned Blood 0.0.26 toolchain. No third-party code or
fixtures are vendored.
