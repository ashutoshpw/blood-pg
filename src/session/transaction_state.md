# Restoring committed session state

`bloodpg.session.committed_snapshot(engine)` returns a detached copy of the
engine's committed catalog and heaps. The heap vector follows catalog descriptor
order. It reads only `engine.committed`: active and failed transactions still
export the last committed data, while their staged changes are excluded.

`bloodpg.session.transaction_state.restore_engine(image)` decodes one fixed
65,536-byte stable data image and returns a fresh idle transaction engine. The
caller must supply stable bytes after a successful
`storage.redo_apply.recover`. The restore helper does not read control or WAL
files and does not accept a recovery receipt: the caller remains responsible
for WAL certification, session fencing, reopening, and page-LSN freshness.
Page decoding checks structure and checksum only; it cannot establish that an
image belongs to the newest certified WAL boundary.

## Image contract

The image has sixteen 4,096-byte positions. Page 0 contains the global
`storage.int4_catalog` page. Each descriptor must use the current session
allocator layout: relation OID `16,384 + descriptor_index`, heap page ID
`descriptor_index + 1`. The matching page must be a `storage.page_codec` heap
page whose payload decodes as an `storage.int4_heap` for that descriptor's OID.
These checks prevent later `CREATE TABLE` operations from reusing an existing
OID or page ID.

Every unreferenced page position must contain exactly zero bytes. The page
codec also rejects nonzero page padding, and the catalog and heap decoders
reject invalid or noncanonical payloads. A fully zero-filled image represents
a fresh empty engine. A zero catalog page with any nonzero heap position is
rejected as an orphan.

The public `CommittedSnapshot` is a copied in-memory value, not a WAL record or
a persistence acknowledgment. `engine_from_committed_snapshot` is the narrow
bridge used by the decoder to construct a fresh idle engine; it checks the
heap count, OID matching, and allocator layout again before building private
heap slots.

## Errors and limits

Restore rejects the wrong image length, corrupt or wrong-kind catalog and heap
pages, wrong physical page IDs, invalid catalog and heap payloads, missing
referenced heaps, nonzero unreferenced page slots, and layouts incompatible
with the current allocator. It also rejects the six system column names that
the session's `CREATE TABLE` path rejects: `ctid`, `xmin`, `cmin`, `xmax`,
`cmax`, and `tableoid`. The ordinary user column name `oid` remains valid. It
supports the existing bounded int4 catalog and heap formats only. It adds no
WAL certification, LSN freshness check, file I/O, catalog migration,
concurrent-session behavior, or broader SQL support.

## Tests and checks

The tests build canonical page images from the existing BloodPG codecs. They
cover all-zero fresh restore; committed snapshots taken during staged updates,
staged DDL, and a failed transaction; query results after restore; later table
creation and updates; a second export/restore round trip; a stable image
obtained from a successful `storage.redo_apply.recover`; direct and encoded
restore rejection for all six system columns in both descriptor positions;
acceptance of `oid`; and negative cases
for image length, page kind and identity, heap/catalog OID mismatch, missing
pages, orphan slots, corrupt pages, nonzero page padding, and allocator
collisions. These codec-built fixtures do not certify WAL or LSN freshness.

From `src/session`:

```sh
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release
```

From the repository root, with the local Blood 0.0.26 toolchain and PostgreSQL
18.6 reference binaries:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

Executed on 2026-12-30 on Linux x86-64 with Blood 0.0.26 (`#9278c48e`, store
`#33f2e756`) and PostgreSQL 18.6 (`180006`). Uncached normal and release
`blood test` each passed 195/195 session workspace tests. The full command
passed 195 Blood tests, 44 oracle regressions, 3 extended-query exchanges, 9
libpq simple cases, 3 extended parameter cases, 20 live transaction queries,
12 live simple fixtures, 13 transaction comparator checks, and 31 benchmark
contract tests. The private PostgreSQL cluster was stopped and removed. No
performance run was performed.

## Provenance

The snapshot bridge, image decoder, and tests are original BloodPG code. They
use the merged local APIs in `src/storage/int4_catalog.blood`,
`src/storage/int4_heap.blood`, `src/storage/page_codec.blood`, and
`src/storage/redo_apply.blood`, plus the pinned Blood 0.0.26 standard library.
The state tests build all data images from those local codecs. No PostgreSQL or
pgrust implementation, fixtures, tests, generated translations, external data,
or production endpoints were used.

The next dependency is parent review and integration after green hosted checks.
