# Bounded single-page int4 heap

`storage.int4_heap` is an original pure Blood model for the explicit non-NULL
two-int4 subset assigned for M3. It stores one relation's rows in insertion
order and provides no SQL or transaction execution.

## API and behavior

- `new(relation_oid)` creates an empty heap and rejects OIDs below 16384.
- `Row` contains two `i32` fields, `first` and `second`. There is no null marker
  or value that is reinterpreted as NULL.
- `read_all` returns all rows in insertion order. `read` filters by a selected
  `Column` and returns every match in that same order, including duplicates.
- `insert` returns a new heap with the row appended, or `HeapFull` at capacity.
- `update_equal` takes a predicate column and value plus an assignment column
  and value. It assigns only the selected field in every matching row and
  retains each row's other field. Its `affected` count includes duplicate and
  unchanged matches.
- `delete_equal` removes every match, retains the order of the remaining rows,
  and reports the exact number removed.
- Operations read their input heap and return new values. A failed insert does
  not alter its input.

## Opaque payload v1

The payload is encoded independently from the enclosing page image. All
multi-byte fields use big-endian byte order. Each signed int4 is stored as its
two's-complement 32-bit bit pattern. The decoder requires an exact length from
the row count; there is no inner padding.

| Offset | Size | Field | Meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | Magic | ASCII `I4HP` |
| 4 | 1 | Version | `1` |
| 5 | 1 | Reserved | Must be `0` |
| 6 | 2 | Row count | Unsigned big-endian count |
| 8 | 4 | Relation OID | Unsigned big-endian, at least 16384 |
| 12 | 8 per row | Rows | `first` int4, then `second` int4 |

`storage.page_codec.MAX_PAYLOAD_BYTES` is 4064 bytes. The fixed 12-byte header
and 8-byte rows allow 506 rows, for a maximum encoded payload of 4060 bytes.
The remaining four bytes cannot hold another row. `decode` rejects oversized
payloads, malformed headers, counts above this bound, any declared-count and
actual-length mismatch, invalid relation OIDs, and a relation OID that differs
from the caller's expected OID.

To wrap the payload, callers use `storage.page_codec.Page` with kind `Heap`.
The page codec owns global page identity, page LSN, page checksum, and outer
padding. Mapping that global page ID to a catalog relation is outside this
module.

## Local commands and evidence

From the repository root with the pinned Blood 0.0.26 executable:

```sh
"$HOME/.blood/blood" check
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --show-output --slowest 10
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release --show-output --slowest 10
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

On 2026-12-30, `blood check` passed. Uncached normal and release runs each
passed all 113 workspace tests. The requested `scripts/check` command passed
all 113 Blood tests, 44 oracle tests, live PostgreSQL 18.6 checks and replays,
11 Blood client offline regressions and its live smoke, and 31 benchmark
contract tests. The private PostgreSQL cluster was stopped and removed by the
check script. `blood guide std`, `blood map --sig std/bytes.blood`, and
`blood map --in src/storage --sig --all` were used to check the standard byte
operations and exported package signatures.

The heap tests cover canonical empty and populated bytes, signed int4 minimum
and maximum, relation OID bounds and mismatch, exact payload lengths, empty and
full capacity, failed insert immutability, deterministic reads, duplicates,
multi-row updates and deletes, unchanged update counts, a `Heap` page round
trip, and an inner payload with invalid structure whose outer page checksum is
valid. Update tests cover same-column duplicate assignments, both cross-column
predicate and assignment orientations, unchanged values, no matches, and
preservation of the source heap.

## Limits and next dependency

This is a bounded in-memory page value and codec. It does not execute SQL or
transactions, represent NULL, enforce constraints, implement MVCC, persist
data, or make a durability claim. There is no multi-page scan, index, catalog
lookup, or relation allocation. The module has not been exercised through the
parent's catalog adapter or transactional-copy staging.

The next dependency is the parent integration that maps a global page ID to
the catalog's relation OID and stages heap page copies inside a transaction.
That adapter must preserve this payload's exact relation identity and bounds.

## Provenance

The format, implementation, tests, and this note are original BloodPG work
based on the assigned two-int4 M3 subset. The implementation uses only the
existing `storage.page_codec` API and Blood 0.0.26 `std.bytes` operations.
`blood guide std` and the compiler signature maps were consulted. No
PostgreSQL or pgrust code, fixtures, or generated translations were copied;
no external or user data was used.
