# Bounded int4 namespace catalog

`storage.int4_catalog` models one namespace with at most fifteen two-column
int4 relations. It is an in-memory value plus a canonical payload codec. A
global catalog page uses page ID `0` through `storage.page_codec`; relation
heap page IDs are caller supplied values from `1` through `15`.

## Descriptor contract

Each relation contains a relation name, two ordered distinct column names, a
caller-supplied `u32` relation OID of at least `16384`, and a caller-supplied
heap page ID in `1..=15`. Relation names, OIDs, and heap page IDs are unique
within one catalog, and the two column names in each relation are distinct.
Names must already be folded ASCII and match
`[a-z_][a-z0-9_$]*`, with a byte length from 1 through 63. This module does
not fold names or check SQL keywords.

`empty` creates a catalog, `lookup` finds a descriptor by exact name, and
`create` returns a new catalog after validating one descriptor. The source
value is unchanged on success and failure. `Catalog` values can be cloned for
local staging and rollback; the clone owns its descriptor vector. This is a
value model only and does not execute transactions or provide MVCC.

## Payload v1

All integer fields are unsigned and big-endian. The payload has no padding or
trailing bytes.

| Field | Size | Meaning |
| --- | ---: | --- |
| Version | 1 byte | `1` |
| Relation count | 1 byte | `0..=15` |
| Relation name | 1-byte length, then bytes | Folded ASCII identifier |
| First column | 1-byte length, then bytes | First ordered int4 column |
| Second column | 1-byte length, then bytes | Second ordered int4 column |
| Relation OID | 4 bytes | At least `16384` |
| Heap page ID | 8 bytes | `1..=15` |

The three variable length names are encoded in relation, first-column,
second-column order. The maximum payload is `MAX_CATALOG_PAYLOAD_BYTES`, or
3,062 bytes. That stays below
`storage.page_codec.MAX_PAYLOAD_BYTES` (4,064 bytes). `encode_page` wraps the
payload as a `Catalog` page at global page ID zero; `decode_page` verifies the
page envelope and then validates the payload.

Decoding rejects unsupported versions, counts above fifteen, truncation,
invalid or overlong names, identical column names, OIDs below the boundary,
heap IDs outside the range, duplicate relation names or IDs, and trailing
bytes. Outer page checksum validity does not bypass payload validation.

## Tests and local commands

From the repository root with pinned Blood 0.0.26:

```sh
"$HOME/.blood/blood" check
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

The tests cover empty and fifteen-relation payloads and page round trips,
identifier and numeric boundaries, exact lookup, caller-supplied IDs, create
conflicts and capacity, source immutability and independent staging clones,
malformed payloads, duplicate conflicts during decode, and invalid catalog
payload under a valid outer page checksum.

On 2026-12-30 with Blood `0.0.26 (#9278c48e, store vintage #33f2e756)`,
`blood check` passed. Uncached normal and release runs each passed 118/118
Blood tests. The requested `scripts/check` command passed 118 Blood tests,
44 oracle tests, 12 live PostgreSQL fixtures, 20 transaction queries, the
private simple and extended replays, 11 Blood client cases, and 31 benchmark
contract tests. The temporary PostgreSQL cluster was stopped and removed.

## Limits and unresolved contracts

This catalog has no namespace identifier, DDL policy, SQL keyword table,
allocation policy, transaction execution, MVCC, persistence, crash recovery,
or durability claim. Its single namespace and global page placement are
provided by the caller's surrounding design. It does not imply a relation
heap format or allocate OIDs or heap pages.

## Provenance

The payload format, Blood implementation, and tests are original BloodPG work.
No PostgreSQL or pgrust code, fixtures, or generated translations were copied.
The only library APIs used are `std.bytes` and `std.text` from pinned Blood
0.0.26 and the existing BloodPG `storage.page_codec`. The codec and outer page
checksum behavior are covered by the existing page codec's tests.
