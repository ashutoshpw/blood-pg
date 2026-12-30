# Private page image codec v1

`storage.page_codec` converts one logical page image to and from exactly 4096
bytes. It is a byte-format utility. It does not open files, append WAL, choose
recovery actions, infer durability, or interpret catalog or heap payloads.

## Wire format

All multi-byte values use unsigned big-endian byte order. The page size is
`storage.wal_codec.PAGE_IMAGE_BYTES`. The final four bytes hold CRC-32C over
every preceding byte, including the header, opaque payload, and zero padding.

| Offset | Size | Field | v1 value or meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | Magic | ASCII `BPGP` |
| 4 | 1 | Version | `1` |
| 5 | 1 | Kind | `1` catalog, `2` heap |
| 6 | 2 | Header length | `28`; excludes payload, padding, and checksum |
| 8 | 8 | Global page ID | Any `u64`, including zero |
| 16 | 8 | Page LSN | Nonzero `u64`; must equal the enclosing WAL image LSN |
| 24 | 2 | Payload length | `0` through `4064` bytes |
| 26 | 2 | Reserved | Must be zero |
| 28 | 0..4064 | Opaque payload | Bytes supplied by a caller; no heap or row semantics |
| after payload | variable | Padding | All zero through offset `4091` |
| 4092 | 4 | CRC-32C | Big-endian checksum over offsets `0..4091` |

CRC-32C is reused from `storage.wal_codec.crc32c` and uses the reflected
Castagnoli polynomial `0x82F63B78`, initial value `0xFFFFFFFF`, and final XOR
`0xFFFFFFFF`. It detects accidental corruption only; it is not authentication.

## API

- `Page { kind, page_id, page_lsn, payload }` is the typed page. `PageKind` is
  `Catalog` or `Heap`.
- `encode(page)` returns one 4096-byte image and rejects a zero page LSN or a
  payload larger than 4064 bytes.
- `decode(input, expected_page_id)` requires exact size, valid v1 fields,
  canonical zero padding, a valid checksum, and the expected global page ID.
- `decode_wal_image(input, expected_page_id, wal_lsn)` also requires the
  embedded page LSN to exactly equal the enclosing WAL record LSN.

The decoder rejects unsupported kinds and versions, malformed headers,
nonzero reserved bytes, impossible payload lengths, nonzero padding, identity
mismatches, zero LSNs, and checksum corruption. Recomputing a checksum after
changing a malformed field does not make that page valid.

## Tests and local commands

From the repository root with the pinned Blood 0.0.26 executable:

```sh
"$HOME/.blood/blood" check
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release
```

The page tests cover a fixed golden header, payload and checksum, zero padding,
catalog and heap round trips, empty and maximum payload bounds, exact-size
rejection, zero LSN, malformed fields with recomputed checksums, wrong page
identity, checksum corruption, zero and maximum page IDs, and round trips
through `storage.wal_codec` with exact WAL LSN verification.

On 2026-12-30 with Blood `0.0.26 (#9278c48e, store vintage #33f2e756)`,
`blood check` passed. Uncached normal and release test runs each passed 101/101
tests. The requested root `scripts/check` command also passed: 101 Blood tests,
44 oracle tests, live PostgreSQL 18.6 checks and replays, and 31 benchmark
contract tests. Its disposable PostgreSQL cluster was stopped and removed.

## Limits and unresolved contracts

This is a private page image format with no migration or compatibility policy.
The page ID is global at the codec boundary; mapping it to database, relation,
fork, or block identity is outside this module. The payload is opaque. This
codec does not define catalog or heap layouts, recovery, WAL ordering, file I/O,
or stable-storage guarantees. CRC-32C provides no authenticity or tamper
protection.

## Provenance

The format, Blood implementation, and tests are original BloodPG work. The
golden bytes are fixed from the format above. CRC-32C is shared with the
existing BloodPG WAL codec, whose standard check vector is `123456789` ->
`0xE3069283`. No PostgreSQL or pgrust source, fixtures, generated translation,
external record, or user data was copied. The only library used here is
`std.bytes` from the installed Blood 0.0.26 toolchain; no third-party code or
fixtures are vendored. Blood standard signatures were checked with
`blood guide std`, and the repository API with `blood map --in src/storage
--sig --all`.
