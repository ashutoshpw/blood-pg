# Private WAL byte codec v1

`storage.wal_codec` encodes and decodes one bounded, private WAL record at a
time. It is a byte-format utility. It does not open files, append records,
choose recovery actions, authorize tail truncation, or establish durability.

## Wire format

All multi-byte integers use unsigned big-endian byte order. The record length
includes the full header, any payload, and the final checksum.

| Offset | Size | Field | v1 value or meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | Magic | ASCII `BPGW` |
| 4 | 1 | Version | `1` |
| 5 | 1 | Kind | `1` page image, `2` commit, `3` abort |
| 6 | 2 | Header length | `28`; excludes payload and checksum |
| 8 | 4 | Record length | `32` for commit/abort; `4136` for page image |
| 12 | 8 | LSN | Nonzero `u64` record sequence value |
| 20 | 8 | Transaction ID | Nonzero `u64` |
| 28 | 8 | Page ID | Present only for kind `1` |
| 36 | 4096 | Page image | Present only for kind `1`; opaque bytes |
| final 4 bytes | 4 | CRC-32C | Big-endian checksum over all preceding bytes in this record |

Commit and abort have no payload. Their 4-byte checksum starts at offset 28.
Page images have a 4104-byte payload made of the 8-byte page ID followed by
exactly 4096 image bytes. CRC-32C uses the reflected Castagnoli polynomial
`0x82F63B78`, initial value `0xFFFFFFFF`, and final XOR `0xFFFFFFFF`. The
standard check input `123456789` yields `0xE3069283`.

## API

- `Record { lsn, transaction_id, kind }` is the typed record. `RecordKind` is
  `PageImage { page_id, image }`, `Commit`, or `Abort`.
- `encode(record)` rejects zero LSNs, zero transaction IDs, and images whose
  byte count is not exactly 4096. It returns a complete record byte vector.
- `decode_one(input)` returns `NeedMore { minimum }` for a valid incomplete
  prefix, `Err(DecodeError)` for invalid input, or `Record { consumed, record }`
  for one complete record. `consumed` leaves any following record in the
  caller's input.
- `crc32c(input)` exposes the checksum calculation for the known-vector test
  and callers that need the same checksum convention.

The decoder checks each available magic, version, kind, header-length, and
record-length byte as soon as it can rule out every valid continuation. It does
not allocate from the declared length. It validates a zero LSN as soon as all
eight LSN bytes are available, before waiting for the transaction ID. Once the
bytes before the checksum are present, it checks each available checksum byte
immediately and retains the full-checksum diagnostic when all four bytes are
available.

`NeedMore.minimum` is the next total input size needed to advance validation,
not necessarily the complete record size. For example, a partial LSN asks for
the remaining LSN bytes, a complete LSN asks for the transaction ID, and a
complete checksum body asks for one checksum byte at a time. A single-record
decoder does not validate LSN continuity or transaction state across records.

## Tests and local commands

From `src/storage` with the pinned Blood 0.0.26 executable:

```sh
"$HOME/.blood/blood" check
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --show-output --slowest 10
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release --show-output --slowest 10
```

The codec tests cover the CRC-32C check vector, fixed golden commit/abort
records, a fixed page-image header and checksum, all three record round trips,
every proper record prefix, concatenation and consumed length, invalid magic,
unsupported version and kind, malformed header and record lengths, zero IDs,
checksum-field and page-image corruption, image length rejection, and maximum
unsigned LSN, transaction ID, and page ID. Negative split tests reject
impossible partial header and length fields, a complete zero LSN before the
transaction ID arrives, and an incorrect partial checksum. Valid prefixes for
all record kinds remain incomplete, with the next required buffer size checked
at each validation boundary.

At the implementation worktree, `blood check` passed. Both uncached normal and
release test commands executed 83 tests and passed 83 with no skips or refusals.
The repository integration command is:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

That exact root command passed on 2026-12-30. It ran the 83 Blood tests, the
private PostgreSQL 18.6 checks and socket/client replays, and 31 baseline tests;
its disposable PostgreSQL cluster was stopped and removed.

## Limits and unresolved contracts

CRC-32C detects accidental byte changes only. It is not authentication,
tamper protection, or evidence that a write reached stable storage. This codec
does not implement a file format migration, WAL stream validator, record
ordering policy, recovery algorithm, or safe truncation rule. The integration
owner must define how this byte format connects to the storage model and any
future VFS before it is used for recovery or persistence.

## Provenance

The format, Blood implementation, and tests are original BloodPG work. The
golden bytes are fixed from the format above; the CRC-32C implementation is
checked against the published `123456789` check vector. No PostgreSQL or
pgrust source, fixture, generated translation, external record, or user data
was copied. No third-party implementation code or fixture is included; the
only library dependency is `std.bytes` from the installed Blood 0.0.26
toolchain, which remains external and is not vendored here. Blood standard
signatures were checked with `blood guide std`, and the exported package API
was inspected with `blood map --in src/storage --sig`.
