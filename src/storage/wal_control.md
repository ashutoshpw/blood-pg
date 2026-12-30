# WAL control metadata

This module implements the pure byte contract proposed by [ADR 0002](../../docs/adr/0002-simulated-publication.md).
It validates a fixed control image against a caller-provided WAL buffer and can
prepare the next slot body. It performs no I/O and makes no durability or
acknowledgment claim.

## Local API

`storage.wal_control.initialized_bytes()` returns exactly 65,536 bytes. The
first eight are `BPGCTL01`; every other byte is zero.

`storage.wal_control.validate(control, wal)` requires the exact control length
and a WAL buffer no larger than 1 MiB. It returns `Validation` with:

- `certified_end`: the exclusive end in the last published slot, or zero when
  no slot is published.
- `published_slot_count`: the contiguous count of published slots.
- `scan`: the `wal_scan.ScanResult` for exactly `wal[..certified_end]`. Bytes
  afterward are counted as a suffix and are not decoded.

`storage.wal_control.prepare_next(control, wal, prospective_end)` validates the
existing metadata and the exact prospective prefix. `prospective_end` must be
after the current certified end and no larger than `wal.len()`. The interval
from the certified end through this end must contain exactly one complete
transaction. The result gives `PreparedSlot.body` (exactly 32 bytes),
`slot_offset`, and `marker_offset`. The body excludes the publication marker;
the caller is responsible for writing the body and marker in the order
described by ADR 0002. An explicit end lets callers leave a stale physical WAL
suffix outside the prospective publication.

## Byte contract and validation

The 65,536-byte control image has the eight-byte header, 251 fixed 40-byte
slots, and zero-filled padding. Each slot contains:

| Slot offset | Bytes | Value |
|---:|---:|---|
| 0 | 4 | generation, equal to one plus the zero-based slot index |
| 4 | 4 | exclusive WAL end |
| 8 | 8 | terminal record LSN |
| 16 | 8 | transaction ID |
| 24 | 4 | CRC-32C of WAL bytes from zero through the exclusive end |
| 28 | 4 | CRC-32C of slot bytes 0 through 27 |
| 32 | 7 | reserved zero bytes |
| 39 | 1 | zero while unused, `0xA5` when published |

Validation rejects unknown markers, marker holes, nonzero reserved or padding
bytes, malformed unused slots, bad generations, non-increasing boundaries,
bad checksums, and any published slot whose WAL interval is not exactly one
transaction with the stored transaction ID and terminal LSN. A zero marker
ends the published run. Its body may contain staged bytes; later unused slots
must be all zero. Every published prefix checksum is checked in one forward
CRC pass. The shared WAL scanner then checks the full certified prefix once,
including LSN continuity, transaction ordering, page uniqueness, and complete
terminal records. Abort intervals are certified and remain absent from the
scanner's committed image list.

## Evidence

The Blood tests cover the initialized image, both terminal kinds, staged and
reserved bytes, marker holes and unknown markers, nonzero padding, per-slot and
per-prefix checksum failures, semantic mismatches with a recomputed slot CRC,
bad earlier publications, stale suffixes, explicit prospective ends, partial
prefixes, bounds, and all 251 slots plus exhaustion. The incremental CRC helper
is checked against the standard CRC-32C `123456789` vector and the existing WAL
codec implementation.

On 2026-12-30, the exact Blood 0.0.26 toolchain (`#9278c48e`, store
`#33f2e756`) and PostgreSQL 18.6 (`180006`) produced this local evidence:

| Command | Result |
|---|---|
| `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check` | passed |
| `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test` | 157/157 workspace tests passed |
| `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release` | 157/157 workspace tests passed |
| `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check` | passed; 157 Blood tests, 44 oracle regressions, 12 live PostgreSQL fixtures, 20 transaction queries, 3 extended exchanges, both Blood client checks, and 31 benchmark contract checks |

The live command stopped and removed its private PostgreSQL cluster. It did not
run a performance trial. These checks cover source-level deterministic models;
they do not simulate OS crash ordering, media behavior, directory sync, or a
real writer.

## Limits and provenance

There is no file writer, sync, marker write, replay, page validation, data-file
repair, transaction acknowledgment, or failure ledger here. This metadata
contract cannot establish filesystem durability, atomicity across files, or a
production recovery policy. The 1 MiB cap and slot rules are the ADR 0002
simulator assumptions.

The implementation is original BloodPG code based on local ADR 0002 and reuses
the existing `storage.wal_codec` and `storage.wal_scan` APIs. The small
incremental CRC routine follows the CRC-32C convention already implemented in
`wal_codec` so all published prefix checks can be verified in one pass. No
external code, data, or fixtures were imported.

The next dependency is integration-owner review and a separate change that
connects this pure contract to the simulated fault file and independent
acknowledgment ledger. No writer or publication sequence is implemented here.
