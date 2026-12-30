# ADR 0002 · Publishing a WAL boundary in the byte simulator

Proposed for M3. This is a correctness experiment for the
[fault file](../../src/storage/fault_file.md). It makes no filesystem or
throughput prediction. The test ledger is an independent observer. Recovery
must work with the ledger removed.

## Decision and assumptions

Start with one writer, one synthetic database, a preinitialized control file
and an append-only WAL capped at 1 MiB. No compaction, checkpoint, file
replacement or reuse of published space. Store full 4,096-byte images. Each
transaction writes at least one distinct page and one commit or abort.
Read-only transactions need no log entry. The smallest logged transaction
uses 4,168 bytes, so at most 251 publications fit.

The simulator can persist any subset of bytes before a barrier. Each byte
retains its old or new value. A successful sync persists the full file.
Synced bytes remain intact until explicitly overwritten. Power loss discards
volatile state. There is no concurrent writer, cross-file atomicity, reordered
write after a successful barrier, loss of previously synced bytes, or silent
replacement of a file. CRC-32C detects accidental corruption only. In particular,
a published marker silently reverting to its initial value is indistinguishable
from an interrupted publication in this model. Real media require a separate
metadata and failure analysis before use.

## Control file and ordering

Use a fixed 65,536-byte control file, initialized and synced before this
experiment starts. Bytes 0 through 7 are ASCII `BPGCTL01`. The next 251 slots
are 40 bytes each. All other bytes are zero. Refuse missing, truncated or
oversized control files and unknown headers. Initialize unused slots to zero.
Use unsigned big-endian integers and the project's WAL CRC-32C convention.

| Slot offset | Bytes | Contents |
|---|---:|---|
| 0 | 4 | Sequential generation starting at 1, equal to slot index plus one |
| 4 | 4 | Exclusive WAL end in bytes |
| 8 | 8 | Terminal record LSN |
| 16 | 8 | Transaction ID |
| 24 | 4 | CRC-32C of WAL bytes from zero to the exclusive end |
| 28 | 4 | CRC-32C of slot bytes 0 through 27 |
| 32 | 7 | Reserved zero |
| 39 | 1 | Publication marker, initially zero, published value 0xA5 |

1. Validate the prospective transaction and bounds before writing. Write at
   the last published WAL end, handling short writes and rejecting zero progress.
   Sync WAL before writing control metadata.
2. Write the next slot body, bytes 0 through 31, leaving its marker untouched.
   Sync control. A torn body with a zero marker has no authority.
3. Write only that slot's marker and sync control again. Only then publish the
   transaction to readers and permit a commit acknowledgment. Never acknowledge
   an abort as committed. Fence the entire writer on any failed or uncertain
   write or sync until all files reopen and validate.

A crash before marker write leaves the previous boundary in force. During the
marker write or its sync either boundary is possible. A visible new marker
always refers to an already synced body and WAL. After success, even a crash
before the reply must retain the new boundary. These extra barriers simplify
the first proof and must be included in any later performance comparison.

## Reopen and replay

Require a contiguous run of published markers, then only zero markers. Reject
unknown markers, holes, nonzero reserved bytes and invalid published slots.
Only the first unused body can have staged bytes. Verify all published
generations, increasing ends, increasing transaction IDs and terminal LSNs,
checksums and exact WAL correspondence. Each slot must add exactly one
complete transaction. Check the records between adjacent ends, including aborts.
Never fall back to an older generation on a bad published slot.

Pass the last verified end (zero for a fresh file) to the
[scanner](../../src/storage/wal_scan.md). Reject any required-prefix error.
The scanner alone cannot certify this end. Unpublished WAL suffix bytes are
ignored only under the protocol above. On retry, overwrite from the certified
end and rewrite the entire next body before publishing. Never append at a stale
physical EOF. Do not truncate files in this experiment.

Validate committed images with the [page codec](../../src/storage/page_codec.md)
before applying any redo. Require the exact page ID and image LSN, page 0 for
the catalog, and pages 1 through 15 for heaps. Rebuild the latest committed
version of each page from retained WAL. Treat the data file as a derived copy.
A restart during redo repeats validation and repair from the same boundary.
Sync repaired data before admitting sessions. Reject ambiguous identity or
content conflicts. An aborted image must never become visible.

## Evidence required before changing the milestone

Exercise pre-write, short write, no progress, EIO, ENOSPC, partial persistence,
failed sync with complete persistence, lost reply, abort, and repeated crashes
during replay. Compare committed effects with an independent acknowledgment
ledger. Check that unpublished bytes cannot authorize a transaction even if
they form a complete valid record. Include a shorter retry over a longer stale
suffix, corruption of published metadata, a missing WAL prefix, and exhaustion
without counter wrap. Keep this gate separate from real OS crash and directory
sync tests. No production recovery policy is selected here.
