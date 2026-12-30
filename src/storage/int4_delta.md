# Certified int4 delta builder

`storage.int4_delta` converts a proposed bounded int4 catalog and heap set into
one commit transaction for `storage.wal_publish.Simulator.publish`. It reads
only caller-supplied stable control and WAL bytes. It does not write files,
publish metadata, acknowledge a client, or make a durability claim.

## Local API

```blood
storage.int4_delta.build(
    control,
    stable_wal,
    proposed_catalog,
    proposed_heaps,
) -> Result<BuildResult, Error>
```

`proposed_heaps` must contain exactly one heap per catalog descriptor, in the
same descriptor order. Each heap's relation OID must match that descriptor.
`BuildResult` is one of:

- `Unchanged`: the canonical catalog and heap payloads equal the latest
  certified logical state. It contains no transaction bytes and is returned
  before transaction ID, publication-slot, LSN, or WAL capacity checks.
- `Changed { transaction_id, first_lsn, terminal_lsn, wal_end,
  transaction_bytes }`: bytes for exactly one image transaction followed by a
  commit record. Pass `transaction_bytes` to the merged simulator publisher.
  `wal_end` is the predicted exclusive end from the certified boundary.

Errors preserve the control validator or redo planner error. Other errors
identify a dropped, altered, or reassigned existing descriptor; a missing,
extra, or mismatched proposed heap; exhausted publication, transaction ID, or
LSN space; capacity overflow; or an encoding failure.

## Validation and delta rules

The builder validates `control` against all supplied WAL bytes with
`storage.wal_control.validate`, which scans only the certified prefix and
ignores a permitted stale suffix. It passes the certified scan to
`storage.redo_plan.build` before reading the latest catalog and page payloads.
Thus committed history must satisfy the merged page, catalog, and heap rules;
aborted page images do not affect the current state, while aborted transaction
IDs and terminal LSNs remain reserved by the scanner summary.

The proposed catalog must retain every existing descriptor byte-for-byte in
descriptor order and may append descriptors. Existing drops, reorders,
descriptor changes, and relation OID or heap-page reassignment are rejected.
The proposed heap slice must match the complete catalog. Comparisons use the
canonical `int4_catalog.encode` and `int4_heap.encode` payloads, excluding page
LSNs. New relations always contribute a heap image, including a new empty
heap. Only logically changed payloads are emitted.

Changed page IDs are sorted before encoding. The builder assigns each page
image a contiguous LSN and embeds that same LSN in its page image. It then
encodes one commit at the next LSN. The next transaction ID is one above the
scanner's maximum, including aborts. ID and LSN additions are checked before
encoding; WAL capacity is checked from `certified_end`, not the physical input
length. The existing 1 MiB WAL and 251-publication limits apply.

## Tests and local evidence

The focused tests exercise the real merged simulator's `publish` and reopen
path, initial sorted page images, an unchanged proposal despite newer page
LSNs, a multi-relation append with an empty heap, a heap-only update, rejected
drop/alter/reassignment and invalid heap sets, abort ID/LSN reservation,
transaction ID exhaustion with no-op precedence, and a stale suffix that is
overwritten only from the certified end and ignored on reopen.

Executed on 2026-12-30 with Blood `0.0.26 (#9278c48e, store vintage
#33f2e756)` and PostgreSQL 18.6 (`180006`):

```sh
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --show-output --slowest 10
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release --show-output --slowest 10
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

`blood check` passed. The uncached normal and release runs each passed 195/195
Blood tests. `scripts/check` passed 195 Blood tests, 44 oracle regressions, 12
live PostgreSQL fixtures, 20 transaction queries, 3 extended exchanges, the
Blood client and socket replays, 11 Blood client peer cases, 13 transaction
comparator checks, and 31 benchmark contract checks. The disposable
PostgreSQL cluster was stopped and removed. No performance trial ran.

## Limits and provenance

This helper covers only the merged v1 control, WAL, catalog, heap, page, and
redo-plan contracts for one bounded int4 namespace. It has no SQL executor,
transaction context, filesystem access, concurrent writer coordination,
acknowledgment path, or production recovery policy. It relies on the caller to
provide the stable byte snapshots and to send changed output through the
simulator. CRC-32C detects accidental corruption only. The bounded scanner
cannot reach LSN exhaustion with a valid contiguous stream under the 1 MiB
limit, so the defensive LSN exhaustion branch is not directly testable here.
No filesystem or hardware durability result follows from these tests.

The implementation, tests, and this note are original BloodPG work. They use
only existing BloodPG modules (`wal_control`, `wal_scan`, `redo_plan`,
`page_codec`, `wal_codec`, `int4_catalog`, `int4_heap`, and `wal_publish`) and
the pinned Blood standard byte and vector APIs. The `blood guide std` and
`blood map --in src/storage --sig --all` commands were used to verify standard
signatures and the exported API. No PostgreSQL or pgrust code, fixtures,
translations, external data, or other worktree content was copied. Project
licensing remains an owner decision under ADR 0001.
