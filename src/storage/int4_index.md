# Snapshot-scoped int4 equality index

`storage.int4_index` builds a pure in-memory equality index from one
`storage.int4_heap.Heap` value and one selected `Column`. It is a derived copy
of that heap snapshot, not mutable heap state or an index maintained across
snapshots.

## API and behavior

- `build(heap, column)` returns an `Index` with private key buckets.
- `read(index, equals)` returns every matching copied row in the same relative
  insertion order as `storage.int4_heap.read(heap, column, equals)`.
- Equal rows are retained. The API does not assert uniqueness or reject
  duplicates.
- `First` and `Second` values are read as signed `i32` values. Minimum and
  maximum values have no sentinel meaning.
- The index has no mutating operation and does not accept a later heap as a
  lookup argument. It stores row values in its buckets instead of row
  ordinals, so an old index cannot apply stale positions to a new heap.
- A caller that builds a new heap with insert, update, or delete must build a
  new index for that returned heap before using indexed results for it. An old
  index continues to represent its original copied values.

The module does not change `storage.int4_heap`, execute SQL, update transaction
state, persist index data, or claim a performance improvement.

## Bounds and complexity

Let `n` be the source heap row count and `d` the number of distinct values in
the selected column. The heap bound is `0 <= n <= 506`, and `0 <= d <= n`.

- Build reads the heap rows once. For each row it linearly checks the existing
  bucket keys, then appends the copied row to one bucket. It performs at most
  `n * d` key comparisons. The worst case is `n * (n - 1) / 2`, or 127,765
  comparisons at 506 distinct keys.
- Lookup linearly checks at most `d` bucket keys and copies the `m` matching
  rows into its result: `O(d + m)`, with `0 <= m <= n`.
- A completed index holds exactly `n` logical row copies, at most 506 bucket
  records, and one non-empty row vector for each bucket. During build,
  `int4_heap.read_all` also holds up to `n` temporary row copies, so the
  builder holds at most `2n` additional logical row values plus the bucket
  records while constructing the result, in addition to the source heap. A
  lookup result adds at most `m` logical row values.

These are logical element bounds. Vector spare capacity, allocator metadata,
and byte-level resident memory are not specified here. No benchmark or
throughput conclusion follows from the complexity bounds.

## Uniqueness and limits

This index only describes the contents of the snapshot used to build it. A
snapshot can contain duplicates, and `read` returns them all. Even if a caller
checks that one snapshot has at most one matching row, that check cannot
constrain later or concurrent inserts and updates.

Safe uniqueness enforcement would need a transactional contract that keeps
heap and index changes together, checks all current candidates, and serializes
conflicting writes before commit. Recovery would need to rebuild and validate
any derived index before it is used. Broader SQL types would also need defined
NULL and comparison semantics. None of those contracts are implemented here.

## Focused tests and local evidence

The tests compare indexed reads with independent `int4_heap.read` scans for
both columns. They cover empty and missing keys, duplicate rows and their
order, both int4 extremes, old indexes after later update/delete values are
created, an updated key joining an existing bucket, deletion compaction, and a
full 506-row heap with 506 distinct keys in one column and repeated keys in
the other.

With Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`):

```sh
"$HOME/.blood/blood" check
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test src/storage/int4_index.blood
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check
```

Results on 2026-12-31:

- `blood check` passed.
- The focused index run passed 4/4 tests.
- The full workspace run passed 226/226 tests.
- `scripts/check` passed, including offline oracle, process, recovery, socket,
  client, and benchmark contract checks. `PG_BIN` was unset, so its live
  PostgreSQL reference checks did not run. The script's final `git diff
  --check` passed.

The tests are deterministic and use no external fixture or user data. No test
failure occurred; no failure seed or artifact was produced.

## Provenance and next dependency

The index representation and tests are original BloodPG work. The module uses
the existing `storage.int4_heap` API and the pinned Blood standard `Vec` only.
No PostgreSQL or pgrust code, fixtures, or generated translations were copied;
no external or user data was used.

The next dependency is a separately reviewed transactional adapter if a later
task wants to use this index for SQL reads or writes. Such integration must
build or replace the index for the exact staged heap snapshot and must not
infer uniqueness from this standalone value.
