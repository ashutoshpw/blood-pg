# Fixed-relation scheduler foundation

`row_scheduler.blood` starts the M4 scheduler integration on top of the merged
`shared_owner`, `row_locks`, `visibility`, and `int4_catalog` modules. It owns
one fixed validated relation, one shared owner, one matching lock book, and
the stable row IDs returned by its one-time fixture seed. The `Scheduler`
value is the only public state handle. Callers cannot mutate either internal
book or replace the descriptor.

## Fixed descriptor and identity

`Scheduler.new` validates the supplied descriptor by creating a one-relation
`int4_catalog.Catalog`. The relation and its catalog lookup are read-only for
the lifetime of this value. This module has no DDL path.

`Scheduler.row_key` accepts only row IDs returned by a successful seed for
this scheduler. It checks the BookId, asks `shared_owner.Owner.lock_target`
for the fixed relation target, and converts the owner RowId to a scoped
`row_locks.RelationId`, `StableRowId`, and `RowKey`. The scheduler does not
derive row IDs from values, ordinals, or heap positions. Duplicate row values
therefore receive distinct stable IDs and lock keys.

## Initial fixture seed

`Scheduler.seed` is allowed once and accepts at most
`shared_owner.MAX_WRITE_SET` rows. It begins one owner transaction, registers
the owner-issued XID with the matching lock book, inserts every row through
`Owner.insert`, prepares and resolves a changed candidate through the owner,
then finishes the lock transaction. Empty seeding still uses and finishes one
owner transaction. The seed does not fabricate IDs or write owner internals.

The method runs the complete operation against trial owner and lock values.
Only after every owner and lock transition succeeds does it install those
values and mark the seed complete. A failed capacity check or transition
returns the original scheduler without partially installed rows, IDs, or lock
state. The returned and retained row IDs come from `Owner.insert`.

`Scheduler.observe` reports active lock transactions, live keys, queued
requests, wait edges, and seeded row count. The seed transaction is terminal
before `seed` returns, so a successful seed has zero active lock transactions,
keys, queued requests, and edges.

## Limits and scope

- One descriptor and at most 64 seed rows in one initial transaction.
- Catalog validation uses the existing 63-byte folded ASCII identifier,
  relation OID, two distinct column names, and heap-page bounds.
- Lock limits are validated by `row_locks.Book.new`: at most 16 active
  transactions, 512 live keys, and 16 queued requests.
- Owner visibility, version, and row bounds remain those of
  `shared_owner.Owner` and `visibility.Book`.
- This slice does not expose user transaction begin, read, write, commit,
  rollback, wait, cancellation, or disconnect operations. Those require the
  owner snapshot/recheck contract accepted for the next implementation slice.
- It does not execute SQL, mutate DDL, enforce uniqueness, publish WAL, perform
  file I/O, or make durability or real concurrent-connection claims.

The scheduler is original BloodPG code using Blood 0.0.26 `Vec`, `Option`, and
`Result` and the merged BloodPG owner, lock, catalog, and visibility APIs. No
PostgreSQL or pgrust code, fixtures, tests, generated translations, or external
data were copied.

## Focused checks

Run with the pinned Blood 0.0.26 toolchain:

```sh
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test src/session/row_scheduler_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release src/session/row_scheduler_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check
"$HOME/.blood/blood" map --in src/session --sig --all
git diff --check
```

The focused tests cover descriptor and limit validation, one-time fixed
relation lookup, owner-issued seed identities, distinct duplicate-valued rows,
typed scoped row-key conversion, oversized-seed failure atomicity, repeat-seed
refusal, and zero leaked lock state. They do not test scheduler waits or
isolation behavior.

## Local results

Environment: Linux x86-64, Blood 0.0.26 (`#9278c48e`, store vintage
`#33f2e756`). The focused target passed 6/6 tests in normal mode and 6/6 in
release mode. `blood check`, `blood map --in src/session --sig --all`, and
`git diff --check` all exited 0. The repository `scripts/check` and live
PostgreSQL reference schedules were not run for this foundation slice.
