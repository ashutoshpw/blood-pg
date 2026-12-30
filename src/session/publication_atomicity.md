# Cross-table SQL publication atomicity

These tests exercise one explicit transaction through
`bloodpg.session.publication.Session`. The setup commits an `items` table and
one row. The transaction then updates that row, creates `created`, inserts a
row into it, and commits. The commit therefore changes the catalog page and
both heap pages as one simulated publication.

Each SQL frame is checked against its complete expected PostgreSQL wire reply:
command tag or error, row description, data rows, row count, and ReadyForQuery
status. The clean case checks COMMIT and SELECT replies before and after repair.
Failure cases make marker sync return EIO with either no marker byte or the
marker byte persisted. Both return no COMMIT reply and fence the session.

The absent-marker case interrupts repair after 4,096 and 8,192 bytes, then
finishes repair. SQL confirms that `items` still has `(7, 70)` and `created`
does not exist. Recreating `created` and inserting `(9, 91)` succeeds; after
another recovery its row description carries OID 16,385, followed by the exact
row response. This checks that the unpublished table did not occupy the next
catalog and heap allocation.

The present-marker case interrupts repair at the same two page boundaries and
then finishes it. SQL confirms the committed `items` row `(7, 80)` and the
`created` row `(9, 90)`, with three repaired pages. Thus the repair result
follows the certified marker even though the failed sync returned no COMMIT
response.

## Checks

From `src/session`:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release
```

From the repository root, run the full project gate with Blood 0.0.26 and the
local PostgreSQL 18.6 reference binaries:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

## Run evidence

On 2026-12-30, Blood 0.0.26 (`#9278c48e`, store `#33f2e756`) passed the
normal and release session commands above with 210/210 tests each. The full
`scripts/check` command passed 210 Blood tests, 44 oracle regressions, 12 live
PostgreSQL fixtures, 20 transaction queries, 3 extended exchanges, both libpq
replays, 13 transaction comparator checks, 11 Blood client regressions, and
31 benchmark contract checks. The private PostgreSQL cluster was stopped and
removed. No performance trial was run.

## Provenance and limits

The transaction, fixtures, and byte expectations are original BloodPG tests.
They use the existing publication session, catalog, heap, redo, and wire
encoder APIs. No external code, copied fixtures, generated translations, or
production data is used. The pinned Blood 0.0.26 standard library supplies the
byte and vector helpers; repository ADR 0001 names PostgreSQL 18.6 as the
behavioral authority.

This verifies the bounded one-session byte simulator and its page repair
ordering. It does not establish filesystem durability, real process-crash
behavior, concurrent transaction behavior, or SQL semantics outside the
existing two-int4 table subset. Parent review and green hosted checks are the
next integration dependency.
