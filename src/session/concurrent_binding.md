# Concurrent SQL binding

## Scope

`concurrent_binding.blood` is a pure binding layer for the bounded AST from
`sql.parse_concurrent_statement` and the fixed two-int4
`row_scheduler.Scheduler`. It has no connection state, SQL execution loop,
wire encoding, socket, storage publication, or scheduler changes. Plans carry
the arguments for one scheduler call; the later shared session adapter owns
the session handle and transition state.

The caller configures one schema name and one
`storage.int4_catalog.Relation`. `Binding.new` asks `Scheduler.new` to validate
the relation descriptor and retains the descriptor returned by that
scheduler's sole catalog. It also checks the configured schema and descriptor
names against the bounded SQL identifier rules, storing the schema in the
parser's folded form for unquoted identifiers. An explicitly qualified AST
must name the configured schema. An unqualified relation name resolves only
within this one-relation binding.

## API

```text
Binding.new(schema, relation, book_id, history_capacity, lock_limits)
    -> Result<Binding, Error>
Binding.seed(binding, rows) -> Result<SeededBinding, Error>
bind_statement(seeded, ConcurrentStatement) -> Result<Plan, Error>
Binding.schema(binding) -> str
SeededBinding.scheduler(seeded) -> Scheduler
SeededBinding.relation(seeded) -> Relation
SeededBinding.row_id_for_key(seeded, key) -> Option<RowId>
admit_no_match(move scheduler, session, missing_key_plan) -> NoMatchTransition
project_sorted_scan(seeded, projection, one_scan_result)
    -> Result<Vec<ProjectedValues>, Error>
```

`SeededBinding` keeps its key mapping private. The caller can read one mapping
entry or retrieve a scheduler value for a later immutable transition, but
cannot mutate the catalog through this API.

The first-column seed key must be distinct. `Binding.seed` checks duplicates
before it calls `Scheduler.seed`, so a rejected duplicate fixture cannot make
a partial scheduler transition. After a successful seed, it pairs each
fixture key with the `RowId` at the same insertion index in the exact vector
returned by `Scheduler.seed`. The map is populated once in that order and is
never changed. SQL keys, fixture ordinals, and heap positions are not used to
construct row identities.

## Plans and supported shapes

| `Plan` | Scheduler operation | Accepted SQL shape |
|---|---|---|
| `ReadOne` | one `Scheduler.read` | One configured column, with `WHERE` equality on the configured first/key column |
| `ScanOrderedTwo` | one `Scheduler.scan`, then `project_sorted_scan` on that result | Both configured columns, no predicate, `ORDER BY` the first/key column |
| `UpdateOne` | one `Scheduler.update_where` | Assign the second/value column; require first/key equality and allow one second/value equality |
| `ReadNoMatch` | one `Scheduler.scan` through `admit_no_match`; then return a typed empty result | A supported one-column key read whose key was absent from the immutable seed mapping and current scan |
| `UpdateNoMatch` | one `Scheduler.scan` through `admit_no_match`; then return an update count of zero | A supported value update whose key was absent from the immutable seed mapping and current scan |

The two equality predicates of an update can appear in either order. The
binder resolves them by descriptor column name, rejects repeated predicates,
and rejects an update of the first/key column. It never scans before an
update. `UpdateOne` contains a stable scheduler `RowId`, scheduler predicate,
and second-column assignment, so the session adapter can make the one
`update_where` call and handle a returned wait through scheduler APIs.

The two-column scan projection can return the descriptor fields in either
SQL projection order. `project_sorted_scan` consumes only the result of that
single scan; it does not read or scan the scheduler. It validates each row's
relation OID and verifies that the row's immutable first-column key maps to
the exact visible `RowId`. It then sorts by signed SQL key, independently of
the scheduler's `RowId` allocation order. If a scan contains an unknown key,
wrong relation, or key-to-identity mismatch, projection returns a typed error
instead of dropping or reassigning the row. This is the explicit missing-key
policy for later one-snapshot execution.

A missing key still represents a SQL statement. The adapter passes its
`ReadNoMatch` or `UpdateNoMatch` plan to `admit_no_match` with the current
scheduler and session handle. That helper performs exactly one
`Scheduler.scan`, returns the replacement scheduler and events, and propagates
scan errors. Both public plan variants carry the queried first-column key.
The helper checks that key against the rows from this same scan before
returning the typed empty-read or zero-update outcome. If a forged or
cross-fixture plan names a key present in the current scheduler snapshot, it
returns `NoMatchKeyPresent` instead of false success. The caller must thread
the replacement scheduler even when the result is an error. The scan admits
the statement and captures a Repeatable Read snapshot when this is the
transaction's first statement. Failed or fenced sessions receive the
scheduler error instead of a no-match result. No `update_where` call or
second snapshot is made.

The binder rejects transaction-control statements, other relations or
schemas, unknown columns, non-key one-column predicates, two-column scans
without `ORDER BY` the key, filtered two-column scans, other ordering,
duplicate update predicates, missing update key predicates, key mutation,
and all other AST shapes. It does not infer a key constraint from a schema or
from an ordinal.

## Invariants and limits

- The scheduler owns the one validated relation catalog. This module stores
  only the configured schema, that scheduler value, and the private seed map.
- The key map is immutable after seeding. A later API for insert, delete, or
  key updates would need a separate reviewed mapping lifecycle.
- Configured schema names are limited to the catalog's 63-byte identifier
  bound and surrounding whitespace is rejected before parser normalization;
  ASCII case folding still follows the SQL parser. Seed size is checked
  against the scheduler's 64-row cap before the duplicate-key scan; projection
  input is capped at the immutable mapping size before sorting.
- Read and update plans resolve keys directly to scheduler-issued row IDs.
  The scan helper validates no-match keys against the same current scan result
  and uses one provided scheduler transition.
- The scheduler still owns transaction snapshots, row versions, wait queues,
  predicates, and publication fencing. This binder does not claim PostgreSQL
  execution or multi-connection behavior.
- Only a fixed two-int4 relation and a bounded seed are supported. The
  binding layer does not define indexes, uniqueness constraints, DDL, inserts,
  deletes, or catalog changes. Duplicate first-column keys are refused for
  this keyed fixture even though the general heap and scheduler can represent
  duplicate row values.

## Focused checks

Use the pinned Blood 0.0.26 toolchain from the repository root:

```sh
BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood test src/session/concurrent_binding_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood test --release src/session/concurrent_binding_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood check
/home/ashutosh/.blood/blood map --in src/session/concurrent_binding.blood --sig --all
BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 scripts/check
git diff --check
```

The focused tests cover the PostgreSQL multisession workload's two-column
ordered scan, one-column key read, single-key update, conditional update,
reversed predicate order, duplicate seed rejection and retry, extreme signed
keys, insertion-order identity pairing, sorting independent of scheduler ID
order, bad schema/relation/column names, unsupported shapes, missing-key
plans, duplicate and missing scan identities, legitimate empty fixtures,
scan identity failures, and missing-key statement admission under Repeatable
Read across a concurrent commit. Cross-fixture missing-key plans for both
reads and updates are rejected when their key exists in the current scheduler
snapshot, and the error path retains its admitted Repeatable Read snapshot.
The admission checks also cover failed and fenced scheduler states.

## Provenance

This is original BloodPG code using Blood 0.0.26 `Map`, `Vec`, `Option`, and
`Result`, the merged `sql.ConcurrentStatement` AST, the merged
`int4_catalog.Relation`, and public `row_scheduler.Scheduler` calls. Standard
library signatures were checked with `blood guide std`; scheduler and
descriptor signatures were checked with `blood map --sig`. The accepted SQL
shapes and test strings follow the local `tests/pg_multisession/check.py`
reference workload. PostgreSQL 18.6 remains the behavior reference; these
focused Blood tests do not run that live SQL or establish BloodPG concurrency.
No pgrust source, fixtures, translations, external services, production data,
or secrets are used.

## Local results

On 2026-12-31 with Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`),
the focused suite passed 12/12 tests in normal mode and 12/12 in release
mode. `BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood check`,
`/home/ashutosh/.blood/blood map --in src/session/concurrent_binding.blood
--sig --all`, `BLOOD=/home/ashutosh/.blood/blood
BLOOD_NO_VERDICT_CACHE=1 scripts/check`, and `git diff --check` passed. The
uncached full check passed 326 Blood tests, 12 oracle fixtures, 3 extended
exchanges, 20 transaction response checks, 44 protocol regressions, 19
multisession offline checks, 11 offline Blood client regressions, local
Linux/process checks, and 31 benchmark contract tests. `PG_BIN` was unset, so
live PostgreSQL 18.6 schedules were not run. The focused scan and admission
regressions use the merged in-memory scheduler; they do not establish
multi-connection BloodPG execution.
