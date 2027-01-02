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

`Binding.new_with_unique_int4_waits` is a separate opt-in constructor. It
accepts one named constraint configuration, resolves its relation and column
against the scheduler's fixed descriptor, and calls
`Scheduler.new_with_unique_int4_waits` for the validated column. It does not
change the default `Binding.new` behavior.

## API

```text
Binding.new(schema, relation, book_id, history_capacity, lock_limits)
    -> Result<Binding, Error>
Binding.new_with_unique_int4_waits(schema, relation, constraint, book_id,
    history_capacity, lock_limits) -> Result<Binding, Error>
Binding.seed(binding, rows) -> Result<SeededBinding, Error>
bind_statement(seeded, ConcurrentStatement) -> Result<Plan, Error>
Binding.schema(binding) -> str
Binding.unique_int4_constraint(binding) -> Option<UniqueInt4ConstraintMetadata>
SeededBinding.scheduler(seeded) -> Scheduler
SeededBinding.relation(seeded) -> Relation
SeededBinding.row_id_for_key(seeded, key) -> Option<RowId>
SeededBinding.unique_int4_constraint(seeded) -> Option<UniqueInt4ConstraintMetadata>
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

The named configuration contains a relation name, constraint name, and column
name. Relation and column names are resolved with the same bounded unquoted
identifier parser used by the binder. The configured relation must match the
fixed catalog descriptor, and the column must exactly resolve to its first or
second descriptor column. A valid configuration is checked against the
scheduler-returned descriptor before it is retained. The immutable metadata is
available from both `Binding` and `SeededBinding` through read-only accessors;
it carries the normalized relation and constraint names plus the exact column
identity and name for a later SQL error mapper.

For example, the reference fixture uses
`bloodpg_multisession.unique_items(id, value)` and names its value constraint
`unique_items_value_key`. The config only opts this in for the binding's
in-memory scheduler. It does not look up a durable constraint catalog or prove
that a PostgreSQL constraint with that name exists.

## Plans and supported shapes

| `Plan` | Scheduler operation | Accepted SQL shape |
|---|---|---|
| `ReadOne` | one `Scheduler.read` | One configured column, with `WHERE` equality on the configured first/key column |
| `ReadSecondEqual` | one `indexed_read.read_equal` call, which takes one `Scheduler.scan` | One configured column, with `WHERE` equality on the configured second/value column and no `ORDER BY` |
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
schemas, unknown columns, two-column scans without `ORDER BY` the key,
filtered two-column scans, `ORDER BY` on the second-column equality form,
duplicate update predicates, missing update key predicates, key mutation,
and all other AST shapes. First-column equality keeps the existing
`ReadOne`/`ReadNoMatch` paths. It does not infer a key constraint from a
schema or from an ordinal.

`ReadSecondEqual` stores the projected descriptor column and equality value.
The session passes the current live scheduler to `indexed_read.read_equal`
once. That helper takes one statement-visible scan, derives the bounded
heap/index from those rows, and returns all matching rows in scan order,
including duplicates. The binding does not call `read_equal` or take a second
scan. The session emits one sourced `RowDescription`, one `DataRow` for each
matching projected value, the matching `SELECT n` count, and the normal
transaction-status frame.

## Invariants and limits

- The scheduler owns the one validated relation catalog. This module stores
  only the configured schema, that scheduler value, the private seed map, and
  optional validated unique-constraint metadata.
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
- The new second-column equality plan is a scan-derived in-memory lookup over
  one scheduler statement snapshot. It does not add a persistent index or a
  durable uniqueness constraint. Duplicate projected values remain duplicate
  rows when no second-column uniqueness was explicitly configured.
- The named opt-in can select one of the two int4 descriptor columns for the
  scheduler's in-memory uniqueness and reservation-wait behavior. The supplied
  constraint name is metadata for later error mapping, not a catalog lookup.
  No catalog serialization, DDL, parser, session, or wire behavior is added.
- The scheduler still owns transaction snapshots, row versions, wait queues,
  predicates, and publication fencing. This binder does not claim PostgreSQL
  execution or multi-connection behavior.
- Only a fixed two-int4 relation and a bounded seed are supported. The
  binding layer has no persistent index or durable constraint catalog and does
  not add DDL, inserts, deletes, or catalog changes. Duplicate first-column
  seed keys remain refused for the existing key-to-`RowId` identity map even
  when the optional scheduler constraint names that column.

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
The second-column equality cases bind either configured projection, refuse
ordering explicitly, and exercise the live `Shared.step` path with zero, one,
and multiple matches, duplicate projected values, signed int4 extremes,
private updates and rollback, Read Committed refresh, and a Repeatable Read
snapshot established by an initial no-match. Exact backend bytes include the
sourced descriptor, row count, and `ReadyForQuery` status.

The named unique-wait cases validate bad constraint names, unknown configured
columns, and relation mismatch; check metadata for both `id` and `value`; keep
duplicate second values legal under `Binding.new`; reject duplicate `value`
seed rows atomically and allow a valid retry; and bind two SQL updates that
reserve the same destination. The second update returns `Waiting`, then
rechecks after the first commit is published and reports the unique violation.
These are in-memory scheduler checks, not SQLSTATE or wire mapping checks.

## Provenance

This is original BloodPG code using Blood 0.0.26 `Map`, `Vec`, `Option`, and
`Result`, the merged `sql.ConcurrentStatement` AST, the merged
`int4_catalog.Relation`, public `row_scheduler.Scheduler` calls, and the
merged `indexed_read.read_equal` helper. The unique config uses the parser's
identifier normalization and the scheduler's existing wait API. Standard
library signatures were checked with `blood guide std`; scheduler, descriptor,
and indexed-read signatures were checked with `blood map --sig`. The named
constraint fixture comes from the local `tests/pg_multisession/check.py`
workload. PostgreSQL 18.6 remains the behavior reference; these focused Blood
tests do not run that live SQL or establish live transport concurrency. No
pgrust source, fixtures, translations, external services, production data, or
secrets are used.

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

## Second-column equality extension on 2027-01-02

The bounded one-column value-equality form uses `ReadSecondEqual` and the
existing `indexed_read.read_equal` component from merged #179. Its operation
is one scan of the current scheduler snapshot followed by the index lookup;
the plan does not consult the seed key map, add uniqueness, or request SQL
ordering. The focused binding suite passed 13/13 tests and the focused shared
session suite passed 12/12 in both normal and release builds. The session
cases verify the exact wire frames and transaction snapshots through
`Shared.step`. `blood check`, the `blood map --sig` signature inventory, and
the full `scripts/check` gate also passed; the concurrent-session guide records
the command and environment.

This remains a fixed-relation, in-memory adapter test. The result does not
establish persistent-index maintenance, general SQL planning, a live socket
path, PostgreSQL comparison for this new form, or performance.

## Named unique-int4 binding on 2027-01-02

The optional `Binding.new_with_unique_int4_waits` path carries validated
constraint metadata into `SeededBinding`, without changing `Binding.new`, the
first-column seed key map, SQL plans, or the catalog payload. The scheduler
continues to own uniqueness checks, reservations, blocking, publication wake,
and predicate recheck. The focused tests use the reference fixture names
`bloodpg_multisession.unique_items(id, value)` and
`unique_items_value_key`; the module itself accepts configuration and does not
hardcode that fixture.

The next dependency is a separately scoped SQL error mapper that consumes the
seeded metadata to report a constraint name. This change does not expand
runtime SQL error mapping or wire responses.

## Local results on 2027-01-02

With Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`), the focused binding
suite passed 16/16 tests in normal and release mode. `blood check`, the
`blood map --in src/session/concurrent_binding.blood --sig --all` signature
inventory, `git diff --check`, and the uncached `scripts/check` gate passed.
The full gate ran 441 Blood tests, 12 offline oracle fixtures, 3 extended
exchanges, 20 transaction response checks, 44 protocol regressions, and the
local Linux, process, interruption, recovery, transport, and baseline checks.

`PG_BIN` was unset, so live PostgreSQL 18.6 oracle schedules were not run.
The new unique-wait tests prove behavior through the in-memory scheduler only;
they do not verify a PostgreSQL-backed relation constraint, SQLSTATE mapping,
or wire error response.
