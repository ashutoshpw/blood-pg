# Bounded in-memory transaction session

`transaction.blood` adds an original, single-session simple-query executor over the merged
`sql.parse_statement`, `storage.int4_catalog`, and `storage.int4_heap` APIs. The engine starts
with an empty in-memory database. Each successful idle statement publishes a new committed
value. `BEGIN` copies that value into a staged catalog and heap set. Reads and writes inside
the transaction use the staged set. `COMMIT` publishes it; `ROLLBACK` drops it. A statement
error in a transaction switches the session to failed state until `ROLLBACK` or `COMMIT`
(which returns the PostgreSQL `ROLLBACK` tag) clears it.

Consumed Query text that is not valid UTF-8 also marks an active transaction failed before
returning a typed rejection. `COMMIT` and `ROLLBACK` while idle are typed rejections because
PostgreSQL emits a `WARNING` with those command tags, and this slice does not encode that notice.

The engine dispatches on the typed parsed statement. It does not match SQL strings or fixture
IDs. Relation and column names come from parsed identifiers and catalog descriptors. Int4
values come from parsed literals. Insert column order and select projection order are mapped
to the catalog's two physical columns. Heap operations preserve insertion order and duplicate
rows. Relation OIDs start at 16384 and heap page IDs start at 1 for each new private database.

`step_transaction` consumes one bounded PostgreSQL frontend frame at a time. It returns one
response stream per `Q` frame, including a `ReadyForQuery` status of `I`, `T`, or `E`. `X`
returns `Terminate` without a response. Missing relations use the existing 42P01 encoder with
the parser's one-based identifier position. Queries in an aborted transaction use the existing
25P02 encoder. Unsupported SQL, unsupported column operations, catalog/heap capacity failures,
and inconsistent internal state return a typed rejection; they never create a success tag.

## Local commands

From `src/session`:

```sh
"$HOME/.blood/blood" check
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release
```

From `tests/int4`, build the separate finite stdio entry. The existing `package.blood` entry
remains the startup probe; this build names the transaction entry explicitly:

```sh
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build int4_probe.transaction.main \
  -o /tmp/bpg-transaction-candidate
```

From the repository root, replay only the fixture's ordered SQL strings through that executable.
The Python runner frames each as a frontend `Q`, appends terminal `X`, rejects a failed process,
malformed/truncated output, and a response count other than 20, then splits actual backend
bytes at each `ReadyForQuery` and calls the existing comparator without changing it:

```sh
python3 tests/transaction/run_candidate.py /tmp/bpg-transaction-candidate
```

Run the requested uncached combined gate with the local PostgreSQL 18.6 reference build:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

## Evidence

Environment: Linux x86-64, Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`), and the
private PostgreSQL 18.6 reference binaries at `/tmp/bpg-ref/pg/bin`.

- `blood check` from `src/session` passed.
- Uncached normal and release `blood test` from `src/session` each passed all 171 tests,
  including transaction rollback, changed identifiers and values, reversed insert/projection
  columns, duplicate rows, all six system column names in both positions, idle COMMIT/ROLLBACK
  rejection, failed COMMIT rollback, malformed-query abort, and unsupported SQL rejection.
- The explicit transaction entry built successfully at `/tmp/bpg-transaction-candidate`.
- `python3 tests/transaction/run_candidate.py /tmp/bpg-transaction-candidate` passed all 20
  actual response streams, reporting 496 input bytes and mapped relation OID 16384.
- Runner guard checks rejected missing, extra, truncated, and failed-process output.
- `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check`
  passed: 171 Blood tests, 44 oracle tests, 3 extended-query exchanges, 9 libpq simple cases,
  3 libpq extended parameter cases, 12 live simple fixtures, all 20 live transaction queries,
  13 comparator tests, both existing socket/client replays, and 31 benchmark contract tests.
  The private PostgreSQL cluster was stopped and removed. No performance trial ran.

The candidate consumes the checked-in query fixture as input only. It constructs responses by
executing parsed ASTs over session state. The comparator accepts the fixture's mapped relation
OID and removes only PostgreSQL-specific ErrorResponse source fields; every other frame byte is
compared.

## Limits and dependency

This is a bounded test candidate, not a server. It has no WAL, files, restart recovery,
concurrent sessions, isolation levels, locks, savepoints, constraints, indexes, arbitrary SQL,
extended-query execution, parameter binding, or binary results. It supports the merged parser's
one statement per Query subset: BEGIN/COMMIT/ROLLBACK, two-int4 CREATE TABLE, one-row INSERT,
two-column or star SELECT FROM, int4 literal SELECT, single-column equality UPDATE, and
single-column equality DELETE. A 15-relation catalog and the merged heap's page capacity bound
storage. CREATE TABLE rejects `ctid`, `xmin`, `cmin`, `xmax`, `cmax`, and `tableoid` as user
columns; `oid` remains valid. Idle COMMIT/ROLLBACK and unsupported operations return typed
failures rather than a PostgreSQL parity claim.

The behavioral target is the project's PostgreSQL 18.6 transaction capture and its unchanged
offline parser/comparator. The transaction state machine and test adapter are original BloodPG
code. The PostgreSQL source release is covered by the PostgreSQL License. No PostgreSQL or
pgrust implementation code, fixtures, tests, or generated translations were copied into this
change. No network service, production endpoint, user data, real secret, paid service, TLS, or
crypto path is involved.
The [shared check](../../scripts/check) builds this executor and runs the
[transaction comparison](../../tests/transaction/README.md#candidate-execution).
Connecting committed changes to WAL publication and recovery remains open.
