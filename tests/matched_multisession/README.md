# Matched multi-session response comparator

`comparator.py` compares one reference workload with one candidate workload
after a driver has run the same five multi-session schedules on both sides.
It consumes responses only. It does not start a server, run SQL, observe locks,
or decide when a blocked operation may be released.

## API

The caller supplies 47 `WorkloadResponse(operation, session, sql, capture)`
values for each side, in the fixed order below. The comparator checks the
operation ID, session name, and exact SQL text. `capture` is the response
object already recorded by `tests/pg_multisession/check.py`: command tag, descriptor, ordered
rows, error, notices, protocol message kinds and ReadyForQuery status, plus the
lowercase hex for every raw backend frame. A driver should label each result
at the point it associates the response with its scheduled operation.

```python
from comparator import WorkloadResponse, compare_paired_workloads

reference = [WorkloadResponse(operation_id, session, sql, response_capture), ...]
candidate = [WorkloadResponse(operation_id, session, sql, response_capture), ...]
report = compare_paired_workloads(reference, candidate)
print(report.schedule_count, report.operation_count)
```

Required operations, in order:

1. `disjoint`: A begin/update row 1, B begin/update row 2/commit, verification
   while A remains open, A rollback, final verification.
2. `rc_commit_recheck`: A begin/update, B begin, A commit, B predicate recheck
   (`UPDATE 0`), B commit, final verification.
3. `rc_rollback_recheck`: A begin/update, B begin, A rollback, B predicate
   recheck (`UPDATE 1`), B commit, final verification.
4. `no_dirty_reads`: the complete pre-commit read, holder commit, post-commit
   read, B commit, and final verification for both explicit `READ UNCOMMITTED`
   and `READ COMMITTED` variants.
5. `repeatable_read_conflict`: A's initial read, B's update and commit, A's
   retained-snapshot read, the `40001` conflict, rollback, and final
   verification.

The function rejects missing, extra, or reordered operation IDs on either
side. It checks each side independently against the fixed tags, row values,
descriptor fields, ordered protocol messages, exact error fields including
SQLSTATE and message, notices, and transaction status. It then compares each
pair of normalized responses. The raw captures supplied by callers are never
modified.

The driver must establish schedule barriers and verify lock blocking before
passing the workload. Observer polling used only to establish a lock wait is
not one of the 47 workload responses and is not accepted as a substitute for
any named operation or verification read.

## Normalization

Only two differences are normalized:

* The table OID for `bloodpg_multisession.items` may differ between the
  reference and candidate. Only the explicitly mapped RowDescription fields
  in item-reading operations are rewritten for comparison. Each side must use
  one stable user relation OID of at least 16384 across all mapped fields and
  operations. Attribute numbers, names, types, sizes, typmods, and formats
  remain exact.
* PostgreSQL build-source ErrorResponse and NoticeResponse fields `F`, `L`, and
  `R` are omitted from the normalized comparison. Their original bytes remain
  present in each supplied capture. Every other diagnostic field and byte
  remains exact.

No other descriptor field, message, row, tag, status, notice, error field, or
frame is discarded. Unknown differences fail the comparison.

## Local checks

Run the standalone synthetic mutation tests:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/matched_multisession -p 'test_*.py' -v
```

The tests build protocol frames in memory from the fixed contract. They cover
valid OID and PostgreSQL source-field normalization, both-side outcome checks,
missing and reordered operations, RU/RC visibility, both RC rechecks, the RR
snapshot and error, descriptor and row drift, message order, status, notices,
and malformed or inconsistent capture data. Synthetic test frames are not
live PostgreSQL evidence.

For live reference evidence, use a trace already captured by the
PostgreSQL 18.6 private Unix-socket harness in
[`../pg_multisession/README.md`](../pg_multisession/README.md). The existing
trace records raw frames and parsed responses but has no comparator operation
IDs. A trace adapter must attach the matching fixed operation ID to each
response using the harness's schedule order, then pass the records through
this API. The committed tests do not depend on a `/tmp` path or start a
PostgreSQL server.

Run the uncached repository checks without starting a new PostgreSQL server:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN= scripts/check
```

## Provenance and limits

PostgreSQL source release 18.6 is the behavior authority and is distributed
under the PostgreSQL License. The parser is the existing repository-local
`tests/oracle/check`; this work adds no PostgreSQL implementation, borrowed
fixtures, third-party packages, production endpoints, or secrets. The
multi-session reference harness uses Python standard-library protocol 3.0 on
a private Unix socket and preserves the response frames in its trace.

This comparator validates paired response captures against these five fixed
schedule outcomes. It does not prove that either driver established actual
concurrency, a blocker relationship, or a lock wait. It does not run a
BloodPG driver, create a candidate trace, test additional interleavings,
uniqueness, deadlocks, cancellation, crash recovery, durability, or performance.

## Recorded validation

On 2026-12-31, the focused comparator suite passed 13 tests. The existing
multi-session offline suite passed 19 tests. The supplied private PostgreSQL
18.6 trace at `/tmp/bloodpg-multisession-1qxnh6ho/trace.jsonl` was adapted to
the 47 named operation IDs and passed the fixed schedule expectations with
relation OID 16385. The same trace was supplied as both comparison inputs;
this validates the reference capture and mapping only, with no candidate
output or BloodPG concurrency claim.

The uncached repository check passed with 314/314 Blood checks and the
repository's offline oracle, multi-session, Linux/process, and 31 benchmark
contract checks. `PG_BIN=` kept this run offline and did not start a new
PostgreSQL server. Exact commands:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/matched_multisession -p 'test_*.py' -v
PG_BIN= PYTHONDONTWRITEBYTECODE=1 python3 tests/pg_multisession/check.py --offline
BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 PG_BIN= scripts/check
```

The temporary trace is local evidence only. No committed test reads it. A
future driver remains responsible for creating both labeled response lists and
proving the interleavings before calling this response comparator.
