# Matched multi-session response comparator

`comparator.py` compares one reference workload with one candidate workload
after a driver has run the same five multi-session schedules on both sides.
It consumes responses only. It does not start a server, run SQL, observe locks,
or decide when a blocked operation may be released.

## API

The caller supplies 47 `WorkloadResponse` values for each side, in the fixed
order below. Each value carries the operation ID, logical role, physical
session identity, dispatch and completion sequence numbers, exact SQL, and
the response `capture`. `capture` is the object recorded by
`tests/pg_multisession/check.py`: command tag, descriptor, ordered rows, error,
notices, protocol message kinds and ReadyForQuery status, plus the lowercase
hex for every raw backend frame.

```python
from comparator import WorkloadResponse, compare_paired_workloads

reference = [
    WorkloadResponse(
        operation=operation_id,
        role=logical_role,
        session=physical_session,
        dispatch_sequence=query_sent_sequence,
        completion_sequence=query_result_sequence,
        sql=sql,
        capture=response_capture,
    ),
    ...,
]
candidate = [WorkloadResponse(...), ...]
report = compare_paired_workloads(reference, candidate)
print(report.schedule_count, report.operation_count)
```

Assign the operation ID and logical role when dispatching the SQL. Keep the
append-only trace in actual event-sequence order and retain its dispatch and
completion sequence numbers in each record. Build the comparator input in the
declared operation order from those dispatch-time IDs. Do not sort the input
by response completion time: the release response and the waiting B recheck
can arrive in either order across physical connections. The comparator accepts
that chronology while still rejecting any reordered operation IDs. Sequence
numbers must be positive, unique, and show that each completion followed its
dispatch. For every physical session on both sides, the next scheduled
dispatch must also occur strictly after that session's previous response
completion. This catches reversed or overlapping requests on one connection,
including the candidate B connection used by mapped observer reads. Sequences
need not increase across the operation list when separate sessions are
involved.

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

Across physical sessions, each ordinary operation must complete before the
next operation dispatches. The two RC recheck groups are the fixed exception:
B dispatches its predicate recheck after B's begin and before A's release;
both responses complete after the release dispatch and before B's commit
dispatch. This preserves the observed commit and rollback response arrival
permutations without accepting a serialized recheck. The same completion to
next-dispatch rule covers the disjoint verification before A's rollback, both
dirty-read variants, the RR snapshot and conflict, and every schedule boundary.

The driver must establish schedule barriers and separately verify actual lock
blocking and waiter wake/recheck before passing the workload. Sequence numbers
prove event order only; they do not prove a blocker relationship, a lock wait,
or a wake. Observer polling used only to establish a lock wait is not one of
the 47 workload responses and is not accepted as a substitute for any named
operation or verification read.

The logical role and physical session remain separate. PostgreSQL uses
physical O for the seven `verify_*` reads. The two-client candidate has no O
connection, so only those fixed verification operations map logical role O to
physical B. In every such `WorkloadResponse`, keep `role="O"` and
`session="B"`; do not relabel the physical connection as O. The comparator
requires the exact operation ID and SQL, permits that mapping only for the
seven named reads, and checks from B's preceding ReadyForQuery response that
B is idle (`I`). All ordinary B operations still require `role="B"` and
`session="B"`. A, B, and O are the fixed physical identity labels in this
contract; arbitrary per-operation session substitutions fail. The mapped
operation IDs are `disjoint.verify_during_a`, `disjoint.verify_final`,
`rc_commit_recheck.verify_final`, `rc_rollback_recheck.verify_final`,
`no_dirty_reads.no_dirty_ru_verify_final`,
`no_dirty_reads.no_dirty_rc_verify_final`, and
`repeatable_read_conflict.verify_final`. The driver must include every
scheduled SQL result and must not run or hide an extra B query between a
verified B-idle response and one of these reads.

## Normalization

Only two differences are normalized:

* The table OID for `bloodpg_multisession.items` may differ between the
  reference and candidate. Only the explicitly mapped RowDescription fields
  in item-reading operations are rewritten for comparison. Each side must use
  one stable user relation OID of at least 16384 across all mapped fields and
  operations. Attribute numbers, names, types, sizes, typmods, and formats
  remain exact.
* PostgreSQL build-source ErrorResponse and NoticeResponse fields `F`, `L`, and
  `R` are omitted from the reference side's normalized comparison in both the
  parsed fields and raw diagnostic frames. The original reference bytes remain
  in the caller's capture. The candidate side keeps all diagnostic fields and
  bytes exact: any candidate `F`, `L`, or `R` field is unexpected and fails,
  even when its value matches the reference. The pinned BloodPG `40001`
  response omits these PostgreSQL source fields. Every other diagnostic field
  and byte remains exact.

No other descriptor field, message, row, tag, status, notice, error field, or
frame is discarded. Unknown differences fail the comparison.

## Local checks

Run the standalone synthetic mutation tests:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/matched_multisession -p 'test_*.py' -v
```

The tests build protocol frames in memory from the fixed contract. They cover
valid OID normalization, references with and without PostgreSQL source fields,
candidate source-field rejection independently and together, both-side outcome
checks, missing and reordered operations, same-session chronology, the two permitted
RC recheck interleavings, rejection of serialized and premature rechecks,
disjoint/dirty-read/RR/schedule-boundary ordering, RU/RC visibility, the RR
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

On 2026-12-31, the focused comparator suite passed 22 tests. The existing
multi-session offline suite passed 19 tests. Both supplied private PostgreSQL
18.6 traces were mapped by pairing each `query_sent` with its `query_result`
within the same physical session, matching exact SQL, and collecting the
records by the fixed operation-ID order. This avoids inferring operation order
from cross-session response arrival order. Both reference-only traces passed
all 47 fixed schedule outcomes, per-session dispatch chronology, and fixed
cross-session barrier checks with mapped relation OID 16385. In the commit
recheck, both traces recorded A's COMMIT response at sequence 63 and B's
`UPDATE 0` at 64. In the rollback recheck, `/tmp/bloodpg-multisession-si_7xx11/trace.jsonl`
recorded A's ROLLBACK at 84 then B's `UPDATE 1` at 85; the
`/tmp/bloodpg-multisession-4dl144y_/trace.jsonl` trace recorded B's `UPDATE 1`
at 84 then A's ROLLBACK at 85. Both are valid because the comparator list
retains schedule order and each record carries its original completion
sequence. The traces exercise physical A, B, and O chronology on PostgreSQL;
synthetic coverage exercises the candidate's restricted O-to-idle-B mapping.
These are PostgreSQL reference captures only, with no candidate output or
BloodPG concurrency claim.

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

The temporary traces are local evidence only. No committed test reads them.
A future driver remains responsible for creating both labeled response lists
at dispatch, retaining actual chronological trace records, and proving the
interleavings before calling this response comparator.
