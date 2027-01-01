# PostgreSQL deadlock reference adapter

This test-only adapter validates the separate PostgreSQL 18.6 `--deadlock`
trace. `extract_deadlock_reference(Path)` returns one verified victim branch,
the reciprocal wait graph, preserved PostgreSQL diagnostics and raw frames,
and the selected branch's final rows. It never consumes the adjacent summary
file as proof and never runs or evaluates a BloodPG candidate.

## Manual checks

Run the focused offline acceptance and mutation controls:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_deadlock_reference.py' -v
```

Create a fresh private PostgreSQL trace and validate its JSONL evidence:

```sh
evidence_parent=$(mktemp -d)
evidence_dir="$evidence_parent/deadlock"
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/pg_multisession/check.py --deadlock \
  --evidence-dir "$evidence_dir"
PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/live_multisession/deadlock_reference.py \
  --trace "$evidence_dir/trace.jsonl"
```

`--evidence-dir` must not exist before the harness starts. Keep the resulting
directory when reviewing the trace; the harness retains it on success and
failure. `PG_BIN` must contain the pinned, unmodified PostgreSQL 18.6 tools.

Run the repository check separately with the default five-schedule reference
path:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin BLOOD="$HOME/.blood/blood" scripts/check
```

That check still generates the existing five-schedule trace consumed by
`reference_trace.py`. The deadlock-only run above is a separate trace and does
not add operations to that path.

## Evidence contract

The extractor checks PostgreSQL version 18.6, the three distinct backend PIDs,
the fixed fixture and setup, each query's SQL and session identity, and every
query response by decoding its preserved raw backend frames again. Missing
queries, reordered proof, mismatched parsed fields, unsupported events and
summary-only claims fail closed.

After `server_ready`, the `SELECT pg_backend_pid()` query, response and
matching `backend_identity` record must occur in O, A, B order. The observer's
`pg_stat_activity` identity cross-check must follow all three identity records
and complete before fixture setup and transaction workload.
Because those queries project `pid::text`, their `ORDER BY pid` output is
checked in ascending text order; with mixed-width values, `"100"` precedes
`"99"`.

The final fixture reset must complete before A begins. A's `BEGIN`, local
deadlock timeout, and first-row UPDATE must complete in that order before B
begins the same sequence; B's first-row UPDATE must complete before A sends
its waiting UPDATE. Observer retries are allowed: every initial A-to-B blocker
poll must start after A sends that UPDATE and finish before `blocker_verified`,
and every reciprocal-cycle poll must start after B sends its cycle-closing
UPDATE and finish before `deadlock_cycle_verified`. Both deadlock UPDATE
responses must complete before the victim sends its failed-block query. The
two response completion orders may differ.

Before either deadlock result is accepted, the trace must prove both stages
from raw observer responses:

1. A's second UPDATE is active in a `Lock` wait on `transactionid`, with the
   exact direct blocker set `{B_pid}`. This proof precedes B's cycle-closing
   UPDATE dispatch.
2. One observer sample contains both exact active UPDATEs, with
   `pg_blocking_pids(A) = {B_pid}` and
   `pg_blocking_pids(B) = {A_pid}`. Both deadlock UPDATE responses follow this
   verified reciprocal cycle. Every cycle poll, including retries, must keep
   the projected PID text in ascending order.

PostgreSQL may choose either victim. The adapter accepts exactly these
complete branches:

| Victim | Required transaction results | Final committed rows |
| --- | --- | --- |
| A | A gets `40P01` / `E`; B's blocked UPDATE succeeds and B commits | `(1, 222), (2, 201)` |
| B | B gets `40P01` / `E`; A's blocked UPDATE succeeds and A commits | `(1, 11), (2, 111)` |

For the selected victim, a subsequent baseline SELECT must get `25P02` / `E`.
`ROLLBACK` must return `I`, and the same SELECT must read baseline value `10`
with `I` before the survivor's commit is dispatched. The survivor's successful
UPDATE and commit are required, followed by an observer SELECT of the exact
branch-specific final rows. The trace must then show a successful process
reap, removal of `postmaster.pid`, and cleanup with zero errors.

Victim choice is allowed to differ between independent PostgreSQL runs. A
later engine comparison should assess each run against the branch selected in
that run, including the victim error and rollback, survivor update and
publication, and corresponding final rows. It must not require both engines to
select the same victim.

## Diagnostic comparison limits

The report preserves the complete PostgreSQL `ErrorResponse` fields and raw
frame hex. Both `S` and `V` must be present and equal `ERROR` on the deadlock
and failed-block errors. For a later cross-engine comparison, the stable
fields are:

| PostgreSQL field | Blood field | Deadlock value |
| --- | --- | --- |
| `severity` (`S`) | `S` | `ERROR` |
| `severity_nonlocalized` (`V`) | `V` | `ERROR` |
| `sqlstate` (`C`) | `C` | `40P01` |
| `message` (`M`) | `M` | `deadlock detected` |

For the failed-block response, the stable comparison is `ERROR`, `ERROR`,
`25P02`, and `current transaction is aborted, commands ignored until end of
transaction block` in the same field order.

PostgreSQL `detail` (`D`), `hint` (`H`), `where` (`W`), `file` (`F`), `line`
(`L`) and `routine` (`R`) remain PostgreSQL-only diagnostics. The adapter
retains their actual values, including dynamic PIDs, transaction identifiers,
and source line numbers. They are not pinned to one cluster run, mapped to
Blood fields, or synthesized as Blood diagnostics.

## Provenance and limitations

The adapter uses Python 3.10+ standard-library modules plus the local
`reference_trace.py` pairer and parser and the PostgreSQL harness in
`tests/pg_multisession/check.py`. The oracle is a fresh PostgreSQL 18.6
cluster reached over a private Unix socket with TCP disabled. No pgrust code,
fixture or generated translation is used.

The harness trace is event evidence with raw backend frames for SQL responses,
not a full packet capture. Startup `BackendKeyData` is discarded, so the trace
does not validate cancellation-key handling or every startup protocol frame.
The observer queries prove the live PostgreSQL wait graph at their recorded
samples. They provide no BloodPG waiter, victim, wakeup or publication
evidence. This adapter establishes PostgreSQL reference evidence only.
