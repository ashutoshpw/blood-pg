# PostgreSQL reference trace adapter

This test-only Python 3.10+ adapter turns one successful private PostgreSQL
18.6 multi-session harness trace into the 47 reference `WorkloadResponse`
values required by [`matched_multisession`](../matched_multisession/README.md).
It does not run a BloodPG candidate or claim candidate concurrency.

## Manual checks

Run the offline trace pairing, raw-frame, reset-position, lifecycle, and blocker
mutation controls:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_*.py' -v
```

Validate an existing trace without starting PostgreSQL:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 tests/live_multisession/reference_trace.py \
  --trace /path/to/trace.jsonl
```

Run the existing private PostgreSQL reference harness and validate its fresh
trace. `--evidence-dir` must name a path that does not exist yet; when omitted,
the command creates a private directory under `/tmp` and prints its path.

```sh
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/live_multisession/reference_trace.py --live
```

The live command requires the unmodified PostgreSQL 18.6 tools described in
[`pg_multisession`](../pg_multisession/README.md). It retains the private
cluster and trace artifacts on either outcome. A successful run adds
`reference_trace.json` with counts, backend PIDs, and the actual RC dispatch
and completion sequences. The adapter checks cleanup evidence before reporting
success.

## Trace contract

The adapter loads the comparator's private `_OPERATION_SPECS` in one local
import boundary. It does not duplicate expected SQL outcomes. It pairs each
`query_sent` with the next `query_result` for the same physical session,
requiring matching SQL and PIDs. It retains the original global trace sequence
for dispatch and completion, then assembles `WorkloadResponse` values in the
comparator's canonical operation order. Every response capture, including
setup, reset, observer, and workload queries, is decoded through the
comparator's raw-frame parser and must exactly match its parsed fields. The 47
workload responses also pass the comparator's reference-side schedule
validator.

The six calls to the PostgreSQL harness's `reset_rows()` helper remain separate
fixture records. Each is two idle `UPDATE 1` responses, row 1 followed by row
2, for 12 reset UPDATEs total. The adapter checks each reset's position between
the required schedule boundaries, and requires A, B, and O to be idle before
each reset query.

Setup queries and observer queries stay outside the 47 workload records. The
disjoint control retains its holder-open query. Each RC recheck must have a
`blocker_verified` event after B's predicate UPDATE dispatch and before A's
COMMIT or ROLLBACK dispatch. The event must name the actual A and B PIDs, exact
predicate SQL, and direct blocker `{A_pid}`. The observer query response that
precedes the event must independently show B active on that SQL in a `Lock`
wait with the exact blocker set. Earlier polls may show B active on the exact
waiter SQL with no blocker, or idle in a transaction on B's preceding query
with the expected `ClientRead` wait and no blocker. The verified poll itself
must match the waiter SQL and direct blocker exactly. A missing, extra,
malformed, or misplaced workload, reset, or blocker record fails closed.

Support `SELECT` responses are checked independently of their parsed rows.
They must have the exact `SELECT n` command tag and `T`, `D` (one per expected
row), `C`, `Z` frame sequence, finish with idle `ReadyForQuery`, and contain no
error or notice. Each query has its own expected column count, field names,
type OIDs, type lengths, typmods and formats, plus the expected row count and
non-null text values. Backend PID identities, holder-open observations and
every preliminary or verified activity poll require one row. The observer's
three-backend identity list and the initial two-row fixture check require
three and two rows respectively. Descriptor checks do not pin catalog table
OIDs or attribute numbers; those values are validated as nonnegative protocol
integers because PostgreSQL may assign different catalog identities in a
fresh private cluster.

Lifecycle evidence must show one private process starting before readiness,
all queries and blocker observations before stop, and stop verification before
the final `cleanup_complete`. Spawn, readiness, stop, and cleanup must identify
the same positive PostgreSQL process PID. The stop must report exit code zero
and no `postmaster.pid`; cleanup must report zero errors. Cleanup rollback or
error events, missing lifecycle records, or reordered startup and cleanup
events fail closed.

The two RC completion orders are preserved as observed. The output list stays
in canonical operation order even when B's recheck response completes before
A's release response. Observer poll records do not become workload responses.

## Provenance and limits

The driver uses only Python standard-library modules and repository-local
helpers from `tests/pg_multisession/check.py` and
`tests/matched_multisession/comparator.py`, including its raw-frame parser.
PostgreSQL 18.6 remains the behavioral authority recorded in
[ADR 0001](../../docs/adr/0001-foundations.md).
The adapter consumes private Unix-socket harness evidence; it does not open a
listener, use TCP, or read PostgreSQL BackendKeyData into its trace.

This closes only reference-trace extraction. The comparator still does not
establish candidate blocker or wake behavior. Candidate dispatch and its
test-only event channel remain separate work.
