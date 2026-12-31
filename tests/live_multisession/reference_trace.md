# PostgreSQL reference trace adapter

This test-only Python 3.10+ adapter turns one successful private PostgreSQL
18.6 multi-session harness trace into the 47 reference `WorkloadResponse`
values required by [`matched_multisession`](../matched_multisession/README.md).
It does not run a BloodPG candidate or claim candidate concurrency.

## Manual checks

Run the offline trace, pairing, reset-position, and blocker mutation controls:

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
comparator's canonical operation order. Response captures, including raw
backend frames, are passed through the comparator's reference-side validator.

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
wait with the exact blocker set. Any number of earlier observer polls is
accepted when they belong to the same waiter and occur before the verified
poll. A missing, extra, malformed, or misplaced workload, reset, or blocker
record fails closed.

The two RC completion orders are preserved as observed. The output list stays
in canonical operation order even when B's recheck response completes before
A's release response. Observer poll records do not become workload responses.

## Provenance and limits

The driver uses only Python standard-library modules and repository-local
helpers from `tests/pg_multisession/check.py` and
`tests/matched_multisession/comparator.py`. PostgreSQL 18.6 remains the
behavioral authority recorded in [ADR 0001](../../docs/adr/0001-foundations.md).
The adapter consumes private Unix-socket harness evidence; it does not open a
listener, use TCP, or read PostgreSQL BackendKeyData into its trace.

This closes only reference-trace extraction. The comparator still does not
establish candidate blocker or wake behavior. Candidate dispatch and its
test-only event channel remain separate work.
