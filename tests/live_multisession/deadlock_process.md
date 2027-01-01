# Fixed deadlock process integration

`deadlock_process.run_deadlock_process` validates one PostgreSQL 18.6 deadlock
trace before launching the candidate. It then runs the existing fixed deadlock
controller against three inherited private Unix sockets and the candidate's
private root. The server command is `deadlock fd_A fd_B fd_event root`.

The function accepts an explicit comparator:

```python
run_deadlock_process(
    server_path,
    trace_path,
    evidence_dir=None,
    *,
    compare_deadlock=compare_deadlock,
)
```

`compare_deadlock` receives the validated `DeadlockReference` object and the
complete `DeadlockCandidateRun`. It must return a JSON-compatible dictionary
or raise. The parameter is mandatory. The [candidate CLI](../int4/multisession_candidate_check.py)
supplies the role-aware comparator when invoked with `--deadlock`.

## Generate the separate reference

Build the private PostgreSQL 18.6 reference tools as described in
[`docs/testing.md`](../../docs/testing.md), then retain a dedicated trace:

```sh
reference_parent=$(mktemp -d)
reference_dir="$reference_parent/reference"
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/pg_multisession/check.py --deadlock \
  --evidence-dir "$reference_dir"
```

The wrapper consumes `"$reference_dir/trace.jsonl"`. It does not start
PostgreSQL. `deadlock_reference.extract_deadlock_reference` reparses the raw
response frames and checks the observer's blocker and reciprocal-cycle proof.
An invalid trace prevents candidate launch.

## Run the comparison

Build the [candidate executable](../int4/multisession_candidate.md) and set
`server` to its path. Run the following from the repository root.

```sh
python3 tests/int4/multisession_candidate_check.py --deadlock "$server" "$reference_dir/trace.jsonl"
```

To specify a new evidence directory, call the API directly.

```sh
PYTHONPATH=tests/live_multisession python3 - <<'PY'
from pathlib import Path

import deadlock_process
from deadlock_comparison import compare_deadlock

outcome = deadlock_process.run_deadlock_process(
    Path("/absolute/path/to/candidate"),
    Path("/absolute/path/to/reference/trace.jsonl"),
    Path("/absolute/path/to/new/candidate-evidence"),
    compare_deadlock=compare_deadlock,
)
if not outcome.passed:
    raise SystemExit(outcome.error or "deadlock process integration failed")
print(outcome.evidence_dir)
PY
```

The evidence path must not exist. When omitted, the function creates a new
private directory under the platform temporary directory. The caller retains
the PostgreSQL trace directory separately from the candidate evidence.

## Success gates and evidence

The function reports success only after all of these conditions hold:

1. The supplied reference trace validates before the candidate starts.
2. The #151 controller returns a complete candidate result, the server exits
   with status zero, and process-group cleanup reports no errors.
3. Standard output contains exactly one certified-end marker, and its value
   equals the controller's actual certified WAL end.
4. Two separate `reopen-deadlock root end` processes return that same end and
   leave the locked `lock`, `control`, `wal`, and `data` images byte-identical.
5. The injected comparator returns a dictionary that serializes as strict JSON.

`run.json` records the final status and each gate. `reference.json` contains
the trace hash and validated PostgreSQL summary. `candidate.json` contains the
complete controller result or any available partial timeline. Server output
is retained in `server.stdout` and `server.stderr`. `comparison.json` appears
only after the comparator returns and serializes successfully. Failure reports
retain the evidence already collected.

The existing v1 process-wrapper CLI remains unchanged. Its default five-
schedule trace validation and process command are unaffected by this API.

## Offline process controls

Run the deadlock wrapper controls with a synthetic PostgreSQL trace, scripted
server, and injected fake comparator:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_deadlock_process.py' -v
```

The existing process-wrapper controls remain separate:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_process_wrapper.py' -v
```

These tests cover launch ordering, evidence retention, process failure,
cleanup failure, marker mismatch, reopen mismatch or changed images, comparator
exceptions, and non-serializable results. They establish wrapper behavior
only. The injected comparator is a test double and supplies no live comparison
evidence.

## Limits

The candidate controller uses a fixed two-client schedule and currently
requires BloodPG to choose B as the deadlock victim. PostgreSQL may choose A or
B. The comparator must validate each engine against its own permitted branch
and branch-specific final rows rather than require identical victim selection.

This process integration covers one clean deadlock run and two clean locked
reopens. It does not cover disconnect schedules, interruption during
publication or recovery, power loss, broader SQL behavior, or performance.
The M4 concurrency milestone remains open.

## Provenance

The PostgreSQL reference comes from this repository's `tests/pg_multisession`
harness and the pinned PostgreSQL 18.6 source. Candidate protocol and event
handling reuse the repository's `deadlock_candidate.py` and
`deadlock_events.py`. Process control and file checks use Python's standard
library and repository-local helpers. The wrapper uses private temporary
directories and local socketpairs. It imports no pgrust code, fixtures, or
generated translations.
