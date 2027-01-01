# PostgreSQL and BloodPG deadlock comparison

`compare_deadlock(reference, candidate)` compares a strictly validated
PostgreSQL 18.6 `DeadlockReference` with a completed
`DeadlockCandidateRun`. It returns JSON-compatible evidence or raises
`DeadlockComparisonError` with the first mismatch. It accepts parsed objects;
it does not read traces, decode backend frames, create sockets, launch either
server, or depend on a process wrapper.

## Victim branches and comparison roles

PostgreSQL may choose either victim. The Blood candidate run has a fixed B
victim and A survivor. The comparator aligns each engine's results by role,
keeps the physical A/B peer on each response, and checks each final state
against the branch selected by that engine.

| PostgreSQL victim | PostgreSQL survivor | PostgreSQL final rows | Blood victim | Blood survivor | Blood final rows |
|---|---|---|---|---|---|
| A | B | `(1, 222), (2, 201)` | B | A | `(1, 11), (2, 111)` |
| B | A | `(1, 11), (2, 111)` | B | A | `(1, 11), (2, 111)` |

When PostgreSQL selects A, its rows differ from Blood's expected rows because
the surviving transaction is B on PostgreSQL and A on Blood. That difference
is allowed only after both branch-specific outcomes validate. When both select
B, the rows must match.

The role comparison covers the four initial A/B operations, both cycle-closing
updates, the victim's failed-block error, rollback and baseline read, the
survivor's commit, and the final rows. PostgreSQL's `SET LOCAL
deadlock_timeout` statements are reference harness setup and are not candidate
workload operations. The PostgreSQL final-row response belongs to observer O;
the candidate final SELECT runs on physical peer B. The returned report keeps
those identities distinct.

## Retained response projection

`DeadlockReference.response_projection` contains eleven frozen projections
copied from captures that `_validate_trace` already parsed and validated. Each
retains the operation, source peer, semantic role, SQL, command tag,
ReadyForQuery status, rows, SQLSTATE, and PostgreSQL dispatch/completion
sequence. Candidate projections are formed from its retained parsed captures.
Neither path reparses raw backend frames. `DeadlockReference.as_dict()` keeps
its existing CLI shape.

The comparator checks commands, statuses, rows and SQLSTATE by semantic role.
For A3 and B3 it also checks the actual SQL by operation, while allowing their
victim/survivor roles to differ between engines. It checks PostgreSQL's
recovery-read completion before survivor-commit dispatch from trace sequence
values, and checks the same ordering for Blood from its controller timeline.

## Wait and diagnostic evidence

The PostgreSQL cycle projection retains the sampled `Lock` / `transactionid`
wait, actual backend PIDs, SQL and reciprocal blocker PIDs. Blood's owner
stream provides `BLOCKED` edges for A3/B2 on stable row 2 and B3/A2 on stable
row 1, plus A3 wake and successful recheck and B's victim record. Those owner
identities, book IDs, xids, relation/row IDs and wait tickets are preserved in
the result. They use a separate identity domain from PostgreSQL PIDs.

The stable ErrorResponse fields are `severity`, `severity_nonlocalized`,
`sqlstate`, and `message`. The comparison checks the `40P01` deadlock and
`25P02` failed-block values in both captures. It preserves the complete
PostgreSQL and Blood error field maps and raw backend frame hex in the result.
PostgreSQL `detail`, `hint`, `where`, `file`, `line`, and `routine` are
PostgreSQL-only diagnostics. They may contain dynamic PIDs, transaction IDs or
source line numbers, so the comparator preserves them and does not compare
them with Blood fields.

The reference projection stores response order from the already paired PG
trace. The output also preserves `reference.final_rows` and the final observer
projection from O. Blood's final rows come from the candidate B capture, not
from an observer connection.

## Offline tests

Run the PostgreSQL projection and branch mutation controls:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_deadlock_reference.py' -v
```

Run the role-aware comparison and candidate mutation controls. The candidate
side uses only local socketpairs and the scripted owner fixture:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_deadlock_comparison.py' -v
```

The tests cover PostgreSQL A and B victim choices against the deterministic
Blood B branch, opposite final rows, observer/peer identity, command and status
mutations, both SQLSTATEs, wait-edge mutations, recovery ordering and rows,
final rows, JSON serialization, and dynamic diagnostic differences.

## Fresh PostgreSQL reference and repository checks

Use the pinned private PostgreSQL 18.6 binaries to create and validate a fresh
deadlock-only trace:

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

Run the complete local repository check separately:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin BLOOD="$HOME/.blood/blood" scripts/check
git diff --check
```

The offline comparator tests exercise the comparison API with validated
objects. A fresh PostgreSQL trace validates the reference extractor. Neither
test class by itself demonstrates a live BloodPG process run, process reopen,
durability, or performance.
