# PostgreSQL unique-conflict reference adapter

This test-only adapter validates the separate PostgreSQL 18.6
`--unique-conflicts` JSONL trace. `extract_unique_conflict_reference(Path)`
reads the trace alone. It does not read the adjacent `summary.json`, run a
BloodPG candidate, or claim that BloodPG enforces uniqueness.

The returned `UniqueConflictReference` preserves all paired SQL requests and
their full parsed response captures, including PostgreSQL raw backend frame
hex and the complete diagnostic fields. `queries_for_case(operation,
holder_release)` selects the bounded query evidence for one of the four cases.
Case summaries expose the exact blocker and outcome records after checking
them against the independently paired raw query results.

## Manual checks

Run the offline mutation controls:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_unique_conflict_reference.py' -v
```

Generate a new private PostgreSQL trace and extract it without passing the
adjacent summary file:

```sh
evidence_parent=$(mktemp -d)
evidence_dir="$evidence_parent/unique-conflicts"
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/pg_multisession/check.py --unique-conflicts \
  --evidence-dir "$evidence_dir"
PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/live_multisession/unique_conflict_reference.py \
  --trace "$evidence_dir/unique-conflicts-trace.jsonl"
```

The evidence directory must not exist before the harness starts. The harness
uses the pinned PostgreSQL 18.6 binaries, private Unix sockets, and TCP
disabled. It retains the private cluster, log, manifest, summary, and trace.
The extractor receives only the trace path.

Run the repository checks with the pinned Blood 0.0.26 executable:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin BLOOD="$HOME/.blood/blood" \
  BLOOD_NO_VERDICT_CACHE=1 scripts/check
```

## Evidence contract

The extractor pairs every `query_sent` with its matching `query_result` and
decodes every raw backend frame again through the local oracle parser. The
newly parsed capture must equal the recorded capture exactly. It checks the
three distinct O/A/B backend identities against their PID queries, identity
events and observer `pg_stat_activity` cross-check. It also checks the fixed
PostgreSQL 18.6 setup, the named `unique_items_value_key` constraint, initial
rows, and a separate unconstrained control that keeps both rows with value
`99`.

Each case starts from the same exact rows `(1,10),(2,20)`. A and B use
`READ COMMITTED`. The observer must see B's exact SQL active in a
`Lock/transactionid` wait with exactly A as its direct blocker. A separate
observer response must then show A idle in an open transaction before A's
release query is dispatched. The release must be COMMIT or ROLLBACK exactly as
named by the case.

The adapter checks the response to each query against its exact SQL, command
tag, rows, ErrorResponse and ReadyForQuery status. For a committed conflict,
B must receive `23505` for `unique_items_value_key` with status `E`; B's next
SELECT must receive `25P02` / `E`, and B must recover with `ROLLBACK` / `I`.
For a rolled-back holder, B's waiting write must succeed with `INSERT 0 1` or
`UPDATE 1` / `T`, then B commits to `I`.

| Workload | A release | B result | Final committed rows |
|---|---|---|---|
| Equal-value insert | COMMIT | `23505`, failed-block `25P02`, then rollback | `(1,10),(2,20),(3,99)` |
| Equal-value insert | ROLLBACK | `INSERT 0 1`, then commit | `(1,10),(2,20),(4,99)` |
| Conflicting update | COMMIT | `23505`, failed-block `25P02`, then rollback | `(1,99),(2,20)` |
| Conflicting update | ROLLBACK | `UPDATE 1`, then commit | `(1,10),(2,99)` |

The release query must be dispatched only after blocker evidence and the open
holder sample. The holder release response and B's blocked-statement response
must both follow that dispatch, but their completion order is unconstrained.
The final observer SELECT must be dispatched after both the completed A release
and B's completed recovery rollback or commit. This does not impose an order
between A's release response and B's blocked-statement response. The exact
four-case order and all per-case outcome events are checked.

## Offline controls

The synthetic trace is built locally from encoded PostgreSQL protocol frames;
it is not copied from a retained PostgreSQL trace or a third-party fixture.
The tests reject a single startup event cleanly at both the Python API and CLI,
altered fixture rows, summary-only duplicate evidence,
changed waiter SQL, wrong blocker identity, a final blocker poll whose raw
wait event disagrees with unchanged blocker details despite the copied event
response matching that raw result, a missing open holder, release before
blocker proof, a frame/diagnostic mismatch, the wrong unique constraint, the
wrong failed-block SQLSTATE, and the wrong ReadyForQuery status. The wait-event
mutation is rebuilt from protocol frames for all four cases; preliminary
polling remains valid. The tests also move the final observer SELECT before A's
release dispatch, before B's failed-transaction rollback, and before B's commit
after a holder rollback. One synthetic commit case deliberately puts B's error
completion before A's release completion to keep the cross-session completion
order unconstrained.

## Provenance and limits

The behavior authority is PostgreSQL 18.6 under the PostgreSQL License, as
recorded in [ADR 0001](../../docs/adr/0001-foundations.md). This adapter uses
Python standard-library code, the local `reference_trace.py` pairer and raw
frame parser, and the private PostgreSQL harness in
`tests/pg_multisession/check.py`. It copies no PostgreSQL implementation
source and uses no pgrust code, borrowed fixture, generated translation,
third-party package, production endpoint, user data or real secret.

The harness uses a private disposable cluster and private Unix sockets. These
traces establish PostgreSQL reference behavior only. They do not prove a
BloodPG unique-key wait, wakeup, predicate recheck, SQL constraint or SQLSTATE
behavior, publication, recovery, durability, or performance. The next
dependent work is direct replay with two BloodPG clients after the shared
owner and SQL integration are ready.

## Recorded validation

On 2027-01-02, the offline extractor and mutation tests passed. A fresh
PostgreSQL 18.6 run passed all four commit/rollback cases, and the independent
JSONL extractor accepted the resulting 145-event trace. Evidence is retained
at `/tmp/bpg-unique-reference-nQyCxI/evidence/`, including
`unique-conflicts-trace.jsonl` and `summary.json`; the summary was not supplied
to the extractor. These are PostgreSQL reference results only.

With `PG_BIN=/tmp/bpg-ref/pg/bin`,
`BLOOD=/home/ashutosh/.blood/blood`, and
`BLOOD_NO_VERDICT_CACHE=1`, the focused suite passed all 17 tests, including a
fresh private PostgreSQL run. The requested full `scripts/check` command also
passed: Blood reported 449/449 checks, the live multi-session suite passed,
and the five PostgreSQL schedules, deadlock, both holder-disconnect methods,
and all four unique-conflict cases completed successfully. The chronology
mutation tests reject the reported early-final-SELECT trace shape. These
checks do not add BloodPG uniqueness evidence. The single-event mutation also
returns the adapter's validation error without exposing an `IndexError` or
traceback from the CLI. The wait-event mutation rejects traces where the final
raw blocker poll reports a different wait event than the blocker proof.
