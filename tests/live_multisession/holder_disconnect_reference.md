# PostgreSQL holder-disconnect reference adapter

This test-only adapter validates the separate PostgreSQL 18.6
holder-disconnect trace. **A is the disconnected holder; B remains connected
as the waiter; O is the observer.** The adapter preserves the actual SQL
responses and raw PostgreSQL backend frames from the trace. It does not run a
BloodPG candidate or claim candidate concurrency.

`extract_holder_disconnect_reference(Path, expected_method)` accepts a trace
and the expected teardown method (`terminate` or `socket-close`). It returns a
`HolderDisconnectReference` with the PostgreSQL version, named backend PIDs,
all paired query responses, the fixture resets, both wait samples and every
poll retry, disconnect intent and completion, all holder-disappearance polls,
the precommit baseline, B's commit, final rows, and cleanup events. Malformed,
missing, duplicate, reordered, or unsupported evidence raises
`HolderDisconnectReferenceError`. The CLI prints the preserved evidence as
JSON.

## Manual checks

Run the offline mutation controls. They also accept both retained traces when
those files are available:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_holder_disconnect_reference.py' -v
```

Validate an existing trace without starting PostgreSQL:

```sh
PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/live_multisession/holder_disconnect_reference.py \
  --trace /path/to/trace.jsonl --expected-method terminate
```

Run both private PostgreSQL 18.6 methods and extract each fresh trace. Each
`--evidence-dir` path must not exist before the harness starts; the parent
directory may exist. The harness retains the stopped private cluster, log,
manifest, summary, and trace for review:

```sh
evidence_parent=$(mktemp -d)
for method in terminate socket-close; do
  evidence_dir="$evidence_parent/$method"
  PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 \
    python3 tests/pg_multisession/check.py \
    --holder-disconnect "$method" --evidence-dir "$evidence_dir"
  PYTHONDONTWRITEBYTECODE=1 \
    python3 tests/live_multisession/holder_disconnect_reference.py \
    --trace "$evidence_dir/trace.jsonl" --expected-method "$method"
done
```

The focused unittest also runs both live modes when `PG_BIN` is set:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 \
  python3 -m unittest discover \
  -s tests/live_multisession -p 'test_holder_disconnect_reference.py' -v
```

## Evidence contract

The adapter checks the exact PostgreSQL 18.6 version, distinct O/A/B PIDs,
the fixed two-row fixture, setup query order, text-ordered PID identity rows,
and the two row reset responses. It checks every query capture against its raw
backend frames. The `blocker_verified`, `holder_backend_absent`, precommit
baseline, and final-row event envelopes must also exactly match their paired
query responses.

The two named lock samples must occur in order before A's disconnect intent.
Every observer activity poll is retained. A preliminary poll can show B idle
on the preceding query, B active on the exact waiter SQL with no reported
blocker, or B active on that SQL with both wait fields empty and direct
blockers exactly `{A_pid}`. The last state is queue-visible only and cannot
count as a lock proof. Each named sample must end with B active on the exact
waiter SQL, `wait_event_type = Lock`, `wait_event = transactionid`, and direct
blockers exactly `{A_pid}`. The negative-control sample must still show A
connected and B blocked.

## Preliminary PostgreSQL observation

PostgreSQL 18.6 can expose this transitional observation because the lock
manager and activity wait-event state become visible through separate paths.
In the provisioned 18.6 source, `JoinWaitQueue` in
`src/backend/storage/lmgr/proc.c` sets `PGPROC.waitLock` before `ProcSleep`
calls `WaitLatch` with `PG_WAIT_LOCK`. `GetSingleProcBlockerStatusData` in
`src/backend/storage/lmgr/lock.c` reads `waitLock`, and
`pg_blocking_pids` in `src/backend/utils/adt/lockfuncs.c` reports blockers from
that lock-manager snapshot. An observer can therefore see A as B's direct
blocker while `pg_stat_activity` still has empty wait fields.

The retained terminate trace has this shape at observer completion sequences
38, 40, and 43: the first row is active on B's exact UPDATE with empty wait
fields and blocker `{A_pid}`; the next two rows report `Lock/transactionid`
with the same exact direct blocker. The adapter accepts only the first row as
a preliminary retry and requires both later rows to complete the two named
proofs. PostgreSQL source remains the behavior authority under the license
recorded in [ADR 0001](../../docs/adr/0001-foundations.md); no source code is
copied into this adapter.

The repair is limited to this reference adapter. It retains the queue-visible
row in its existing poll sequence, but only the two later strict samples can
produce the named blocker proofs.

The intent must name holder A, its last observed `ReadyForQuery` status `T`,
the selected method, the matching Terminate expectation, and the harness
timeout. Completion must name the same holder and method and record the
expected socket close and Terminate frame behavior. B's `UPDATE 1` response
must follow the intent. It may complete while teardown is finishing or while
O polls for A's backend disappearance. Every exact-PID disappearance retry is
retained; the last query must return no row before the disappearance event.

Before B commits, O must query the committed baseline `(1,10),(2,200)`. After
B's `COMMIT`/`I`, O must read exactly `(1,20),(2,200)`. The adapter requires
the corresponding event envelopes to match those query captures. Startup,
the two-second disconnect action, the six-second backend disappearance wait,
observer polls, and private server cleanup are bounded by the PostgreSQL
harness deadlines.

## Provenance and limits

The behavior authority is PostgreSQL source release 18.6 under the PostgreSQL
License, as recorded in [ADR 0001](../../docs/adr/0001-foundations.md). The
adapter reuses this repository's `reference_trace.py` query pairer, setup
validation, and raw response parser contract, plus the private Unix-socket
harness in `tests/pg_multisession/check.py`. It uses Python standard-library
tooling and does not import PostgreSQL implementation code, pgrust code,
third-party fixtures, or generated translations.

These traces establish PostgreSQL reference behavior only. They do not prove
BloodPG waiter wakeup, predicate recheck, disconnect handling, publication,
recovery, or durability. The observer sees externally visible SQL state and
waits; the trace does not expose an internal predicate-recheck event. The
Terminate case is orderly frontend shutdown. The socket-close case closes the
private Unix stream without a Terminate frame. Neither case is a CancelRequest
or a disconnect during WAL publication.

## Recorded validation

On 2027-01-01, the offline focused suite passed 11 mutation tests; its live
case skipped without `PG_BIN`. With `PG_BIN=/tmp/bpg-ref/pg/bin`, the same
focused suite passed all 12 tests and exercised both fresh PostgreSQL 18.6
methods. Terminate produced 23 query pairs in that run; socket-close produced
22. Evidence remains at `/tmp/bloodpg-ms-disconnect-extract-terminate-bnuf_phj`
and `/tmp/bloodpg-ms-disconnect-extract-socket-close-lcmrb0ff`.

Both previously retained traces also extracted successfully. Each contains 59
events and 22 query pairs, with the two one-poll wait samples, one empty
backend-disappearance poll, precommit rows `(1,10),(2,200)`, and final rows
`(1,20),(2,200)`. The traces are
`/tmp/bloodpg-ms-disconnect-terminate-x6aln_5k/trace.jsonl` and
`/tmp/bloodpg-ms-disconnect-socket-close-wfanee94/trace.jsonl`.

The requested full local check completed successfully:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin BLOOD="$HOME/.blood/blood" scripts/check
```

That repository-wide run includes other BloodPG and PostgreSQL checks. It is
not a candidate comparison for these holder-disconnect traces. No performance
trial was run.

For the preliminary-poll repair on 2027-01-01, the offline focused suite
passed 15 tests, including wrong and extra blocker, waiter, query, missing
final Lock, and non-`transactionid` controls. With
`PG_BIN=/tmp/bpg-ref/pg/bin`, the focused suite passed all 16 tests and ran
both fresh methods. Terminate produced 22 query pairs at
`/tmp/bloodpg-ms-disconnect-extract-terminate-wxjsucv4/trace.jsonl`; socket
close produced 23 at
`/tmp/bloodpg-ms-disconnect-extract-socket-close-kb5qc53r/trace.jsonl`.

The uncached command below also exited zero. Its `tests/live_multisession`
suite passed 194 tests and produced fresh holder traces with 22 terminate
query pairs and 24 socket-close pairs. The full log is
`/tmp/bloodpg-check-holder-preliminary.TkPU1D.log`; the traces are
`/tmp/bloodpg-ms-disconnect-extract-terminate-mzk16bpk/trace.jsonl` and
`/tmp/bloodpg-ms-disconnect-extract-socket-close-g5vu7h90/trace.jsonl`.

```sh
PG_BIN=/tmp/bpg-ref/pg/bin BLOOD="$HOME/.blood/blood" \
  BLOOD_NO_VERDICT_CACHE=1 scripts/check
```
