# PostgreSQL multi-session oracle

The default live command exercises five bounded multi-session schedules against
a fresh, private PostgreSQL 18.6 cluster. A separate deadlock-only mode records
one two-row deadlock and failed-transaction recovery case. A separate
holder-disconnect-only mode runs the same row-lock schedule with either an
explicit Terminate frame or a Unix socket close without Terminate. These two
auxiliary modes write separate traces and do not extend the five-schedule trace
consumed by the matched workload adapter. All modes use only Python 3.10+
standard-library orchestration and raw protocol 3.0 over a private Unix socket.
The TCP listener is disabled. The reference harness records PostgreSQL behavior
only and makes no BloodPG concurrency claim.

## Reproduction

Run the offline assertion and mutation controls without PostgreSQL:

```sh
PG_BIN= PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/pg_multisession -p 'test_*.py'
PYTHONDONTWRITEBYTECODE=1 python3 tests/pg_multisession/check.py --offline
```

Run the live schedules with the unmodified PostgreSQL 18.6 tools:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin \
  PYTHONDONTWRITEBYTECODE=1 python3 tests/pg_multisession/check.py --live
```

Run the independent holder-disconnect variants. Each command creates its own
private cluster and evidence directory:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/pg_multisession/check.py --holder-disconnect terminate
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/pg_multisession/check.py --holder-disconnect socket-close
```

Run the separate unique-conflict reference mode. It creates a private cluster
and a uniquely named evidence directory and writes
`unique-conflicts-trace.jsonl`, separate from the default, deadlock, and
holder-disconnect traces:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/pg_multisession/check.py --unique-conflicts
```

The harness requires `PG_BIN` to identify `postgres`, `initdb`, `pg_ctl`, and
`pg_config` reporting PostgreSQL 18.6. It filters inherited `PG*` variables,
uses a disposable `initdb` cluster with local trust authentication and rejected
host authentication, fixes UTF8/C/UTC settings, disables TCP, and uses three
named connections: holder A, waiter B, and observer O. Its socket and query
deadlines are finite. The server statement timeout is 15 seconds. The harness
starts the pinned `postgres` binary in the foreground, retains its process
handle before waiting for socket readiness, and bounds that readiness wait.
Cleanup closes sessions, signals and reaps that process, checks that
`postmaster.pid` is gone, and only then writes a success summary. It starts no
ambient cluster and makes no network connection.

Every live run creates a mode-0700 evidence directory under `/tmp` and keeps it
on both success and failure. Pass `--evidence-dir PATH` to select a new path;
the path must not already exist. The directory contains the stopped private
cluster, PostgreSQL log, `manifest.json`, `trace.jsonl`, and either
`summary.json` or `failure.json`. Each SQL response in the trace includes its
raw backend frame hex, parsed message order, command tag or ErrorResponse, and
ReadyForQuery status. Activity observations preserve the waiter PID, active SQL,
wait event, and blocker set. Startup BackendKeyData frames are discarded and
never written because they carry cancellation secrets.

## Schedules

The fixture has rows `(1, 10)` and `(2, 200)` in a private `bloodpg_multisession`
schema. The schema name avoids PostgreSQL's reserved `pg_` prefix.

1. **Disjoint-row control:** A updates row 1 and remains in its transaction. B
   updates and commits row 2 before A releases. O confirms A is still idle in a
   transaction and sees row 1's old committed value alongside B's committed
   row 2. A then rolls back and O checks both final rows. B's completion before
   A's release establishes that A did not block the disjoint update.
2. **Read Committed predicate recheck after commit:** A changes row 1 from 10 to
   11 without committing. B sends `UPDATE ... WHERE id = 1 AND value = 10`.
   Before A releases, O requires B to be active on that exact SQL, waiting on a
   `Lock`, with the exact direct blocker set `{A_pid}`. After A commits, B must
   return `UPDATE 0`; the final value is 11.
3. **Read Committed predicate recheck after rollback:** Repeat the same blocked
   update after resetting the row. A rolls back. B must return `UPDATE 1` and
   commit value 20.
4. **No dirty reads:** Exercise both explicit `READ UNCOMMITTED` and explicit
   `READ COMMITTED`. While A holds an uncommitted update, B must see the old
   committed value. After A commits, B's next statement must see the new value.
   PostgreSQL treats `READ UNCOMMITTED` as `READ COMMITTED`; this check verifies
   the observed no-dirty-read behavior at both requested levels.
5. **Repeatable Read snapshot and conflict:** A's first read fixes a snapshot at
   value 10. B commits value 11. A must continue to read 10, and A's attempted
   update must return SQLSTATE `40001`, the PostgreSQL serialization message,
   ErrorResponse followed by ReadyForQuery `E`. A rolls back to `I`; the final
   committed value is 11.

## Separate holder-disconnect reference

The `--holder-disconnect terminate` and `--holder-disconnect socket-close`
modes each start a separate private cluster and write a separate trace. They do
not extend the five-schedule trace consumed by the matched workload adapter.
Both begin with rows `(1,10),(2,200)` and run:

1. A begins Read Committed and updates row 1 to 11, receiving `BEGIN`/`T` and
   `UPDATE 1`/`T`.
2. B begins Read Committed and sends
   `UPDATE bloodpg_multisession.items SET value = 20 WHERE id = 1 AND value = 10`.
   O must take two direct activity samples showing B active on that exact SQL,
   waiting on `Lock`, with `pg_blocking_pids(B) = {A_pid}`. B must not have
   completed before teardown intent. The second sample is the live negative
   control: A is still connected and B remains blocked.
3. The trace records holder teardown intent before the action and teardown
   completion only after the requested action succeeded. `terminate` sends the
   exact frontend frame `X 00 00 00 04`; `socket-close` sends no frontend frame.
   O waits up to six seconds for A's PID to disappear from `pg_stat_activity`.
4. B must then receive `UPDATE 1`/`T`. Before B commits, O must see the baseline
   committed rows `(1,10),(2,200)`. After B receives `COMMIT`/`I`, O must see
   exactly `(1,20),(2,200)`.

Both direct lock samples, the holder PID disappearance query, the precommit
baseline and the final row query retain parsed responses and raw backend frame
hex. B completion may appear in the trace before teardown completion or before
the observer records A's PID disappearance; each must occur after teardown
intent. A has no ReadyForQuery response after disconnect, so `T` is its last
client-observed status. The server statement deadline is 15 seconds, client
queries are bounded to 20 seconds and private server cleanup is bounded to 20
seconds.

The Terminate case is orderly frontend shutdown. The socket-close case closes
the private Unix stream without a Terminate frame. Neither is a CancelRequest
or evidence that a running waiter was immediately canceled. The `UPDATE 1`
result and final rows establish PostgreSQL's externally observed result after
the holder's uncommitted transaction ended; the observer does not expose an
internal predicate-recheck event. These schedules do not exercise disconnect
during WAL publication or establish BloodPG behavior.

The live checker validates the raw response frames through the existing
`tests/oracle/check` parser, then checks tags, fields, row values, error fields,
message order and transaction status. Each session has a unique
`application_name` and backend PID. Blocked schedules require `pg_blocking_pids`
to equal exactly `{A_pid}`, along with B's active query text and `Lock` wait.
No post-completion empty blocker sample is used as proof for the disjoint-row
control.

Offline controls mutate PIDs, blocker sets, query text, wait type, tags, frame
order, SQLSTATE, error message and ReadyForQuery status. A local socketpair
control checks that deadline expiry returns and that session cleanup sends only
Terminate before closing the owned socket. Separate fake-socket controls require
the evidence Terminate path to send exactly one complete frame, require the
socket-close path to send no frame, and reject a failed Terminate send without a
disconnect-complete event. Fragmented-message controls send a
ReadyForQuery frame one byte at a time: a slow stream must expire against one
absolute monotonic deadline across its header and payload, while a timely stream
must still parse successfully. Startup and query reads share this receive path,
and startup applies one deadline across all startup messages.
During server startup, structured ErrorResponse SQLSTATE `57P03` is retried
within that same absolute deadline. Other startup SQLSTATEs remain fatal.
Offline controls preserve the SQLSTATE from a synthetic ErrorResponse and use a
manual monotonic clock to check success after `57P03`, deadline expiry, and
immediate propagation of a different fatal SQLSTATE.

With `PG_BIN` set, the unittest discovery command also runs three live
lifecycle controls against private clusters. One starts PostgreSQL and then
loses the readiness confirmation. Another substitutes a test launcher that
waits six seconds before execing the pinned foreground `postgres`; the readiness
deadline expires first, and cleanup must reap the owned launcher before it can
exec. Both controls assert after reaping that the private `pg_ctl status` check
reports stopped and `postmaster.pid` is absent. The third runs all five
schedules and verifies that a success summary does not appear until private
server shutdown has been verified. The delayed launcher and server use only the
test's private data directory and Unix socket. Run the live unittest controls
with:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/pg_multisession -p 'test_*.py'
```

## Separate two-row deadlock reference

The --deadlock mode starts the same private cluster and A/B/O sessions, but
writes a deadlock-only trace.jsonl. It does not add operations to the default
five-schedule trace. The fixture begins at (1,10),(2,200). Inside their
transactions, A and B locally set deadlock_timeout to 5 seconds, then:

1. A updates row 1 to 11.
2. B updates row 2 to 201.
3. A updates row 2 to 111 and must be observed waiting on B.
4. B updates row 1 to 222 and closes the cycle.

The observer must capture both exact active UPDATE strings in one bounded
pg_stat_activity sample, with wait_event_type = 'Lock',
wait_event = 'transactionid', and reciprocal exact blocker sets
pg_blocking_pids(A) = {B_pid} and pg_blocking_pids(B) = {A_pid}. The cycle
observation deadline is 4 seconds, shorter than the per-transaction 5-second
deadlock timeout. Each query retains its 20-second client deadline under the
existing 15-second server statement timeout.

PostgreSQL may choose either transaction as victim. The harness accepts only
these complete outcomes:

* If A is the victim, A receives SQLSTATE 40P01 and B's blocked UPDATE succeeds.
  B commits, producing (1,222),(2,201).
* If B is the victim, B receives SQLSTATE 40P01 and A's blocked UPDATE succeeds.
  A commits, producing (1,11),(2,111).

The victim then runs
SELECT value FROM bloodpg_multisession.items WHERE id = 1, which must return
SQLSTATE 25P02 and ReadyForQuery E. After ROLLBACK returns I, the same SELECT
must see baseline value 10 with ReadyForQuery I, before the survivor commits.
The observer finally checks both exact rows for the selected victim outcome.
This confirms the victim's writes did not leak and the transaction failed-block
state cleared on rollback.

The ErrorResponse trace preserves its raw frame and every parsed diagnostic
field, including dynamic detail, file, line, and routine values. Assertions
require severity ERROR, SQLSTATE 40P01, message deadlock detected, and detail
text describing both reciprocal PID edges; dynamic transaction IDs and source
line numbers are retained without being pinned. The failed-block frame and
complete 25P02 fields are retained as well.

Offline negative controls cover malformed or non-reciprocal waiter observations,
incorrect victim diagnostics, altered raw frames, wrong ErrorResponse order or
status, and an incorrect failed-block SQLSTATE or message.

## Separate unique-conflict reference

The opt-in `--unique-conflicts` mode writes only its own
`unique-conflicts-trace.jsonl` and summary in a fresh private evidence
directory. It uses two writer sessions and the observer on the same pinned
PostgreSQL 18.6 private Unix socket as the other modes. It does not append to
the default five-schedule, deadlock, or holder-disconnect traces.

The fixture has a relation with a named unique int4 constraint and a separate
unconstrained int4 control relation. The control inserts two rows with distinct
primary keys and the same value `99`, then verifies both rows and values. The
four bounded Read Committed cases are:

1. A inserts `(id=3, value=99)` and B inserts `(id=4, value=99)`. With A's
   transaction open, the observer requires B's exact active INSERT text, a
   `Lock` wait, and `pg_blocking_pids(B) = {A_pid}`. On A commit, B must receive
   SQLSTATE `23505` with the named unique constraint and ReadyForQuery `E`.
   B's next SELECT must return `25P02`/`E`; B then rolls back to `I`. Final rows
   retain only A's insert.
2. The same equal inserts run with A rollback. B must resume with `INSERT 0 1`
   and status `T`, commit to `I`, and become the only row with value `99`.
3. A updates row 1 and B updates row 2 to value `99`. The observer proves B's
   exact active UPDATE, `Lock` wait, and exact A blocker before release. On A
   commit, B must receive `23505`/`E`; failed-block SELECT must receive
   `25P02`/`E`; B rolls back to `I`. Final rows retain A's update only.
4. The same distinct-row updates run with A rollback. B must resume with
   `UPDATE 1`/`T`, commit to `I`, and become the only row with value `99`.

The observer samples the actual PostgreSQL lock state before each holder
release; elapsed time alone is not used as evidence. Query, blocker observation,
server statement, and process cleanup deadlines remain enabled. The retained
trace includes the SQL requests, raw response frames, blocker sample, releases,
failed-block recovery, final rows, and cleanup record.

Offline mutation controls cover the exact blocked INSERT text, direct holder
identity, SQLSTATE `23505`, unique-constraint name, raw error frame, and failed
transaction ReadyForQuery state. These checks validate the reference harness;
they do not exercise BloodPG.

## Manual testing guide

From the repository root, run the offline mutation controls and the independent
live deadlock test:

~~~sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/pg_multisession -p 'test_check.py' -v
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/pg_multisession -p 'test_deadlock_live.py' -v
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/pg_multisession -p 'test_holder_disconnect_live.py' -v
~~~

Run the standalone CLI case, which creates and prints a private evidence
directory:

~~~sh
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/pg_multisession/check.py --deadlock
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/pg_multisession/check.py --holder-disconnect terminate
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/pg_multisession/check.py --holder-disconnect socket-close
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/pg_multisession/check.py --unique-conflicts
~~~

Then run the full repository check. Its existing live adapter input remains the
original five-schedule, 47-operation trace:

~~~sh
PG_BIN=/tmp/bpg-ref/pg/bin BLOOD=$HOME/.blood/blood \
  BLOOD_NO_VERDICT_CACHE=1 scripts/check
~~~

Inspect the printed deadlock evidence directory's manifest.json, summary.json,
trace.jsonl, and stopped private cluster. The summary records the selected
victim and survivor, exact final rows, 40P01 and 25P02 diagnostic fields, raw
frames, and timeout values. The trace records the reciprocal cycle observation,
each SQL response, and verified cleanup. It is not input to the five-schedule
reference adapter.

## Provenance and limits

The behavior authority is PostgreSQL source release 18.6, distributed under
the PostgreSQL License. Existing raw frame parsing is loaded from this
repository's `tests/oracle/check`; this directory contains the concurrent
session transport, schedules and assertions. No PostgreSQL implementation
code, fixtures, pgrust code, generated translations, third-party packages,
production data or secrets are used.

The five default schedules, separate deadlock case, holder-disconnect cases,
and unique-conflict cases are PostgreSQL reference evidence only. They do not
test BloodPG, general isolation conformance, waiter cancellation, crashes,
durability, randomized interleavings, vacuum, throughput or pgbench correctness.
They do not exercise disconnect during WAL publication. Successful private
evidence remains in the printed `/tmp/bloodpg-multisession-*` or
`/tmp/bloodpg-unique-conflicts-*` directory for review.

## Recorded validation

On 2026-12-31, both focused commands passed 12 offline tests:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/pg_multisession -p 'test_*.py'
PYTHONDONTWRITEBYTECODE=1 python3 tests/pg_multisession/check.py --offline
```

The live command passed all five schedules against PostgreSQL 18.6 with three
distinct backend PIDs:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin \
  PYTHONDONTWRITEBYTECODE=1 python3 tests/pg_multisession/check.py --live
```

The saved trace contains 149 ordered events, two exact blocker observations
(`pg_blocking_pids(B) == {A_pid}`), `UPDATE 0` after holder commit, `UPDATE 1`
after holder rollback, and the expected `40001` serialization error. A's
disjoint-row transaction remained open across B's update and commit. The
private cluster stopped successfully. Evidence is retained at
`/tmp/bloodpg-multisession-8msncaik` with a mode-0700 directory and mode-0600
manifest, summary, trace, and PostgreSQL log.

Two earlier harness bring-up failures are also preserved for diagnosis:

* `/tmp/bloodpg-multisession-9pbq4ltb` exposed a checker expectation for a
  `SELECT` tag on a `SHOW` response.
* `/tmp/bloodpg-multisession-j0p48fjp` exposed PostgreSQL's reserved `pg_`
  schema prefix.

Both were harness issues, fixed before the successful recorded run. The shared
uncached full check also passed from the repository root:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin BLOOD="$HOME/.blood/blood" \
  BLOOD_NO_VERDICT_CACHE=1 scripts/check
```

It exited 0 with all 222 Blood checks passing, existing live PostgreSQL oracle
checks passing, and the Linux/process/recovery checks completing. This shared
gate remains independent of the standalone multi-session oracle. No performance
trial was run.

### Review follow-up on 2026-12-31

After adding absolute receive deadlines and the owned foreground process
lifecycle, the updated offline suite passed 15 tests with both the `test_check.py` unittest
command and `check.py --offline`. With `PG_BIN=/tmp/bpg-ref/pg/bin`, unittest
discovery passed all 18 tests, including the three live lifecycle controls.
The delayed-launch control reaped its process before checking that the private
server was stopped and `postmaster.pid` absent. The readiness-loss control
stopped a real server after its startup confirmation was discarded. Their
evidence is retained at `/tmp/bloodpg-ms-lifecycle-gxrjt2q4` and
`/tmp/bloodpg-ms-lifecycle-0ss9khk6`; the success-summary ordering control
retains its trace and summary at `/tmp/bloodpg-ms-lifecycle-w6n38und`.

The five live schedules passed again against PostgreSQL 18.6. Evidence is
retained at `/tmp/bloodpg-multisession-21789kjg`; the trace records two exact
blocker observations, the commit and rollback predicate rechecks, and SQLSTATE
`40001`. The uncached repository check below also exited 0 after running the
live oracle, 222/222 Blood checks, Linux and process checks, and 31 benchmark
contract tests:

```sh
BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

The benchmark contracts were validated, but no benchmark trial was run.

### Startup-in-progress retry follow-up on 2026-12-31

The startup parser now preserves ErrorResponse fields so readiness retries only
SQLSTATE `57P03` (`database system is starting up`). The retry loop retains its
original absolute deadline and returns all other startup SQLSTATEs immediately.
The focused offline suite passed 19 tests. With `PG_BIN=/tmp/bpg-ref/pg/bin`,
unittest discovery passed 22 tests, including all three private lifecycle
controls. To exercise the startup race with 1 ms retry spacing while retaining
the 15-second absolute readiness deadline:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 python3 - <<'PY'
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, "tests/pg_multisession")
import check

check.SERVER_STARTUP_RETRY_SECONDS = 0.001
evidence = Path(tempfile.mkdtemp(prefix="bloodpg-ms-startup-57p03-"))
report = check.run_live(Path("/tmp/bpg-ref/pg/bin"), evidence)
print(f"evidence: {evidence}")
print(f"schedules: {report['schedule_count']}")
PY
```

This live run passed all five schedules against PostgreSQL 18.6; evidence is
retained at `/tmp/bloodpg-ms-startup-57p03-2fhpjv20`.

### Unique-conflict reference slice on 2027-01-02

The focused offline checker passed 30 tests. Full unittest discovery passed
35 tests with PostgreSQL configured, including the deadlock, both
holder-disconnect variants, and all three private-server lifecycle controls.
The standalone unique-conflict command passed four Read Committed cases on
PostgreSQL 18.6: equal inserts and conflicting distinct-row updates, each with
holder commit and rollback. Commit cases returned `23505` and then `25P02`
until rollback; rollback cases let the waiter commit. The unconstrained
duplicate control returned two rows with value `99`.

Successful evidence is retained at `/tmp/bloodpg-unique-conflicts-jhbeevo_/`.
Its mode-0700 directory contains the mode-0600 manifest, summary, unique
trace, PostgreSQL log, and stopped private cluster. The summary records three
distinct backend PIDs, all four final row sets, exact constraint name, command
tags, transaction statuses, timeouts, and zero cleanup errors. The trace has
four direct blocker observations with the exact waiter SQL and
`pg_blocking_pids(B) = {A_pid}` before holder release. `postmaster.pid` is
absent after shutdown.

The first live bring-up exposed an expected-tag mismatch for `TRUNCATE TABLE`;
its failure record remains at `/tmp/bloodpg-unique-conflicts-q9ukb6tw/`. The
checker was corrected and the successful run above repeated the full mode.
The uncached repository command below then passed with 400/400 Blood checks,
the existing five-schedule reference, deadlock and both disconnect cases, and
the remaining repository suites:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin BLOOD=$HOME/.blood/blood \
  BLOOD_NO_VERDICT_CACHE=1 scripts/check
```

This remains PostgreSQL reference evidence. It does not show uniqueness or
concurrent execution in BloodPG. The next dependency is parent review and
integration with the M4 shared transaction owner and indexed equality work.

The uncached repository check exited 0 with 222/222 Blood checks and the
repository's PostgreSQL, Linux, process, and benchmark-contract checks passing.
No benchmark trial was run.
