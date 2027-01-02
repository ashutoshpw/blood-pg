# Fixed unique-conflict candidate controller

`unique_conflict_candidate.py` drives one conflicting-update outcome over
three already-connected private Unix stream sockets: SQL peer A, SQL peer B,
and the full-duplex owner-event stream. The caller owns the Blood executable,
its private root, the initial fixture, socket creation and closure, process
reaping, and writing the returned evidence. The controller starts no process,
does not create PostgreSQL state, and does not consult the PostgreSQL trace.

Run the commit and rollback outcomes against separate fresh, empty owner roots.
The separate owner setup must create relation OID `16401` for
`bloodpg_multisession.unique_items`, then seed exactly `(1,10)` and `(2,20)`
before handing its streams to this controller. The current #199 owner setup
creates an in-memory relation with `id int4` and `value int4`; only `value` has
the named `unique_items_value_key` unique-int4 reservation. It does not enforce
a primary key on `id` or build a durable index. No setup Query is sent through A
or B by this controller.

## Controller API

The caller supplies three distinct connected `AF_UNIX/SOCK_STREAM` sockets.
The release is explicit and each call represents one fresh run:

```python
import unique_conflict_candidate

committed = unique_conflict_candidate.run_unique_conflict_candidate(
    a_stream,
    b_stream,
    event_stream,
    release="commit",
)
rolled_back = unique_conflict_candidate.run_unique_conflict_candidate(
    fresh_a_stream,
    fresh_b_stream,
    fresh_event_stream,
    release="rollback",
)
```

The caller must create and close each set of streams and launch or supervise
the Blood process separately. The controller temporarily switches the streams
to nonblocking mode and restores their original timeout settings. On success,
`UniqueConflictCandidateRun` contains the release outcome, exact final rows,
ordered `QueryCapture` values, validated owner events, append-only timeline,
and byte counts. Every SQL capture includes the parsed reply and its raw
backend frames. `UniqueConflictCandidateError.timeline` preserves the partial
controller observations when a run fails.

The optional `send_fn` and `select_fn` parameters are test seams for short
writes and readiness races. Production callers should use the defaults.

## Fixed schedule and barriers

The controller sends only these first five scheduled Queries, using the exact
transport tickets from `unique_conflict_events.py`:

| Ticket | Peer | SQL |
|---:|:---:|---|
| 1 | A | `BEGIN ISOLATION LEVEL READ COMMITTED` |
| 2 | A | `UPDATE bloodpg_multisession.unique_items SET value = 99 WHERE id = 1` |
| 3 | B | `BEGIN ISOLATION LEVEL READ COMMITTED` |
| 4 | B | `UPDATE bloodpg_multisession.unique_items SET value = 99 WHERE id = 2` |
| 5 | A | `COMMIT` or `ROLLBACK`, selected by the fresh run's `release` argument |

The event decoder and incremental validator must accept the complete B2
`BLOCKED` record before the controller installs or sends A3. The owner must
withhold A3's `QUERY_DISPATCH`, subsequent owner events, and the A3/B2 replies
until it reads one reverse `R` byte. The controller drains and checks A, B,
and event input throughout each A3 write, after the complete Query, and again
immediately before every raw `R` write attempt. It rejects early responses,
unsolicited dispatches, EOF, and even an incomplete event prefix after
`BLOCKED`. Any event decoder or validator error terminates the run; no saved
progress value can authorize a later action.

After `R`, the controller validates the complete event tail and associates
each SQL reply with its `REPLY_READY` event. A3 and B2 may complete in either
physical socket order. Their event chronology stays in the event sequence,
and both SQL captures remain buffered under the two-response limit until the
matching owner events arrive.

Each complete raw event frame must also round-trip byte-for-byte through the
local v3 encoder before the decoded event is accepted. This catches bytes that
the current decoder may ignore, including a `RUN_END` header outcome that
differs from its payload outcome.

The commit branch requires A3 `COMMIT`/`I`, B2 SQLSTATE `23505`/`E` for
`unique_items_value_key`, then B's identical SELECT SQL to fail with
`25P02`/`E`, and B `ROLLBACK`/`I`. The rollback branch requires A3
`ROLLBACK`/`I`, B2 `UPDATE 1`/`T`, and B `COMMIT`/`I`. Each branch ends with
the same B query:

```sql
SELECT id, value FROM bloodpg_multisession.unique_items ORDER BY id
```

The controller checks its exact int4 row description, command tag, Ready
status, and rows: commit retains `(1,99),(2,20)`; rollback retains
`(1,10),(2,99)`. It then sends Terminate to both peers. A valid `RUN_END` is
not enough for success: the event stream must reach EOF, `EventDecoder.finish()`
must succeed, then `EventValidator.finish()` must succeed. EOF may arrive
before or after the remaining B SQL operations.

## Synthetic controls and manual checks

The socketpair controls use a scripted owner and locally encoded protocol and
event frames. They include both outcomes with both A3/B2 completion orders,
fragmented writes, event EOF on either side of the final B SQL, a malformed
event chronology, an incorrect `23505` response, a mismatched `RUN_END` header
outcome, early waiter bytes, an unsolicited A3 dispatch, a partial event prefix
after `BLOCKED`, and injected short-write/EAGAIN races at both the A3 and `R`
barriers.

Run the focused controller suite:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_unique_conflict_candidate.py' -v
```

Run the complete offline live-multisession Python controls:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_*.py' -v
```

Run the requested local check with pinned Blood and PostgreSQL tools:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

The Python controls establish socket and validator behavior only. The existing
`scripts/check` PostgreSQL unique-conflict traces establish PostgreSQL 18.6
reference behavior only. Neither result proves that a live BloodPG process
performed the wait, enforced uniqueness, published a commit, recovered its
state, or met a performance target. A future owner integration must provide
actual live sockets and retained captures before claiming candidate evidence.

## Provenance

The fixed conflicting-update SQL, named constraint, seeded rows, and permitted
commit/rollback results follow the private PostgreSQL 18.6 workload in
`tests/pg_multisession/check.py` and its checked-in `unique_conflict_reference`
adapter (the #196 reference slice). The five tickets and typed unique wait
events follow the #197 Blood recorder contract. The in-tree Python decoder and
incremental release/completion gates come from #198
`unique_conflict_events.py` and its `EventValidator`. The
controller uses Python standard-library sockets and the repository-local
bounded startup/backend-frame helpers in `candidate.py`. It copies no engine
implementation, fixture, generated translation, third-party package,
production endpoint, user data, or secret.
