# Multi-session scheduler event probe

`int4_probe.multisession_events` is the bounded Blood encoder for the future
three-stream M4 probe. It does not open sockets or attach a transport. The
caller supplies a physical Query ordinal and transport ticket at dispatch,
then passes scheduler events returned by actual `row_scheduler` transitions.
Only the two checked Read Committed wait chains produce kinds 3 through 7.

## Version 1 record format

Each frame is `u32be body_length` followed by a fixed 24-byte header and its
kind-specific payload. The header is `>HBBBBHQII`: version, kind, actor,
other actor, value, reserved zero, contiguous event sequence, actor physical
Query ordinal, and other physical Query ordinal. Actor A is 1 and actor B is
2. Ordinals increase independently for A and B. Transport tickets increase
globally and are separate from lock wait tickets.

| Kind | Meaning | Payload | Body bytes |
|---:|---|---|---:|
| 1 | Query dispatched | transport ticket `u64` | 32 |
| 2 | Explicit `BEGIN` | book ID, xid, transport ticket (`u64` each) | 48 |
| 3 | B is blocked by A | waiter book/xid, holder book/xid, relation OID `u32`, stable RowId, wait ticket, B/A transport tickets (`u64` except OID) | 92 |
| 4 | A reaches terminal outcome | same correlation payload; value 1 committed or 2 aborted | 92 |
| 5 | B is made ready to recheck | same correlation payload | 92 |
| 6 | B's predicate recheck | same correlation payload; value 1 accepted or 2 rejected | 92 |
| 7 | B reply is ready in a transaction | same correlation payload; value 2 | 92 |
| 8 | Run end | count of all earlier records (`u64`) | 32 |

Unused actor, value, ordinal, and reserved fields are zero as appropriate.
The encoder rejects non-contiguous tickets and ordinals, unknown dispatches,
wrong actors, transactions, tokens, reused XIDs or wait tickets, row
identities, and event order. It compares a `RowKey` rebuilt from the seeded
stable `RowId` and relation OID with both `wait_key(token)` and the actual
`Blocked.key`. A `TXN_BEGIN` must immediately follow its exact Query dispatch
in the emitted stream; a dispatch can authorize at most one begin.

The recorder is bounded for 64 dispatched queries, 12 explicit begins, and two
wait chains. For the expected 59-query, 12-begin, two-chain stream, the test
checks 82 total frames including `RUN_END`.

## Manual testing guide

From the repository root, run the focused Blood test in normal and release
builds, then the existing full project gate:

```sh
set -eu
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --offline \
  tests/int4/multisession_events_tests.blood
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release --offline \
  tests/int4/multisession_events_tests.blood
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
git diff --check
```

The canonical fixture follows the same fixed global Query order as the
separate Python v1 validator: 59 Query dispatches, 12 successful explicit
begins, then two Read Committed wait chains. It seeds `[row(1,10), row(2,20)]`
so key 1 maps to stable RowId 1 and relation OID 16400. The first wait records
B ordinal 7 against A ordinal 9; the second records B ordinal 11 against A
ordinal 14. It checks exact bytes for all eight record kinds, final physical
ordinals A=32 and B=27, and `RUN_END` with 81 prior records. A ordinal 32 is
paired with an actual scheduler rollback.

In the first actual scheduler history, A's changed update commits, B wakes,
and the original predicate rejects (`NoMatch`, equivalent to `UPDATE 0`).
In the second, A stages another change and rolls it back; B's predicate is
accepted and stages the row (`UPDATE 1`). The commit publication is resolved
through the scheduler's test-only `Scheduler.resolve(..., .Committed)` hook;
it is an in-memory simulation. Only actual events returned by scheduler
transitions produce kinds 3 through 7. Query dispatch contexts for the bounded
fixture are supplied directly to the recorder; there is no transport loop.

A separate alternate test permutes the seed to `[row(2,20), row(1,10)]` and
checks that key 1 maps to the second owner-issued stable RowId. Its event trace
checks generic recorder correlation and lifecycle limits; the canonical
fixture above is the one that follows the Python validator's fixed dispatch
map. Negative cases cover wrong and reused XIDs, book, RowId/key, token,
wrong and reused wait tickets, ordinal, transport order, delayed and
interposed BEGIN dispatches, BEGIN reuse after terminal, reply state, and
lifecycle limits.

## Evidence and limits

These are pure Blood tests of the encoder and the merged in-memory scheduler.
They do not prove live two-client execution, socket behavior, durable commit
publication, or PostgreSQL compatibility for BloodPG. The test-only commit
resolution models a definite publication outcome; it does not exercise the
Linux writer or its durability receipt. PostgreSQL schedules in `scripts/check`
are reference-only.

The stable-row projection in `src/session/row_lock_identity.blood` reads the
immutable seeded binding. It does not expose mutable scheduler state or add
fields to `RowKey`, `WaitToken`, or scheduler events. A future live adapter
still needs to correlate transport tickets and physical ordinals, inherit a
third AF_UNIX descriptor for event output, and preserve the holder and release
query contexts through definite publication resolution.

The implementation and tests are original BloodPG code and use only project
types and local in-memory fixtures. No borrowed source, generated
translation, external service, production endpoint, user data, or secret is
used.

## Verification record

At `69dc37eefc4b600bf4f90e6b5a2038d474ebf1d5` on Linux x86-64 with Blood
0.0.26 (`9278c48e`, store `33f2e756`), Python 3.14.5 and PostgreSQL 18.6,
the focused event tests passed 5/5 in both default and release builds. The
uncached full release suite passed 365/365 Blood tests. The `scripts/check`
command above passed 365 default Blood tests, the offline multi-session
controls, and all five PostgreSQL 18.6 reference schedules.
`blood guide std` and `blood map` were used to check the byte-writer and
projection signatures. The reference schedules exercise PostgreSQL only.
