# Concurrent publication preflight

`concurrent_publication.blood` joins one exact `row_scheduler.Scheduler`
publication token to the bounded one-relation `storage.int4_delta` builder and
the committed-receipt shape returned by `storage.linux_publish`. It contains no
file or socket operations and does not change the scheduler or storage APIs.

## Contract

`prepare(scheduler, token, expected_certified_end, control, stable_wal)` is a
read-only preflight. It returns the supplied scheduler unchanged, including on
error. It first obtains the candidate from
`Scheduler.pending_candidate(scheduler, token)`; callers cannot supply a
replacement candidate. It captures the scheduler's complete relation
descriptor and verifies the candidate's relation OID against it.

The helper validates `control` and `stable_wal` with
`storage.wal_control.validate` and requires its certified end to equal
`expected_certified_end`. A stale physical suffix remains outside that
boundary. The helper creates one catalog entry from the exact scheduler
descriptor. It converts the committed baseline and pending rows to heaps in
strictly increasing RowId order, checking book identity and order as it goes.
It calls `storage.int4_delta.build` on the committed baseline first and
requires `Unchanged`; `Changed` means the storage baseline is stale. It then
builds the pending proposal and requires `Changed`; an unexpected `Unchanged`
is rejected before publication.

The resulting `Prepared` value has private construction and captures the
publication token, complete relation descriptor, full detached candidate
(including committed baseline), certified starting end, WAL transaction ID,
LSN range, WAL end, and exact transaction bytes. Its accessors distinguish the
runtime XID from the storage WAL transaction ID. Neither identity is derived
from the other.

After the caller attempts publication, it passes the attempted bytes and
`linux_publish.Outcome` in `PublicationEvidence.Completed`. The resolver checks
that the scheduler still exposes the same full relation descriptor and exact
pending candidate, compares submitted bytes byte-for-byte, and accepts only a
`Committed` receipt whose transaction ID, terminal LSN, and WAL end match the
prepared delta. It then calls `Scheduler.resolve(token, .Committed)`.

An aborted receipt, mismatched receipt or bytes, changed candidate or
descriptor, or uncertain publication calls `Scheduler.resolve(token,
.Uncertain)`. The returned `Resolution` always carries the scheduler successor
and events from that scheduler call. A fence retains the pending publication
and locks and emits no terminal-success or wake event. A later scheduler
cleanup failure is returned with its fenced successor and `PublicationFenced`
event intact. The caller must thread `Resolution.scheduler` on every path and
must not send a success response unless `Resolution.result` is `Committed`.

## Caller obligations and limits

- Hold the existing exclusive database lock while reading the certified byte
  snapshots and publishing the prepared bytes. Use one ordered publisher for
  the database. The pure helper does not coordinate separate schedulers or
  acquire a lock.
- Pass `Prepared.transaction_bytes` directly to the publisher, then pass those
  same submitted bytes and its returned outcome to `resolve`. Every
  `linux_publish.publish` error is uncertain and must be passed as
  `PublicationEvidence.Uncertain`.
- The helper compares byte input and receipt metadata but cannot independently
  prove that external code performed the syscall using those bytes. The caller
  must preserve that value flow.
- The Linux receipt contains only transaction ID, terminal LSN, and WAL end.
  This contract adds no content digest or storage format change.
- Tests use the in-memory byte simulator. They establish no real I/O,
  filesystem durability, live SQL, or concurrent-client behavior. The current
  `tests/int4/linux_socket` entry still serves one session and uses
  `TransactionEngine`, not this shared scheduler.

## Focused checks

Use the pinned Blood 0.0.26 toolchain from the repository root:

```sh
BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood test \
  src/session/concurrent_publication_tests.blood \
  src/session/concurrent_publication_internal_tests.blood \
  src/session/concurrent_publication_scheduler_internal_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood test --release \
  src/session/concurrent_publication_tests.blood \
  src/session/concurrent_publication_internal_tests.blood \
  src/session/concurrent_publication_scheduler_internal_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood check
/home/ashutosh/.blood/blood map --in src/session/concurrent_publication.blood --sig --all
BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
git diff --check
```

The focused tests cover a permuted seed, exact baseline and changed proposal,
distinct runtime and WAL identities, stale suffix placement, reverse-order
disjoint commits through the byte simulator, stale certified boundaries,
divergent committed baselines, candidate and descriptor substitution, wrong
receipt fields, submitted-byte substitution, aborted and uncertain outcomes,
pending disconnect, blocked-waiter wake only after a valid receipt, unexpected
no-change, and scheduler terminal-cleanup failure after a valid receipt. The
cleanup test alters only a private scheduler waiter association in test setup;
there is no production fault-injection hook.

## Local verification

On 2026-12-31 with Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`) and
PostgreSQL 18.6 (`180006`) on Linux x86-64:

- The three focused files passed 7/7 tests in normal mode and 7/7 in release
  mode.
- The full normal and release suites each passed 342/342 tests.
- `blood check`, the `blood map --sig` pass for this module, and `git diff
  --check` passed.
- Uncached `PG_BIN=/tmp/bpg-ref/pg/bin scripts/check` passed, including the
  PostgreSQL live fixtures and five multi-session reference schedules, Linux
  publication and recovery checks, socket probes, and benchmark contract
  checks.

These are local model and integration-check results. The new session module
does not add live multi-session BloodPG execution or a real-I/O publication
test.

## Provenance

This is original BloodPG code using Blood 0.0.26 `Vec`, `Option`, and `Result`,
and the merged scheduler, pending-candidate, catalog, heap, WAL-control,
int4-delta, and Linux-publisher APIs. No PostgreSQL or pgrust code, fixtures,
generated translations, external services, production data, or secrets are
used. The tests use only the merged in-memory WAL byte simulator. No durability
or live SQL claim follows from this work.
