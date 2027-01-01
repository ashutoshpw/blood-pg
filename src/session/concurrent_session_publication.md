# Concurrent session publication adapter

`concurrent_session_publication.blood` adds the byte-publication transition to
the existing pure `concurrent_session.Shared` adapter. It joins that adapter's
deferred SQL response to `concurrent_publication.Prepared` and its checked
receipt resolver. It adds no file, socket, lock, publisher, or recovery I/O.

## API and state rules

`Shared.prepare_publication(state, token, expected_end, control, stable_wal)`
returns `PublicationPreparation { state, result }`. The `state` is the exact
input session state on success and error. The helper validates the exact
pending scheduler candidate and the caller's expected certified boundary
through `concurrent_publication.prepare`. It produces no scheduler events.

`Shared.resolve_publication(state, prepared, evidence)` takes no second token.
It gets the token from the privately constructed `Prepared` value. The
`concurrent_publication.resolve` contract checks the descriptor, candidate,
submitted bytes, and committed receipt before it returns a committed scheduler
successor. Only after the prepared token matches the session's deferred token
does this adapter hand that successor and its exact events to the existing
private `consume_publication_resolution` function.

- A valid commit releases its original deferred reply, preserving `COMMIT` or
  `UPDATE n` as the command tag. If the publishing peer disconnected while the
  operation was pending, the commit is consumed without sending bytes.
- Uncertain, aborted, stale, substituted, or invalid evidence carries the
  successor from the existing uncertain resolution path. The current pending
  token and tag remain in `Shared`, scheduler locks remain held, and the
  scheduler emits its `PublicationFenced` event. A later call reports
  `AlreadyFenced`, keeps the exact state, and emits no events.
- Calling resolution without an active pending publication returns
  `NoPendingPublication`, the same state, and no events.
- If a valid receipt reaches scheduler terminal cleanup and that cleanup
  fails, the result is `PostCommitQuarantine { PublicationCleanup }`. The
  returned fenced scheduler, pending token, locks, and `PublicationFenced`
  event are preserved. No reply is produced; later resolutions return
  `AlreadyFenced` without events.
- If the scheduler commit succeeds but later disconnected-peer cleanup or the
  reply-consumer step fails, the result is `PostCommitQuarantine` with a
  `SessionCleanup` cause. The committed scheduler successor and events are
  returned, with no reply. The caller must quarantine that run and must not
  retry the commit. The pending publication has already been consumed, so
  another resolution returns `NoPendingPublication`.

## Caller obligations

A future caller must hold the existing exclusive database lock while reading
the control and WAL snapshots, preparing bytes, attempting publication, and
resolving the result. It must route every session through one ordered
publisher. This module does not acquire or verify that lock.

The caller supplies the last accepted certified WAL end as `expected_end`.
After a committed receipt is verified, it must advance its accepted boundary
to `Prepared.wal_end`. On any uncertain result or quarantine error it must
stop the session run and recover before admitting work. It must not infer the
boundary from physical WAL length or reuse a prepared value for a later
publication.

The caller must pass `Prepared.transaction_bytes` unchanged to the publisher,
then pass those exact submitted bytes and the publisher's returned outcome to
`resolve_publication`. Every publisher error maps to `PublicationEvidence.Uncertain`.
No success reply may be sent except the `Step.Reply` returned after validated
committed resolution.

## Manual checks

Run from the repository root with the pinned Blood 0.0.26 toolchain:

```sh
export BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1
"$BLOOD" test src/session/concurrent_session_publication_tests.blood --show-output
"$BLOOD" test --release src/session/concurrent_session_publication_tests.blood --show-output
"$BLOOD" test \
  src/session/concurrent_session_publication_tests.blood \
  src/session/concurrent_session_tests.blood \
  src/session/concurrent_publication_tests.blood \
  src/session/concurrent_publication_internal_tests.blood \
  src/session/concurrent_publication_scheduler_internal_tests.blood --show-output
"$BLOOD" test --release \
  src/session/concurrent_session_publication_tests.blood \
  src/session/concurrent_session_tests.blood \
  src/session/concurrent_publication_tests.blood \
  src/session/concurrent_publication_internal_tests.blood \
  src/session/concurrent_publication_scheduler_internal_tests.blood --show-output
"$BLOOD" guide std
"$BLOOD" map --in src/session/concurrent_session_publication.blood --sig --all
"$BLOOD" check
PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
git diff --check
```

The focused adapter tests use `storage.wal_publish.Simulator`; they exercise
actual generated transaction bytes and receipts through the existing byte
simulator. Cases cover implicit update and explicit commit tags, B waiting on
A's changed commit and rejecting its old predicate, stale token and certified
boundary preflight, wrong submitted bytes and receipt, uncertain publication,
a stale `Prepared` value against a newer pending commit, publisher and peer
disconnects, no-pending and already-fenced retries, retained locks and fence
events, and a postcommit cleanup error.

The cleanup failure test alters only a private peer-to-handle association in
test setup to make the existing cleanup return an error. There is no
production fault hook. The fixed command reply encoder has no fallible path,
so an encoding failure is not independently reachable in this adapter.

## Local verification record

On 2027-01-01 with Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`) and
PostgreSQL 18.6 (`180006`) on Linux x86-64:

- The five focused session/publication test files passed 21/21 in both normal
  and release mode.
- The full uncached Blood test suite passed 356/356 in both normal and release
  mode. `blood check` and this module's `blood map --sig --all` passed.
- Uncached `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check` passed, including five live
  PostgreSQL 18.6 reference schedules, the offline multi-session controls,
  Linux byte-publication and recovery checks, and the repository's existing
  local runtime checks.
- `git diff --check` passed.

The live PostgreSQL schedules and runtime checks exercise existing repository
paths. They do not execute this new adapter against live sessions or files.

## Limits and provenance

These are deterministic in-memory transitions. They establish no real file
I/O, filesystem durability, crash recovery, live SQL, or concurrent-client
behavior. They do not prove the external caller used the same byte value for
publication; that remains a caller value-flow obligation. The future caller's
single-lock discipline and last accepted boundary remain unimplemented here.

This is original BloodPG code using Blood 0.0.26 standard `Vec`, `Option`, and
`Result` and the merged BloodPG session and storage APIs. The tests use the
merged byte simulator. No PostgreSQL or pgrust code, fixtures, generated
translations, external packages, production endpoints, user data, or secrets
are used.
