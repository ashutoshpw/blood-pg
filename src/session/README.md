# BloodPG synthetic startup step

`test_startup_step` is a pure, bounded protocol 3.0 startup step for offline synthetic replay.
It reuses `bloodpg.wire.decode` and the wire package's test-only response encoders. The caller
supplies the expected synthetic user, a preauthorization flag, and whether an SSLRequest has
already been refused. `NeedMore.minimum` and each decoded packet's `consumed` length are returned
unchanged so a transport owner can retain partial input and continue after one packet.

The accepted StartupMessage must contain one each of `user`, `database=postgres`,
`client_encoding=UTF8`, and `options=-c TimeZone=UTC -c DateStyle=ISO,MDY`. The caller-supplied
expected user must be non-empty valid UTF-8 and match exactly. `application_name` is optional and
must be valid UTF-8; the expected user is limited to 63 bytes, and the echoed application name
remains bounded by the wire test encoder's 1,024-byte limit. Duplicate names, unknown names,
invalid UTF-8, missing required values, and unsupported values have distinct typed errors.

One exact SSLRequest can produce only the one-byte `N` refusal. Any bytes pipelined after that
request in the same input are rejected. The caller then invokes the step with the remaining,
separately received StartupMessage and `AfterSslRefusal` stage. A second SSLRequest is rejected.
The startup reply is AuthenticationOk, ParameterStatus values `server_version=18.6`,
`server_encoding=UTF8`, `client_encoding=UTF8`, `DateStyle=ISO, MDY`, `TimeZone=UTC`, an optional
`application_name`, and idle ReadyForQuery. It deliberately omits BackendKeyData, so no synthetic
PID or cancellation key is constructed for a listener.

This step does not implement authentication, socket or transport behavior, TLS or crypto, query
execution, cancellation, or production server support. The `preauthorized_test_mode` argument
must be true before the code returns AuthenticationOk; this is a test harness gate, not a
credential check.

## Provenance

Protocol framing and startup response layouts were checked against PostgreSQL 18.6's
`doc/src/sgml/protocol.sgml` and `src/backend/tcop/backend_startup.c`, `src/backend/libpq/auth.c`,
`src/backend/utils/misc/guc.c`, and `src/backend/tcop/postgres.c` in the local read-only reference
tree `/tmp/bpg-ref/postgresql-18.6`. PostgreSQL is distributed under the PostgreSQL License. No
PostgreSQL or pgrust source, fixtures, tests, or generated translations were copied. The step,
parameter policy, errors, tests, and response ordering are original BloodPG code.

## Local checks

From `src/session`:

```sh
"$HOME/.blood/blood" check
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release
```

From the repository root, the combined gate also requires the private PostgreSQL 18.6 reference
binary directory:

```sh
BLOOD="$HOME/.blood/blood" PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

## Historical startup evidence at `eb8c190`

Environment: Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`) and PostgreSQL 18.6 reference
binaries under `/tmp/bpg-ref/pg/bin`.

- `"$HOME/.blood/blood" check` from `src/session` — passed.
- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test` from `src/session` — passed all 53
  workspace tests (53 executed, 0 failed, 0 skipped, 0 refused).
- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release` from `src/session` — passed all
  53 workspace tests (53 executed, 0 failed, 0 skipped, 0 refused).
- `BLOOD="$HOME/.blood/blood" PG_BIN=/tmp/bpg-ref/pg/bin scripts/check` from the repository root
  — passed: 53 workspace Blood tests, 12 oracle unit tests, 12 live PostgreSQL 18.6 fixtures,
  seven int4 response comparisons, and 31 benchmark tests. The private oracle cluster was stopped
  and removed.

These startup tests are local and synthetic; they do not exercise transport. The private simple
socket integration is recorded in [PR #17](https://github.com/ashutoshpw/blood-pg/pull/17).

## Extended-query session step

`new_extended_session()` returns an explicit `ExtendedSession.Idle` value. Pass that value and the
current input buffer to `step_extended`, then pass the returned session to the next call. The step
decodes at most one frame. `NeedMore` returns the identical session value and the total required
buffer size; callers retain the entire input. `Reply.consumed` covers only that frame, including
when more frames follow in the same buffer. A `Reply` can contain an empty byte vector while a
failed cycle discards queued messages.

The tested successful transcript is deliberately narrow:

1. Unnamed Parse of one signed decimal int4 `SELECT` with zero declared parameter types emits
   ParseComplete and stores the parsed value in that session.
2. An unnamed Bind with zero parameter format codes and zero parameter values emits
   BindComplete and opens the unnamed portal. The wire decoder accepts zero result format
   codes (default text) or a single text code (0).
3. Describe of the unnamed portal emits the int4 RowDescription.
4. Unlimited Execute of the unnamed portal emits one text DataRow followed by `SELECT 1`
   CommandComplete.
5. Sync emits idle ReadyForQuery and resets the session.

The list above is the fixture sequence. Parse is accepted only while idle, and Bind only after
Parse. Portal Describe is optional and may repeat after Bind while the portal is bound, before
Execute. Execute can complete once per cycle. Sync is accepted from every state, emits idle
ReadyForQuery, and drops all session state, including the unnamed statement. Reuse across Sync is
outside this subset. An unexpected supported message returns a typed failure and puts the session
into `Failed`, so queued supported messages cannot reuse an old statement. Each caller owns its
own value, so statements and portals do not cross sessions.

The parser's supported syntax diagnostic emits ErrorResponse with SQLSTATE `42601` and no
ReadyForQuery. The session then consumes later supported Parse, Bind, Describe and Execute frames
with empty replies until Sync emits idle ReadyForQuery. A query outside the int4 subset returns a
typed `UnsupportedQuery` failure and enters the same failed-cycle state; it has no SQL diagnostic
to encode. Invalid UTF-8 is also typed. Decoder failures return a typed protocol error without a
consumed count, so the caller should treat them as terminal for that input stream rather than
guessing how many bytes to discard.

This does not execute general SQL, support named statements or portals, bind values or format
codes, enforce transaction semantics, implement row limits, or own transport. The result is the
one parsed literal carried by the session, not a cursor or executor. Unsupported cases remain
errors; this layer does not synthesize success frames for them.

## Extended-query provenance and evidence

Message layouts and response ordering were checked against PostgreSQL 18.6's
`doc/src/sgml/protocol.sgml` sections “Extended Query”, “Parse”, “Bind”, “Describe”, “Execute”,
“Sync”, and “ReadyForQuery” in `/tmp/bpg-ref/postgresql-18.6`. The PostgreSQL source release is
covered by the PostgreSQL License. No PostgreSQL or pgrust code, fixtures, tests or translations
were copied. The state machine, error mapping, and independent protocol vectors are original
BloodPG code. Row and command response bytes reuse the existing wire encoders, and SQL syntax and
typed int4 values reuse `src/sql`.

The package tests cover fragmented Parse and Bind input, one-frame consumption in a pipelined
transcript, exact response bytes and ordering, signed int4 minimum/maximum/zero, syntax failure
recovery through Sync, unsupported query and state errors, and isolation between fresh sessions.
These are offline unit tests; they do not prove a live PostgreSQL driver exchange.

Historical implementation evidence for source commit
`8caeb7cf8b822867936a06ba7f15b9a950d1937d`, captured on 2026-12-30 on Linux x86-64 with Blood
0.0.26 (`#9278c48e`, store vintage `#33f2e756`):

- From `src/session`, uncached `blood check` passed.
- From `src/session`, uncached normal and release `blood test` each passed all 71 workspace tests
  (71 executed, 0 failed, 0 skipped, 0 refused).
- From the repository root,
  `BLOOD="$HOME/.blood/blood" PG_BIN=/tmp/bpg-ref/pg/bin BLOOD_NO_VERDICT_CACHE=1 scripts/check`
  passed. It ran 71 Blood tests, 34 oracle unit tests, 3 extended-query oracle exchanges, 9
  PostgreSQL 18.6 libpq cases, 12 live reference fixtures, the int4 session probe, and 31
  benchmark validation tests. The private oracle cluster was stopped and removed. No performance
  run was performed.
