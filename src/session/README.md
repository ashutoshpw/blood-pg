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

## Evidence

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

Evidence is local and synthetic. No listener or live libpq startup exchange is exercised here.
Parent-owned transport and driver integration remains the next dependency.
