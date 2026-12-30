# Blood protocol 3.0 client smoke

This test-only package is a small original Blood client that can connect to either a private
PostgreSQL 18.6 Unix socket or an explicitly selected local synthetic peer. Both modes issue one
simple Query, `SELECT 42`, check the complete text-format int4 response and idle ReadyForQuery,
send Terminate, and require the peer to close without another response.

## Peer modes

The default invocation takes only the PostgreSQL socket path:

```sh
blood_client.main <private-postgresql-unix-socket>
```

It keeps the existing test role `blood_client_smoke`, requests database `postgres`, client
encoding `UTF8`, and application name `bloodpg-client-smoke`. It accepts AuthenticationOk,
requires `server_version=18.6`, requires BackendKeyData, and requires startup ReadyForQuery status
`I`. BackendKeyData is discarded and never written or logged.

The synthetic peer mode must be selected explicitly:

```sh
blood_client.main --synthetic-peer <private-unix-socket-path>
```

It sends `user=synthetic-user`, `database=postgres`, `client_encoding=UTF8`,
`options=-c TimeZone=UTC -c DateStyle=ISO,MDY`, and
`application_name=bloodpg-client-smoke`. These fields match the merged
[`test_startup.blood`](../../src/session/test_startup.blood) local contract. It requires exactly
one AuthenticationOk, `server_version=18.6`, `server_encoding=UTF8`, `client_encoding=UTF8`, and
idle ReadyForQuery. It rejects BackendKeyData if the peer sends it.

The one-second socket readiness timeout and 1,024-byte backend frame limit apply in both modes.
Only the selected Unix socket is opened. Neither mode supports password or SCRAM auth, TLS, TCP,
extended protocol, or arbitrary SQL.

## Checks

The offline check builds the Blood client and runs it against private local Unix socket peers. It
checks the exact startup fields and both positive Query/Terminate exchanges. Negative cases cover
missing BackendKeyData in reference mode, unexpected BackendKeyData in synthetic mode, missing or
changed synthetic startup state, non-AuthenticationOk, and a non-idle startup result.

Run the offline regressions without PostgreSQL:

```sh
BLOOD="$HOME/.blood/blood" tests/blood_client/check --offline
```

The standalone full check runs those offline regressions first, then starts an isolated PostgreSQL
18.6 cluster in a mode-0700 temporary directory and runs the default reference mode. It uses only
the supplied PostgreSQL binaries and a private Unix socket, disables TCP listeners, fixes UTF8,
locale, timezone and datestyle, and removes the cluster after the run.

```sh
BLOOD="$HOME/.blood/blood" PG_BIN=/tmp/bpg-ref/pg/bin BLOOD_NO_VERDICT_CACHE=1 tests/blood_client/check
```

Run the uncached workspace tests in normal and release modes:

```sh
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release
```

The workspace gate also pairs this client with the [Blood socket adapter](../int4/socket.blood)
through the [private test controller](../int4/socket_check.py). Python accepts one Unix socket
and passes it to the Blood process. The client runs in synthetic mode and checks startup,
`SELECT 42`, idle status, Terminate and EOF. Both processes must succeed. This exchange and
the 11 Python peer cases run without PostgreSQL. Set `PG_BIN` to include the reference smoke
and libpq checks.

```sh
BLOOD="$HOME/.blood/blood" PG_BIN=/tmp/bpg-ref/pg/bin BLOOD_NO_VERDICT_CACHE=1 scripts/check
```

## Provenance and limits

- The client implementation is original Blood source and uses the pinned Blood 0.0.26 standard
  library, including `std.os.unix_connect`. It imports no PostgreSQL or third-party implementation
  code.
- The synthetic startup request and accepted response state follow the merged BloodPG
  `src/session/test_startup.blood` contract. The offline peer and fixtures are original Python
  standard-library test code; they copy no PostgreSQL or pgrust source, fixtures, tests, or
  generated translations.
- PostgreSQL 18.6 is the live behavioral reference. Protocol shapes were checked against the
  PostgreSQL 18 frontend/backend protocol documentation. The reference binaries are from the
  PostgreSQL 18.6 source release, licensed under the PostgreSQL License.
- This proves a bounded client startup/query/termination exchange and local synthetic-peer
  regressions. Coverage excludes a standalone BloodPG listener, general SQL,
  extended protocol, password authentication, TLS, TCP, concurrent sessions, production
  deployment, or durability.

## Standalone client evidence at `6dfc38e`

Environment: Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`) and PostgreSQL 18.6 reference
binaries at `/tmp/bpg-ref/pg/bin`.

- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test` passed 59 workspace tests.
- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release` passed 59 workspace tests.
- `BLOOD="$HOME/.blood/blood" tests/blood_client/check --offline` passed 11 local socket peer
  cases across reference and synthetic modes.
- `BLOOD="$HOME/.blood/blood" PG_BIN=/tmp/bpg-ref/pg/bin BLOOD_NO_VERDICT_CACHE=1 scripts/check`
  passed 59 Blood tests, 22 oracle checks plus 12 PostgreSQL fixtures, the int4 session probe,
  and 31 benchmark checks.
- `BLOOD="$HOME/.blood/blood" PG_BIN=/tmp/bpg-ref/pg/bin BLOOD_NO_VERDICT_CACHE=1
  tests/blood_client/check` passed the same 11 offline cases and the standalone PostgreSQL 18.6
  client smoke. Its private cluster was stopped and removed.

## Paired check evidence

At `fb69b7c`, uncached `scripts/check` passed both with and without `PG_BIN`. Both runs
included 66 workspace tests, 34 oracle regressions, the 11 local peer cases and the paired
Blood exchange. The live run additionally checked the reference client against PostgreSQL
18.6 and nine simple queries from libpq against each endpoint. See the
[private socket limits](../../docs/testing.md#m2-private-socket-check).
