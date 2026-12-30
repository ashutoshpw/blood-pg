# Blood protocol 3.0 client smoke

This test-only package is a small original Blood client for one local PostgreSQL 18.6 session. The standalone `check` launcher builds the package, creates a disposable private cluster, runs the client over that cluster's Unix-domain socket, stops PostgreSQL, and removes all temporary files.

The client sends a protocol 3.0 startup packet for the synthetic trust role `blood_client_smoke` and UTF-8. It accepts only AuthenticationOk, checks PostgreSQL's `server_version` ParameterStatus value, discards BackendKeyData, and requires startup ReadyForQuery status `I`. The launcher also version-checks the PostgreSQL 18.6 server binaries before starting its private cluster. The client sends one simple Query, `SELECT 42`, and checks the complete RowDescription for one text-format int4 field named `?column?` (OID 23, width 4, typmod -1), the DataRow text `42`, the `SELECT 1` command tag, and idle ReadyForQuery. It sends Terminate and requires the server to close the socket without another response.

Frame reads and writes are incremental and bounded. Backend length fields must be between 4 and 1,024 bytes before any frame body is read; socket readiness waits expire after one second and the launcher imposes a 30-second limit on the complete client process. Blood workspace tests cover malformed lengths, incomplete and trailing frames, non-AuthenticationOk responses, non-idle status, malformed UTF-8 ParameterStatus, and changed row/value/tag bytes.

## Provenance and limits

- The client implementation is original Blood source and uses the pinned Blood 0.0.26 standard library, including `std.os.unix_connect`. It imports no PostgreSQL or third-party implementation code.
- PostgreSQL 18.6 is the behavioral reference. Protocol shapes follow the PostgreSQL 18 frontend/backend protocol documentation. The installed reference binaries are built from the PostgreSQL 18.6 source release, licensed under the PostgreSQL License. No PostgreSQL source, fixture, generated translation, or pgrust code is copied into this test.
- The launcher mirrors the existing oracle's disposable-cluster configuration because the oracle helper performs its own Python client exchange and cannot invoke this Blood binary. It fixes UTF8, C locale, UTC, disables TCP listeners, uses local-only trust inside a mode-0700 temporary tree, and removes the cluster after the run.
- This proves only that the Blood client can complete this bounded startup/query/termination exchange with PostgreSQL 18.6. It does not test BloodPG as a server, general SQL, extended protocol, password/SCRAM auth, TLS, TCP, concurrent sessions, production deployment, or durability.

## Commands

Run the workspace tests uncached in normal and release modes:

```sh
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release
```

Run the repository check with the local reference build and the pinned compiler:

```sh
BLOOD="$HOME/.blood/blood" PG_BIN=/tmp/bpg-ref/pg/bin BLOOD_NO_VERDICT_CACHE=1 scripts/check
```

Run only the standalone live client smoke:

```sh
BLOOD="$HOME/.blood/blood" PG_BIN=/tmp/bpg-ref/pg/bin tests/blood_client/check
```

The live command requires the `postgres`, `initdb`, and `pg_ctl` executables from an unmodified PostgreSQL 18.6 `bin` directory. It does not read ambient PostgreSQL service settings or connect to a pre-existing server.
