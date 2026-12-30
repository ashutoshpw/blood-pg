# PostgreSQL 18.6 oracle

`check` is an executable Python 3.10+ standard-library harness. It validates checked-in protocol fixtures, proves that the version, parsed-result, and raw-frame comparators reject deliberately changed values, and runs offline protocol regressions for valid and malformed transcripts. The offline check runs without a PostgreSQL installation:

```sh
tests/oracle/check --offline
```

To exercise the fixtures against a real PostgreSQL server, point `PG_BIN` at an unmodified PostgreSQL 18.6 installation:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin tests/oracle/check --live
```

The live check first guards `postgres`, `initdb`, and `pg_ctl` versions. It creates a new trust-authenticated cluster and Unix socket in a mode-0700 temporary directory, disables TCP listeners, fixes locale, encoding, and timezone, connects with a small PostgreSQL protocol 3.0 client, checks the server's own version fields, then stops and removes the cluster. It never uses an ambient server, fixture database, user data, or network endpoint. A version mismatch or fixture difference is a failure and includes the actual protocol capture.

`fixtures.json` stores each parsed response plus the verbatim bytes of every backend frame as lowercase hex, in message order. It retains text-protocol rows, command tags, all RowDescription identity/type/size/typmod/format fields, structured ErrorResponse fields, ordered backend message kinds, and ReadyForQuery status. Offline regressions reparse every stored raw frame, check mismatch rejection and malformed framing, and preserve the M1 checks for valid positive/error captures, a non-idle error response, unexpected ParseComplete, duplicate errors, and startup status. Positive fixtures distinguish SQL NULL from empty text. Negative fixtures preserve PostgreSQL SQLSTATE, severity, message, source location, routine, and position where present.

The bounded `simple-query-int4-and-syntax-recovery` session records uncast and unaliased int4 literals for the minimum, maximum, zero, and positive and negative signs separated from their literals by whitespace. PostgreSQL reports the projected column name as `?column?`. It then records both incomplete unary-sign forms (`SELECT -;` and `SELECT -`), each immediately followed by a successful int4 query over the same protocol 3.0 connection. Offline validation requires the exact two distinct recovery pairs, and the live run executes all fixture cases in order on one session.

The captures were taken on 2026-12-30 from PostgreSQL 18.6 in a disposable local-only cluster using `PG_BIN=/tmp/bpg-ref/pg/bin`, UTF8, C locale, UTC, and the Python standard-library protocol 3.0 client. The PostgreSQL source release is licensed under the PostgreSQL License; no PostgreSQL or third-party implementation code is copied into this harness. This evidence covers only the listed simple Query responses and text-format single-column int4 cases. It does not establish extended protocol behavior, general SQL conformance, network/TLS/authentication behavior, concurrent session behavior, or any BloodPG behavior.
