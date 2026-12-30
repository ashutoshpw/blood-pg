# PostgreSQL 18.6 oracle

`check` is an executable Python 3.10+ standard-library harness. It validates the checked-in JSON protocol fixtures, proves that both the tool-version guard and descriptor comparator reject a deliberately changed value, and runs offline protocol regressions for valid and malformed transcripts. The offline check runs without a PostgreSQL installation:

```sh
tests/oracle/check --offline
```

To exercise the fixtures against a real PostgreSQL server, point `PG_BIN` at an unmodified PostgreSQL 18.6 installation:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin tests/oracle/check --live
```

The live check first guards `postgres`, `initdb`, and `pg_ctl` versions. It creates a new trust-authenticated cluster and Unix socket in a mode-0700 temporary directory, disables TCP listeners, fixes locale, encoding, and timezone, connects with a small PostgreSQL protocol 3.0 client, checks the server's own version fields, then stops and removes the cluster. It never uses an ambient server, fixture database, user data, or network endpoint. A version mismatch or fixture difference is a failure and includes the actual protocol capture.

`fixtures.json` stores exact text-protocol rows, SQL command tags, all RowDescription identity/type/size/typmod/format fields, structured ErrorResponse fields, ordered backend message kinds, and ReadyForQuery status. Startup must finish idle; each fixture must also finish idle. The offline regressions cover valid positive/error captures, a non-idle error response, unexpected ParseComplete, duplicate errors, and startup status. Positive fixtures distinguish SQL NULL from empty text. Negative fixtures preserve PostgreSQL SQLSTATE, severity, message, source location, routine, and position where present. Cases are sourced from PostgreSQL 18.6 under the environment recorded in the fixture. The PostgreSQL source release is licensed under the PostgreSQL License; no PostgreSQL or third-party implementation code is copied into this harness.

The initial fixture set is deliberately narrow: one typed projection with a NULL and two deterministic errors. It establishes reference-capture mechanics only, not PostgreSQL compatibility or any BloodPG behavior. Extend it only with reviewed reference observations and stable environment settings.
