# BloodPG wire startup decoder

This package contains the pure M1 startup decoder. `decode([u8])` returns `NeedMore` with the
total buffer size required, one typed message with its consumed byte count, or a terminal error.
The package declares no capabilities, and the caller owns buffering and transport behavior. The
decoder recognizes PostgreSQL protocol 3.0 startup messages and the exact eight-byte SSLRequest;
it does not open a socket, perform TLS, or send an SSL refusal byte. Parameter names and values are
returned as raw bytes so client encoding belongs to a later layer. The final `user` value must be
present and non-empty, matching the PostgreSQL startup contract.

The accepted startup body is capped at 10,000 bytes after the four-byte length word, so the largest
declared packet length is 10,004 bytes. Lengths are validated before the decoder waits for the full
body or allocates parameter values. Only protocol 3.0 is accepted; protocol minor negotiation,
GSS, cancel requests, authentication and database-default handling remain outside this package.

## Local checks

From the repository root:

```sh
BLOOD="$HOME/.blood/blood" scripts/check
```

For only this package:

```sh
"$HOME/.blood/blood" check
"$HOME/.blood/blood" test
```

Run the package commands from `src/wire`.

## Provenance

Behavior was checked against PostgreSQL 18.6 source and protocol documentation in the local,
read-only reference tree `/tmp/bpg-ref/postgresql-18.6`:

- `src/backend/tcop/backend_startup.c` for startup length checks, SSLRequest recognition, protocol
  version handling, parameter termination and the required non-empty user.
- `src/include/libpq/pqcomm.h` for `MAX_STARTUP_PACKET_LENGTH` and `NEGOTIATE_SSL_CODE`.
- `doc/src/sgml/protocol.sgml` for the SSLRequest and StartupMessage layouts.

PostgreSQL is distributed under the PostgreSQL License. These files were consulted as behavioral
references only; no PostgreSQL or pgrust source, fixtures, tests or generated translations were
copied. Decoder implementation and test vectors are original BloodPG code.

## Evidence and open contract

Evidence captured on 2026-12-30 with Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`):

- From this directory, `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test` and the same command
  with `--release` each passed all 12 tests (12 executed, 0 failed, 0 skipped, 0 refused).
- From the repository root, `BLOOD="$HOME/.blood/blood" scripts/check` passed. It checked this
  package and reported the SQL, storage, oracle and benchmark slices as planned only.
- `blood map --sig std/bytes.blood` and the package map confirmed the standard byte helpers and
  decoder signatures used here.

No differential startup transcript artifact is retained yet. The decoder preserves duplicate
parameters in input order; interpretation of duplicate settings, database defaulting, encoding
validation and SSL transport policy remain adapter or session contracts.

### Intentional M1 compatibility differences

These are intentional exclusions from the M1 PostgreSQL 18.6 compatibility scope pending M2. The
decoder keeps two strict checks even though a private Unix socket review observed looser behavior:

- **SSLRequest length:** expected in M1 is exactly 8 bytes; a 9-byte request containing code
  `80877103` and `x` returns `InvalidSslRequestLength`. The PG 18.6 observation was a one-byte `N`
  response to that 9-byte request.
- **Startup terminator:** expected in M1 is a final NUL after the parameter pairs. The packet
  `user\0alice\0database\0appdb\0x` has both value NULs but no final packet NUL, so M1 returns
  `MissingStringTerminator`. The PG 18.6 observation was that this packet reached `AuthenticationOk`.

Both observed differences are recorded from the review's private-socket run and were not reproduced
independently in this worktree. Regression vectors preserve the strict M1 behavior.

## M2 response encoders

The package now also emits five PostgreSQL protocol 3.0 backend response forms without transport
or session behavior:

- `encode_int4_row_description` writes one UTF-8 text-format int4 field (OID 23, width 4, typmod
  -1, expression relation and attribute zero). The name must contain 1 to 63 UTF-8 bytes and no
  NUL.
- `encode_int4_data_row` writes one non-NULL int4 as decimal text. Its `i32` input bounds the
  value to the supported type.
- `encode_single_row_select_complete` writes `SELECT 1`.
- `encode_ready_for_query` writes the `I`, `T`, or `E` transaction status.
- `encode_syntax_error` writes severity `ERROR`, SQLSTATE `42601`, a non-empty UTF-8 message of
  at most 1,024 bytes, and an optional one-based character position. A present position must be
  from 1 through 4,294,967,295. Embedded NUL, malformed UTF-8, empty values, and over-limit inputs
  return typed errors before a frame is built.

Every backend frame writes its length from the finished bounded payload. Row descriptions and
diagnostic messages use UTF-8 only; client encoding negotiation is outside this package. The
syntax encoder omits optional PostgreSQL `F`, `L`, and `R` source fields because those identify a
particular backend build. It also does not accept detail or hint fields. The caller must provide
the SQL diagnostic and character position, select the correct ReadyForQuery state, and order
ErrorResponse and ReadyForQuery. There is no parser, query loop, transaction state machine, socket,
authentication, binary format, NULL DataRow, or extended-query support here.

### PostgreSQL 18.6 reference evidence

Captured on 2026-12-30 from `/tmp/bpg-ref/pg/bin` in a disposable UTF-8 cluster under
`/tmp/bloodpg-m2-wire.WhGvNG`; `listen_addresses` was empty and the client used only a private Unix
socket. A small Python standard-library client sent protocol 3.0 startup and simple Query messages.
The source protocol layouts were also checked in
`/tmp/bpg-ref/postgresql-18.6/doc/src/sgml/protocol.sgml`. The PostgreSQL source release is covered
by the PostgreSQL License. No PostgreSQL or pgrust implementation code, fixtures, or generated
translations were copied; the test vectors below were written as independent literals.

Observed complete messages for `SELECT -2147483648` were:

```text
T 540000002100013f636f6c756d6e3f00000000000000000000170004ffffffff0000
D 440000001500010000000b2d32313437343833363438
C 430000000d53454c454354203100
Z 5a0000000549
```

`SELECT 2147483647` returned `D 440000001400010000000a32313437343833363437`. Both descriptor frames
reported int4 OID 23, four-byte width, typmod -1, and text format. `SELECT 42 AS "é"` returned a
RowDescription whose field name bytes were `c3a9`, confirming the UTF-8 name encoding.

For `SELECT +`, PostgreSQL returned SQLSTATE `42601`, message `syntax error at end of input`,
position 9, then idle ReadyForQuery. Its ErrorResponse also contained `F=scan.l`, `L=1228`, and
`R=scanner_yyerror`; the encoder deliberately emits only the stable required fields. For
`SELECT 'é' +`, PostgreSQL reported position 13. The query has 12 Unicode characters and 13 UTF-8
bytes, so this confirms that the protocol position is a character index. The test vectors pin
required ErrorResponse fields, UTF-8 message bytes, omitted positions, position 9, position 3, and
the maximum accepted position.

On 2026-12-30 with Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`), package check passed and
all 17 package tests passed uncached in both normal and release modes. The repository
`scripts/check` also passed with `BLOOD="$HOME/.blood/blood"` and
`PG_BIN=/tmp/bpg-ref/pg/bin`.

During delivery, `origin/main` advanced to `b54cea122d64c75de0ad7f787c8f5ee7c023627d` with the
benchmark-only merge of PR #5; its diff did not include `src/wire`. The feature branch remains
based on the requested `7f9376192bd6074bc1335476f9d44349396438db`. An uncached `scripts/check` on a
temporary no-commit merge of current `origin/main` and this feature also passed, including all 31
benchmark tests; that merge was aborted afterward.
