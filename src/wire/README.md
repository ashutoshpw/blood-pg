# BloodPG wire startup decoder

This package contains the pure M1 startup decoder. `decode([u8])` returns `NeedMore` with the
total buffer size required, one typed message with its consumed byte count, or a terminal error.
The package declares no capabilities, and the caller owns buffering and transport behavior. The
decoder recognizes PostgreSQL protocol 3.0 startup messages and the exact eight-byte SSLRequest;
it does not open a socket or perform TLS. Separate test-only encoders can construct fixed response
vectors, including the one-byte SSL refusal response; they do not decide SSL policy or authenticate
a client. Parameter names and values are returned as raw bytes so client encoding belongs to a
later layer. The final `user` value must be present and non-empty, matching the PostgreSQL startup
contract.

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

The package emits PostgreSQL protocol 3.0 backend response forms without transport or session
behavior:

- `encode_int4_row_description` writes one UTF-8 text-format int4 field (OID 23, width 4, typmod
  -1, expression relation and attribute zero). The name must contain 1 to 63 UTF-8 bytes and no
  NUL.
- `encode_int4_data_row` writes one non-NULL int4 as decimal text. Its `i32` input bounds the
  value to the supported type.
- `encode_single_row_select_complete` writes `SELECT 1`.
- `encode_command_complete` writes the typed `BEGIN`, `COMMIT`, `ROLLBACK`, `CREATE TABLE`,
  `INSERT 0 n`, `UPDATE n`, `DELETE n`, and `SELECT n` completion tags. Count variants accept
  unsigned 64-bit counts and format the full value in decimal; `INSERT` always writes OID zero.
- `encode_int4_pair_row_description` writes two text-format int4 fields with caller-supplied names,
  relation OID, and attribute numbers. It validates each name as non-empty, valid UTF-8, NUL-free,
  and at most 63 bytes. Attribute inputs must fit the nonnegative signed Int16 range (0 through
  32,767); OIDs accept the full unsigned 32-bit range.
- `encode_int4_sourced_row_description` writes one text-format int4 field with caller-supplied source
  metadata. It requires a nonzero `u32` relation OID and an attribute number from 1 through 32,767,
  plus the same 1-to-63-byte UTF-8 and NUL-free name rules. It does not resolve or validate catalog
  metadata.
- `encode_int4_pair_data_row` writes exactly two non-NULL int4 values as decimal text. Both values
  are bounded by the `i32` input type.
- `encode_ready_for_query` writes the `I`, `T`, or `E` transaction status.
- `encode_syntax_error` writes severity `ERROR`, SQLSTATE `42601`, a non-empty UTF-8 message of
  at most 1,024 bytes, and an optional one-based character position. A present position must be
  from 1 through 4,294,967,295. Embedded NUL, malformed UTF-8, empty values, and over-limit inputs
  return typed errors before a frame is built.
- `encode_error_response` writes five typed forms: `MissingRelation` (`42P01`),
  `FailedTransaction` (`25P02`), `ConcurrentUpdate` (`40001`), `DeadlockDetected` (`40P01`), or
  `UniqueViolation` (`23505`).
  A missing-relation response requires a 1-to-63-byte UTF-8, NUL-free name and a one-based character
  position from 1 through 4,294,967,295. `FailedTransaction` has a fixed message and no position.
  `ConcurrentUpdate` has the fixed message `could not serialize access due to concurrent update`
  and no position. `UniqueViolation` requires a caller-supplied constraint identifier of 1 to 63
  valid UTF-8 bytes with no NUL; it emits the unique-violation message and the `n` constraint-name
  field. All forms include severity, nonlocalized severity, SQLSTATE, message, and the final
  terminator, while omitting PostgreSQL-specific source fields `F`, `L`, and `R`.

Every backend frame writes its length from the finished bounded payload. Row descriptions and
diagnostic messages use UTF-8 only; client encoding negotiation is outside this package. Error
encoders do not accept detail or hint fields. The caller selects the ReadyForQuery state and orders
ErrorResponse and ReadyForQuery. There is no parser, query loop, transaction state machine, socket,
authentication mechanism, binary format, NULL DataRow, or extended-query execution support here.

### Transaction-query response provenance

The two-column RowDescription, two-value DataRow, command tags, and original `42P01`
missing-relation and `25P02` failed-transaction ErrorResponse forms were implemented from PostgreSQL
18.6 `doc/src/sgml/protocol.sgml` sections “CommandComplete”, “DataRow”, “ErrorResponse”, and
“RowDescription”. Exact expected bytes are independent literals checked against the reviewed raw
protocol vectors in
[`tests/oracle/transaction_query_fixtures.json`](../../tests/oracle/transaction_query_fixtures.json),
captured by the standard-library client in the oracle's disposable private PostgreSQL 18.6 cluster.
Those two ErrorResponse vectors omit only the `F`, `L`, and `R` field triples and recompute the frame
length. Tests also cover the unsigned 64-bit count limit, zero counts, full int4 signed boundaries,
caller-varying OIDs and attributes, maximum names and positions, malformed UTF-8, and embedded NUL.
The M4 `ConcurrentUpdate` and `DeadlockDetected` cases are documented separately below and are not
part of that fixture file.

PostgreSQL 18.6 source and protocol documents are covered by the PostgreSQL License. No PostgreSQL
or pgrust implementation code, upstream fixture, test, or generated translation was copied. The
encoder implementation and local vector literals are original BloodPG code.

### Transaction-query encoder evidence

On 2026-12-30 with Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`):

- From `src/wire`, uncached `blood check` passed.
- From `src/wire`, uncached `blood test` and `blood test --release` each passed all 78 workspace
  tests (78 executed, 0 failed, 0 skipped, 0 refused).
- From the repository root,
  `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check`
  passed: 78 Blood tests, 44 oracle tests, 12 live fixtures, 20 transaction-query cases, 3 raw
  extended exchanges, the nine-query simple libpq replay, 11 Blood client cases, and 31 benchmark
  contract tests. The private PostgreSQL 18.6 cluster was stopped and removed.

These are local vector and harness results. They do not connect the new encoders to SQL or session
execution, add transaction semantics, or claim a standalone BloodPG server implementation.

### Test-only startup response vectors

The `encode_test_*` helpers construct deterministic bytes for PostgreSQL protocol 3.0 startup
response tests. They encode SSL refusal as one `N` byte, AuthenticationOk as an `R` frame with
authentication code zero, a bounded UTF-8 ParameterStatus `S` frame, and a synthetic fixed-width
BackendKeyData `K` frame. The tests reuse `encode_ready_for_query(.Idle)` for the final `Z` frame.

ParameterStatus names are non-empty, valid UTF-8, NUL-free, and at most 63 bytes. Values are valid
UTF-8, NUL-free, and at most 1,024 bytes; an empty value is valid. These are local bounds for the
offline helper, not claims about all PostgreSQL runtime parameters. BackendKeyData uses the fixed
synthetic bytes `01020304a1b2c3d4`, with a four-byte PID and four-byte key as used before protocol
3.2. It is not a process ID or cancellation credential. Constructing the AuthenticationOk vector
does not authenticate a client. These encoders do not inspect startup requests, own response
ordering, or establish that a server supports these behaviors.

### Startup response provenance

The bytes were independently written against PostgreSQL 18.6's
`doc/src/sgml/protocol.sgml` sections “SSLRequest”, “AuthenticationOk”, “ParameterStatus”,
“BackendKeyData”, and “ReadyForQuery”. Source behavior was checked in
`src/backend/tcop/backend_startup.c` for the one-byte SSL negotiation response,
`src/backend/libpq/auth.c` for AuthenticationOk, `src/backend/utils/misc/guc.c` for ParameterStatus,
and `src/backend/tcop/postgres.c` for BackendKeyData. PostgreSQL is distributed under the
PostgreSQL License. No PostgreSQL or pgrust code, fixtures, tests, or generated translations were
copied. The bounded encoders and vectors are original BloodPG code.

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

## M2 post-startup frontend frame decoder

`decode_frontend([u8])` and `finish_frontend([u8])` are additive APIs. They leave the existing
startup `decode`/`finish` functions and response encoders unchanged. The frontend result is
`NeedMore { minimum }`, one `Message { consumed, message }`, or a typed error. `consumed` covers
only the first complete frame, so the caller can retain pipelined bytes and invoke the decoder on
the remainder. `finish_frontend` converts only `NeedMore` into `IncompleteInput` with received and
expected byte counts after the transport reports EOF.

The supported messages are PostgreSQL simple Query (`Q`) and Terminate (`X`). The length is a
big-endian 32-bit value after the type byte; it includes its own four bytes and excludes the type
byte. Terminate must declare length 4. Query must declare at least length 5 and its body must end
with one NUL. The decoder rejects a missing final NUL and any earlier NUL, then returns the query
bytes without the terminator. An empty query is represented by a one-byte NUL body and is accepted.
Unknown message tags fail explicitly as `UnsupportedTag`. `InvalidLength` covers a declaration
below 4 or above the cap, `InvalidQueryLength` covers a Query declaration of 4, and
`InvalidTerminateLength` covers a Terminate declaration other than 4. `EmbeddedQueryNul.offset` is
a zero-based byte offset from the message type byte.

`MAX_FRONTEND_MESSAGE_LENGTH` is a local limit of 1,000,000 bytes for the declared length field
(including the four length bytes). The frame including the type byte can therefore be at most
1,000,001 bytes. The decoder rejects lengths below 4 or above that cap from the header before
waiting for the message body or allocating query storage. Other malformed lengths have specific
typed errors for Query and Terminate. `NeedMore.minimum` is 1 byte before the tag, 5 bytes before
the complete header, and the full frame size after a valid bounded header.

The tests use UTF-8 examples where useful and also prove that `0xff` is preserved unchanged. The
wire decoder does not validate UTF-8 or impose a client-encoding policy; encoding conversion and
validation belong to a later layer after negotiation. These test vectors are byte-level policy
checks, not a claim that every client encoding is UTF-8.

This simple-protocol slice does not parse or execute SQL, loop over commands, own a socket, perform
authentication, implement other frontend tags, or manage session/transaction state. The additive
extended-protocol subset below has the same boundaries. The caller must handle typed messages and
decide how to respond or close the connection.

### PostgreSQL provenance

The message framing and Query/Terminate layouts were checked against PostgreSQL 18.6's
`doc/src/sgml/protocol.sgml` sections “Messaging Overview”, “Simple Query”, Query message format,
and Terminate message format in the read-only local reference tree
`/tmp/bpg-ref/postgresql-18.6`. PostgreSQL is distributed under the PostgreSQL License. No
PostgreSQL or pgrust code, fixtures, tests, or generated translations were copied. The decoder,
error types, boundary choices, and byte vectors are original BloodPG work.

### M2 decoder evidence

Historical evidence for tested revision
`6f3125a5aa06a4fc34ac81e3322e0d6b1de01069`, captured on 2026-12-30 with Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`) in this package:

- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check` passed.
- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test` passed 25 tests (25 executed, 0 failed,
  0 skipped, 0 refused).
- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release` passed 25 tests (25 executed,
  0 failed, 0 skipped, 0 refused).

Independent literal `Q` and `X` bytes, every split before completion, pipelined consumption, EOF,
short and oversized declared lengths, Query NUL layout, invalid UTF-8 pass-through, and the exact
declared-length cap are covered. This is offline decoder evidence; it does not prove socket,
session, SQL, or live PostgreSQL behavior.

The requested repository gate also passed for that revision with
`BLOOD="$HOME/.blood/blood" PG_BIN=/tmp/bpg-ref/pg/bin scripts/check`. The gate reported 25 wire
tests from cache after the uncached package runs above, 6 SQL tests, 9 storage tests, 6 oracle
regressions, 3 live fixtures against a temporary private PostgreSQL 18.6 cluster, and 31 benchmark
tests. The cluster was stopped and removed. The benchmark gate validated deterministic synthetic
input only; it did not connect to a database or run a performance trial.

### M2 test-only startup vector evidence

Implementation tested at revision `80564cc133a785b7712eafc5053cbadc88b0ffdd`, captured on
2026-12-30 with Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`):

- From this directory, `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check` passed.
- Blood test discovery from this directory ran all 42 workspace tests uncached: 27 wire tests,
  6 SQL tests, and 9 storage tests. Both normal and release runs passed.
- From the repository root,
  `BLOOD_NO_VERDICT_CACHE=1 BLOOD="$HOME/.blood/blood" PG_BIN=/tmp/bpg-ref/pg/bin scripts/check`
  passed. It ran the 42 workspace Blood tests (27 wire, 6 SQL, 9 storage), 12 oracle unit tests,
  12 live fixtures against a temporary private PostgreSQL 18.6 cluster, seven exact int4 response
  comparisons, two syntax-position checks, and 31 benchmark tests. The cluster was stopped and
  removed.

The new startup vectors pin `N`, AuthenticationOk, a UTF-8 ParameterStatus, fixed synthetic 3.0
BackendKeyData, and idle ReadyForQuery bytes. The malformed-input tests cover empty, oversized,
NUL-containing, and invalid UTF-8 ParameterStatus fields. These are offline byte-vector checks;
they do not exercise a Blood listener, a live startup exchange, authentication, cancellation, or
SSL negotiation. A reviewed private-socket startup/session adapter and a real libpq exchange are
the next integration dependency.

## M2 extended frontend decoder

`decode_extended_frontend([u8])` and `finish_extended_frontend([u8])` are additive APIs. They do not
change the simple `decode_frontend` or startup APIs. The decoder returns `NeedMore { minimum }`, one
typed `Message { consumed, message }`, or a terminal error. It checks the header length before
waiting for a body, validates the complete frame before returning a message or an unsupported
feature, and copies only the accepted Parse query bytes. `consumed` is exactly one frame, so bytes
after it can be passed back to the decoder. `finish_extended_frontend` turns only `NeedMore` into
`IncompleteInput` after the transport reports EOF.

The supported protocol 3.0 forms are:

- Parse (`P`): empty statement name, raw query bytes, and zero parameter type OIDs.
- Bind (`B`): empty portal and statement names, zero parameter-format and parameter-value counts,
  and either zero result-format codes or one explicit text result-format code (`0`). Both forms
  select text results.
- Describe (`D`): target kind `P` and an empty portal name.
- Execute (`E`): empty portal name and maximum row count zero, which means no limit.
- Sync (`S`): exactly the empty five-byte frame.

The wire decoder does not validate query encoding, parse SQL, look up statements or portals, bind
values, execute a query, or apply transaction and Sync behavior. Valid but unsupported names,
counts, and options return `Unsupported` after their layouts are checked. Unknown tags return
`Unsupported` after a valid bounded common frame is present. Invalid lengths, missing C-string
terminators, truncated fields, bad format codes, invalid parameter lengths, and extra bytes return
`Malformed` or `InvalidLength`. Thus callers can tell a valid request outside this slice from a
broken frame.

`MAX_EXTENDED_FRONTEND_MESSAGE_LENGTH` is a local limit of 1,000,000 bytes for the declared length
field, which includes the four-byte length word and excludes the type byte. A complete frame can
therefore be at most 1,000,001 bytes. Declared lengths below four or above the cap fail from the
header before the decoder waits for a body. For valid lengths, `NeedMore.minimum` is 1 byte for an
empty input, 5 bytes until the complete type and length header, then the total frame size.

`encode_parse_complete` and `encode_bind_complete` return the empty backend `1` and `2` frames.
They only construct bytes; they do not claim that a Parse or Bind operation succeeded.

### Extended protocol provenance

Layouts and field meanings were checked against PostgreSQL 18.6 in the read-only local reference
tree `/tmp/bpg-ref/postgresql-18.6`: `doc/src/sgml/protocol.sgml` entries for Parse, ParseComplete,
Bind, BindComplete, Describe, Execute, and Sync; `src/backend/tcop/postgres.c` message dispatch and
`exec_bind_message`; and `src/backend/libpq/pqformat.c` `pq_getmsgint` integer decoding. The decoder
also follows protocol 3.0 framing: the four-byte length includes itself and not the type byte.
For Bind, the source rejects a parameter-format count greater than one unless it equals the
parameter-value count; the decoder reports that relation as a typed malformed layout before
classifying otherwise unsupported formats. In PostgreSQL 18.6,
`PQexecParams` delegates through `PQsendQueryParams` to `PQsendQueryGuts` in
`src/interfaces/libpq/fe-exec.c`; lines 1883-1884 write a result-format count of one and then the
requested format, including text (`0`). The decoder therefore treats one explicit text code as
equivalent to no result-format codes. One binary code (`1`) and every multiple-code form remain
valid but unsupported. Invalid codes and count-to-payload mismatches remain malformed.
PostgreSQL is distributed under the PostgreSQL License. These sources were consulted as behavior
references only. No PostgreSQL or pgrust source, fixtures, tests, or generated translations were
copied. Decoder logic and literal vectors are original BloodPG code.

### Extended decoder evidence and exclusions

Evidence collected on 2026-12-30 used Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`):

- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check` passed from `src/wire`.
- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test` passed 51 tests (51 executed, 0 failed,
  0 skipped, 0 refused), including 34 wire, 6 SQL, 9 storage, and 2 session tests.
- The same uncached test command with `--release` passed the same 51 tests.
- `BLOOD="$HOME/.blood/blood" PG_BIN=/tmp/bpg-ref/pg/bin BLOOD_NO_VERDICT_CACHE=1 scripts/check`
  passed: 51 Blood tests, 22 oracle tests, 12 live PostgreSQL 18.6 fixtures, seven int4 response
  comparisons, the nine-case simple-query replay, seven rejected-stream cases, and 31 benchmark
  tests. The replay compares complete ErrorResponse frames after removing only PostgreSQL-specific
  source file, line, and routine fields (`F`, `L`, and `R`); both SQL-error cases include their
  stable severity, SQLSTATE, message, position, and terminator. The private PostgreSQL cluster was
  stopped and removed. The benchmark checks validated synthetic input and did not connect to a
  database or run a performance trial.

Independent literal vectors cover all five supported frontend messages and both completion
encoders. Negative vectors distinguish unsupported valid features from malformed layouts, including
incomplete Parse OIDs, mismatched Bind format counts, invalid Bind format codes and parameter
lengths, truncated parameter bytes, invalid Describe targets, and bad Sync framing. Matching
format/value counts and one universal format code remain valid unsupported options. Tests also
cover every pre-completion split for the five supported frames, exact consumed lengths across
concatenated frames, raw non-UTF-8 query preservation, and acceptance of the exact 1,000,000-byte
declared cap.

This local one-megabyte cap is intentionally smaller than PostgreSQL's general protocol limits.
The [session adapter](../session/README.md) owns bounded unnamed statement and portal
state, execution, error recovery through Sync and response ordering. The private socket
applies a separate 4,096-byte cumulative input limit.

The explicit text result-format compatibility vectors were added from that `PQexecParams` source
observation. Exact positive vectors verify that both the default and explicit-text layouts decode
to the same `.Bind` variant; negative vectors preserve unsupported binary and multiple result
formats, plus malformed truncated result-format bytes and invalid codes. Every split point and
concatenation behavior are covered for the explicit-text form. These tests exercise only bounded
frame decoding, with no libpq replay or session behavior claim.

Evidence collected on 2026-12-30 with Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`):

- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check` passed in `src/wire`.
- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test` and the same command with `--release`
  each passed all 72 tests (72 executed, 0 failed, 0 skipped, 0 refused).
- `BLOOD="$HOME/.blood/blood" PG_BIN=/tmp/bpg-ref/pg/bin BLOOD_NO_VERDICT_CACHE=1 scripts/check`
  passed: 72 Blood tests, 34 oracle tests, 12 live PostgreSQL 18.6 fixtures, the nine-query simple
  libpq replay, the three-exchange extended oracle checks, and 31 benchmark tests. The private
  reference cluster was stopped and removed. No live libpq extended Bind exchange is claimed.

## M4 sourced int4 RowDescription and concurrent-update serialization error

`encode_int4_sourced_row_description(column_name, relation_oid, attribute_number)` encodes one
text-format int4 field with caller-supplied source metadata. It emits type OID 23, width 4, type
modifier -1, and format code 0. The column name must be 1 to 63 UTF-8 bytes with no NUL. The
relation OID must be nonzero and is accepted across the `u32` range. The attribute number must be
1 through 32,767, matching the positive signed Int16 range in RowDescription. The encoder does not
look up the relation, check that the name belongs to the supplied attribute, or validate catalog
state. The existing expression and pair encoders are unchanged, with their original byte vectors
still covered by the tests above.

`ErrorResponse.ConcurrentUpdate` encodes SQLSTATE `40001`, severity `ERROR` in both `S` and `V`,
and message `could not serialize access due to concurrent update`. It has no position and omits
PostgreSQL build-specific file, line, and routine fields (`F`, `L`, and `R`). It only constructs the
ErrorResponse frame. The caller owns transaction policy and ReadyForQuery ordering.

`ErrorResponse.DeadlockDetected` encodes SQLSTATE `40P01`, severity `ERROR` in both `S` and `V`, and
message `deadlock detected`. It only constructs these stable fields and the final terminator. It
omits `D` detail, `H` hint, `W` context, and PostgreSQL-specific `F`, `L`, and `R` fields. The
encoder does not invent process IDs, lock identities, or query text. A temporary, uncommitted
PostgreSQL 18.6 reference trace at `/tmp/tmp.pG8EoT0enK/deadlock/trace.jsonl` records `S=ERROR`,
`V=ERROR`, `C=40P01`, and `M=deadlock detected`, matching the stable fields encoded here. Reproduce
the reference capture from `main` with merged #145 using
`PG_BIN=/path/to/18.6/bin python3 tests/pg_multisession/check.py --deadlock`. The trace also has
the omitted dynamic diagnostic and source fields; this bounded vector does not claim full
diagnostic field parity or live BloodPG deadlock behavior.

### PostgreSQL provenance

The response layouts were checked against PostgreSQL 18.6 in the read-only local source tree
`/tmp/bpg-ref/postgresql-18.6`, especially `doc/src/sgml/protocol.sgml`'s RowDescription and
ErrorResponse definitions. This separate M4 trace supplies the sourced descriptor and
`ConcurrentUpdate` evidence; it does not change the original fixture provenance above. The live
descriptor vector is from the private PostgreSQL 18.6 multi-session trace at
`/tmp/bloodpg-multisession-1qxnh6ho/trace.jsonl`. Its
`SELECT value FROM bloodpg_multisession.items WHERE id = 1` result reports name `value`, relation
OID 16385, attribute 2, type OID 23, size 4, modifier -1, and text format 0. Its raw RowDescription
frame is `540000001e000176616c756500000040010002000000170004ffffffff0000`, asserted byte for byte.

The same trace records a concurrent UPDATE failure with SQLSTATE `40001`, both severity fields set
to `ERROR`, and the exact message above. PostgreSQL also includes its `nodeModifyTable.c` file,
line `2602`, and `ExecUpdate` routine fields in that reference frame. The BloodPG vector pins the
stable severity, SQLSTATE, and message fields and omits those build-specific fields as required by
the existing wire contract. The trace is an external temporary artifact and is not committed.
PostgreSQL is distributed under the PostgreSQL License. Its source and captured output were used
only as behavior references; no PostgreSQL or pgrust code, fixtures, tests, or generated
translations were copied.

### Evidence and limits

Checked on 2026-12-31 with Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`) and PostgreSQL
18.6:

- From `src/wire`, uncached `blood check` passed.
- The three new sourced-descriptor and concurrent-update byte tests passed in both normal and
  release mode (3 executed, 0 failed in each mode).
- The uncached Blood workspace test suite passed in both normal and release mode (317 executed,
  0 failed in each mode).
- From the repository root, uncached `scripts/check` passed with `PG_BIN=/tmp/bpg-ref/pg/bin`,
  including the live PostgreSQL 18.6 multi-session oracle's five schedules and expected `40001`.

The API tests establish byte construction and agreement with these selected PostgreSQL 18.6
metadata and error fields. They do not connect this encoder to concurrent BloodPG execution, prove
lock waits or transaction recovery, or validate supplied metadata against a live BloodPG catalog.

## M4 named unique-violation ErrorResponse

`encode_error_response(.UniqueViolation { constraint_name })` writes one bounded ErrorResponse
frame with severity `ERROR` in both `S` and `V`, SQLSTATE `23505` in `C`, PostgreSQL's stable
message `duplicate key value violates unique constraint "<name>"` in `M`, and the caller's raw
constraint-name bytes in `n`. The name must be non-empty valid UTF-8, contain no NUL, and be no
longer than 63 bytes. Empty, over-limit, NUL-containing, and malformed UTF-8 inputs return distinct
`EncodeError` variants before frame construction. The encoder uses the package's existing backend
frame finalizer. It does not emit detail, hint, source fields (`F`, `L`, `R`), or `ReadyForQuery`;
the caller owns response ordering and transaction status.

The byte-vector test checks the complete frame, including its tag, declared length, field order,
field terminators and final terminator. Boundary tests accept a 63-byte identifier containing a
multi-byte UTF-8 character and reject a 64-byte identifier, empty name, embedded NUL, malformed
continuation and truncated UTF-8 sequence. Existing byte-vector tests for the four prior error
forms remain in place.

### PostgreSQL provenance

The stable message was checked against PostgreSQL 18.6's
`src/backend/access/nbtree/nbtinsert.c`, which formats the name between double quotes. The `n`
field assignment was checked in `src/backend/utils/cache/relcache.c`, the ErrorResponse field
emission in `src/backend/utils/error/elog.c`, and the `ErrorResponse` field codes in
`doc/src/sgml/protocol.sgml`. The local multi-session reference contract is
`tests/pg_multisession/check.py::require_unique_violation`, which checks SQLSTATE `23505`, both
severity fields, the named constraint, and failed transaction status. PostgreSQL is distributed
under the PostgreSQL License. Source and harness behavior were consulted only as references; no
PostgreSQL or pgrust code, fixtures, tests, or generated translations were copied. The BloodPG
encoder and byte-vector tests are original.

### Evidence and limits

Checked with Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`):

- From `src/wire`, uncached `blood check` passed.
- From `src/wire`, uncached normal and release `blood test` each passed all 440 workspace tests.
- From the repository root, uncached `scripts/check` passed with
  `PG_BIN=/tmp/bpg-ref/pg/bin`; it passed 440 Blood tests, the five PostgreSQL 18.6 multi-session
  schedules, and the separate four-case unique-conflict reference run. That run's private evidence
  is `/tmp/tmp.VdgmVYxP6L/unique-conflicts/summary.json` and
  `/tmp/tmp.VdgmVYxP6L/unique-conflicts/unique-conflicts-trace.jsonl`.

This encoder constructs bytes only. It is not connected to SQL or the session scheduler, does not
prove that BloodPG detects unique conflicts or waits and rechecks after release, and does not emit
the key detail or PostgreSQL build-specific diagnostics present in live server errors. The local
PostgreSQL schedules establish reference behavior only.
