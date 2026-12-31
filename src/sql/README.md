# SQL parser subset

This independent Blood 0.0.26 package provides `parse_int4_select` and the
typed `parse_statement` API. It recognizes one statement, optional SQL
whitespace, and an optional final semicolon. It returns syntax data only: it
does not execute statements, resolve names, validate catalog state, or produce
wire rows.

## Accepted statements

`parse_statement` accepts:

- `BEGIN`, `COMMIT`, or `ROLLBACK`.
- `CREATE TABLE relation (first_column int4, second_column int4)` with exactly
  two columns.
- `INSERT INTO relation (first_column, second_column) VALUES (int4, int4)` with
  one row and two explicit columns.
- `SELECT column, column FROM relation` or `SELECT * FROM relation`.
- `UPDATE relation SET column = int4 WHERE column = int4` with one assignment
  and one equality predicate.
- `DELETE FROM relation WHERE column = int4` with one equality predicate.
- `SELECT` with one signed decimal int4 literal, delegated to the existing
  `parse_int4_select` implementation.

Identifiers and values are read from tokens, not fixture-specific strings.
Unquoted identifiers use ASCII letters or `_` initially, then ASCII letters,
digits, `_`, or `$`; names fold to ASCII lowercase. The scanner rejects
PostgreSQL 18.6 `RESERVED_KEYWORD` and `TYPE_FUNC_NAME_KEYWORD` words, plus this
grammar's command/type words, as bare names. Identifiers are limited to 63
ASCII bytes; longer names are rejected instead of being truncated. Quoted and
non-ASCII identifiers, comments, qualified names,
constraints, aliases, expressions, extra columns or assignments, multi-row
inserts, extra predicates, and multi-statement input are outside this subset.
The table definition accepts only the `int4` type spelling.

## Public AST and errors

`Statement` has transaction variants plus `CreateTable`, `Insert`, `SelectFrom`,
`SelectInt4`, `Update`, and `Delete` payloads. `SelectProjection` distinguishes
the two-column list from `*`. `Identifier` stores its folded name and original
one-based character position. Every relation identifier therefore retains the
source position needed by a downstream analyzer to report a missing-relation
42P01 error. `Int4Literal` stores the signed value and the start position of
its digit token. The two column types in `CreateTable` are implicit int4 by
construction.

`ParseError.position` is a one-based UTF-8 character position. `Unsupported`
means the input is outside this package's accepted shape; its position marks
the first disqualifying token or end of input. It is not a general PostgreSQL
grammar diagnosis or SQLSTATE mapping, and its `diagnostic` is `None`. DML
integer overflow is `Unsupported`, including positive `2147483648` and
negative `-2147483649`; `-2147483648` is accepted. DML integer tokens attached
to an identifier-start character are also rejected. `Syntax` remains limited
to an incomplete unary sign after a recognized literal `SELECT`; its typed
`SqlDiagnostic` carries SQLSTATE `42601`, the English C-locale message, and the
same one-based position. No second grammar pass is performed.

## Concurrent statement API

`parse_concurrent_statement` is an additive syntax-only API for bounded
multi-session transaction schedules. It returns `ConcurrentStatement` and does
not change the existing `Statement` AST or `parse_statement` behavior.

The accepted forms are:

```sql
BEGIN
BEGIN ISOLATION LEVEL READ UNCOMMITTED
BEGIN ISOLATION LEVEL READ COMMITTED
BEGIN ISOLATION LEVEL REPEATABLE READ
COMMIT
ROLLBACK
SELECT column FROM [schema.]relation [WHERE column = int4] [ORDER BY column]
SELECT first_column, second_column FROM [schema.]relation [WHERE column = int4] [ORDER BY column]
UPDATE [schema.]relation SET column = int4 WHERE column = int4 [AND column = int4]
```

Names use the existing ASCII identifier, keyword, case-folding, 63-byte, and
position rules. `QualifiedRelation` stores the optional schema and relation as
separate `Identifier` values. `ConcurrentProjection` has bounded one- and
two-column forms. `Int4ColumnValue` carries an identifier and signed int4
literal. `ConcurrentSelect` carries an optional one-equality filter and one
optional order column. `ConcurrentUpdate` carries one assignment and one or
two equality predicates; only `AND` joins the predicates. `IsolationLevel`
preserves the requested Read Uncommitted, Read Committed, or Repeatable Read
spelling, leaving semantic normalization to a later layer.

Only one optional final semicolon is accepted. `ORDER BY` accepts one bare
column, with PostgreSQL's default ascending direction; explicit direction,
multiple sort keys, `SELECT *`, aliases, quoted or non-ASCII names, comments,
expressions, other comparisons, `OR`, more than two update predicates,
unsupported isolation levels, multi-part qualification, and trailing or
multiple statements are rejected as `Unsupported`. This API does not parse
DDL or setup statements, resolve names, execute statements, or prove
concurrency behavior. Its grammar is implemented in original Blood and its
tests use varied names and values rather than copied schedule fixtures. The
behavioral reference remains PostgreSQL 18.6 as recorded under Oracle evidence
and provenance below.

Run the focused parser tests from the repository root with:

```sh
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test -k 'sql.concurrent'
```

## Local checks

From the package directory, use the pinned Blood 0.0.26 compiler:

```sh
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release
```

From the repository root, run:

```sh
BLOOD="$HOME/.blood/blood" PG_BIN=/tmp/bpg-ref/pg/bin \
  BLOOD_NO_VERDICT_CACHE=1 scripts/check
```

## Concurrent parser validation

On 2026-12-31, using Blood 0.0.26, the additive parser passed these uncached
checks:

```sh
cd src/sql
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check
```

From the repository root:

```sh
"$HOME/.blood/blood" guide std
"$HOME/.blood/blood" map src/sql/statement.blood --sig --kind fn --limit 35
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test -k 'sql.concurrent'
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test -k 'sql.'
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

`blood check` passed. The concurrent parser selection passed 5/5 tests, all SQL
tests passed 20/20, and the normal and release workspace suites each passed
301/301. The uncached repository check exited 0 with all 301 Blood tests,
PostgreSQL 18.6 oracle checks, all five PostgreSQL multi-session schedules,
three multi-session lifecycle controls, and the existing Linux and benchmark
contract checks passing. These results validate parser syntax and existing
repository checks only; no concurrent BloodPG execution was exercised.

On 2026-12-30, Linux x86-64 with Blood `0.0.26 (#9278c48e, store vintage
#33f2e756)`, `blood check` passed, `blood test` and `blood test --release` each
passed all 81 workspace tests, and `blood test -k 'sql.'` passed all 15 SQL
tests. The full uncached `scripts/check` passed those 81 Blood tests, 44 oracle
regressions, 12 live simple fixtures, 20 transaction-query cases, 3 extended
exchanges, reference and Blood libpq checks, the Blood client and socket checks,
and 31 benchmark contract tests. Its PostgreSQL 18.6 private cluster was
stopped and removed. No performance trial was run.

## Oracle evidence and provenance

The local behavioral oracle was PostgreSQL 18.6 from
`/tmp/bpg-ref/pg/bin`, started only in a private temporary data directory and
Unix socket with `listen_addresses` empty. The query

```sql
SELECT pg_typeof(2147483647)::text,
       pg_typeof(-2147483648)::text,
       pg_typeof(2147483648)::text,
       pg_typeof(-2147483649)::text;
```

returned `integer|integer|bigint|bigint`. PostgreSQL 18.6 accepted the int4
casts for `-2147483648`, `-2147483647`, `0`, and `2147483647`; casts of
`2147483648` and `-2147483649` to int4 failed with SQLSTATE `22003` (`integer
out of range`). The minimum literal is therefore handled as int4 even though
its unsigned magnitude exceeds the positive int4 maximum.

A local libpq query of `SELECT -2147483648` reported the descriptor fields in
this order: name, relation OID, attribute number, type OID, type length,
typmod, format code. The returned values were
`?column?|0|0|23|4|-1|0`, matching `int4_descriptor()`.

## PostgreSQL 3.0 protocol classification evidence

PostgreSQL 18.6 was queried over a private Unix socket with a small local
standard-library client that sent protocol 3.0 startup and simple Query
messages. The response message tags were:

| Query | Backend messages | Relevant response |
|---|---|---|
| empty or whitespace only | `I Z` | EmptyQueryResponse, then idle ReadyForQuery |
| `SELECT` or `SELECT;` | `T D C Z` | zero-field RowDescription, zero-column DataRow, `SELECT 1`, then idle |
| `SELECT +;` or `SELECT -;` | `E Z` | SQLSTATE `42601`, position 9, then idle |
| `SELECT +` | `E Z` | SQLSTATE `42601`, position 9, then idle |
| `SELECT +   ` | `E Z` | SQLSTATE `42601`, position 12, then idle |
| `SELECT + ;` | `E Z` | SQLSTATE `42601`, position 10, then idle |
| `SELECT -  ;` | `E Z` | SQLSTATE `42601`, position 11, then idle |

For all semicolon cases, the server's `M` field was exactly `syntax error at
or near ";"`. For end-of-input cases, including three trailing spaces, it was
exactly `syntax error at end of input`. A fresh PostgreSQL 18.6 cluster with
`LC_ALL=C`, `LANG=C`, `--locale=C`, UTF-8, TCP disabled, a mode-0700 private
temporary data directory and Unix socket produced these raw ErrorResponse
fields:

| Query | SQLSTATE (`C`) | Message (`M`) | Position (`P`) |
|---|---|---|---:|
| `SELECT +;` | `42601` | `syntax error at or near ";"` | 9 |
| `SELECT -;` | `42601` | `syntax error at or near ";"` | 9 |
| `SELECT +` | `42601` | `syntax error at end of input` | 9 |
| `SELECT -` | `42601` | `syntax error at end of input` | 9 |
| `SELECT +   ` | `42601` | `syntax error at end of input` | 12 |
| `SELECT -   ` | `42601` | `syntax error at end of input` | 12 |
| `SELECT + ;` | `42601` | `syntax error at or near ";"` | 10 |
| `SELECT -  ;` | `42601` | `syntax error at or near ";"` | 11 |
| `  SELECT + ;` | `42601` | `syntax error at or near ";"` | 12 |
| `  SELECT -   ` | `42601` | `syntax error at end of input` | 14 |

Empty and zero-column selects are classified as `Unsupported` because neither
produces the one int4 value and descriptor this package implements. Incomplete
unary signs are `Syntax`; the narrow parser reports the first unexpected
semicolon or end position without attempting general SQL parsing.

The parser implementation is original Blood and imports no PostgreSQL or
pgrust code. The SQL subset is scoped to the project's local transaction trace
shapes, with hand-written varied-name, boundary, and rejection tests; the
package does not load or embed the oracle fixture file. The behavioral
reference is the unmodified PostgreSQL 18.6 source release, built from the
archive and SHA-256 recorded in `docs/testing.md`. The SQLSTATE,
English message and positions above were captured from its private server's
protocol ErrorResponse. Existing type behavior also follows PostgreSQL 18.6
`src/backend/parser/parse_node.c` (`make_const`, natural integer type
selection and source positions), `src/backend/parser/gram.y` (unary sign
expression location), `src/include/catalog/pg_type.dat` (int4 OID 23 and
four-byte length), `src/include/parser/kwlist.h` (keyword classes), and
`src/backend/parser/gram.y` (`ColId` name classification).
PostgreSQL source is covered by the PostgreSQL License; no PostgreSQL or
third-party implementation text, code or fixtures are copied here.
