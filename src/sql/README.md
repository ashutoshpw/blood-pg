# SQL literal subset

This independent Blood 0.0.26 package recognizes one `SELECT` containing one
signed decimal int4 literal, optional SQL whitespace, and an optional final
semicolon. It returns the signed value and PostgreSQL-style column descriptor
metadata. It does not execute statements, resolve names, accept expressions or
produce wire rows.

`ParseError.position` is a one-based UTF-8 character position. `Unsupported`
means the input is outside this package's accepted shape; its position marks
the first disqualifying token or end of input. It is not a general PostgreSQL
grammar diagnosis or a SQLSTATE mapping. `Syntax` is limited to an incomplete
unary sign after a recognized `SELECT`; its position marks the unexpected
semicolon or end of input.

## Local checks

From the package directory, use the pinned Blood 0.0.26 compiler:

```sh
blood check
blood test
```

From the repository root, run:

```sh
BLOOD="$HOME/.blood/blood" scripts/check
```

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

Empty and zero-column selects are classified as `Unsupported` because neither
produces the one int4 value and descriptor this package implements. Incomplete
unary signs are `Syntax`; the narrow parser reports the first unexpected
semicolon or end position without attempting general SQL parsing.

The implementation is original and imports no PostgreSQL or pgrust code. The
behavioral references are PostgreSQL 18.6 `src/backend/parser/parse_node.c`
(`make_const`, natural integer type selection and source positions),
`src/backend/parser/gram.y` (unary sign expression location), and
`src/include/catalog/pg_type.dat` (int4 OID 23 and four-byte length). These
files are covered by PostgreSQL's permissive PostgreSQL License; no text or
fixtures from them are copied here.
