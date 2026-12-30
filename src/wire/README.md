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
