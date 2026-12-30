# Linux libpq transaction driver check

This focused check uses the public `PQexec` API from the PostgreSQL 18.6
installation named by `PG_BIN`. Each libpq connection goes to a private,
one-client `AF_UNIX` listener. The listener forwards the accepted descriptor
to the unmodified `int4_probe.linux_socket.main` process as fd 0. The first
process uses `fresh`; after `PQfinish` and process exit, a second process uses
`reopen` and receives a new libpq connection. The data root and both socket
directories are private temporary directories with mode `0700`.

The first simple-query session creates and populates an int4 table, checks
`PQtransactionStatus()` after BEGIN, UPDATE, a missing-relation error, the
failed-transaction error, ROLLBACK and COMMIT, and checks each command tag. It
checks the missing relation's SQLSTATE `42P01`, message and position `15`, and
the failed transaction's `25P02` message. SELECT checks include field names,
relation OID, attribute numbers, int4 type OID/size/modifier, text format and
row values. After COMMIT and `PQfinish`, the separate `reopen` process must
read the committed value.

All SQL calls use `PQexec`, which sends simple Query messages. This check makes
no extended-query claim. Connection setup pins libpq to the library directory
reported by the same `PG_BIN/pg_config`, requires libpq and the synthetic
server to report 18.6, and forces protocol 3.0. libpq's ambient `PG*`
environment is cleared in the client process; connection parameters point only
at the temporary Unix socket. No TCP listener is created. The driver child,
socket accept and Blood child all have explicit timeouts, and the controller
reaps both client and server processes.

## Run

Build the unmodified interactive entry, run the focused live check, and run
its offline validator regressions:

```sh
set -eu
build_dir=$(mktemp -d "${TMPDIR:-/tmp}/bloodpg-linux-libpq.XXXXXX")
trap 'rm -rf "$build_dir"' EXIT
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build int4_probe.linux_socket.main \
  -o "$build_dir/probe"
PG_BIN=/tmp/bpg-ref/pg/bin python3 tests/linux_libpq/check.py "$build_dir/probe"
python3 -m unittest discover -s tests/linux_libpq
```

The offline tests use only Python 3.10+ standard-library `unittest` and fake
libpq result objects. They call the same `_command`, `_select` and `_error`
validation functions used after `PQexec`, with one valid response for each
path and 17 one-field changes across result status, command tag, transaction
status, SELECT metadata and values, and both errors' SQLSTATE, message and
position. Removing a comparison from one of those live validation functions
makes its corresponding fake-result test fail. The tests do not load libpq or
start the Blood probe.

Supervisor tests check that a failed client and failed probe are both reported,
that client and probe timeout outcomes are both retained, and that probe
timeout output is preserved after the child is killed and reaped. The focused
check also has a manual dual-failure control using `/usr/bin/false` as the
probe executable.

## Local evidence

Environment: Linux `5.15.0-198-generic` x86_64, Python 3.14.5, Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`), PostgreSQL/libpq 18.6. Source base:
`f39dc1bf8aa68d76ba615a945212dff1d3644684`.

- Built `int4_probe.linux_socket.main` with
  `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build int4_probe.linux_socket.main -o "$build_dir/probe"`.
- `PG_BIN=/tmp/bpg-ref/pg/bin python3 tests/linux_libpq/check.py "$build_dir/probe"` passed both one-shot connections.
- `python3 -m unittest discover -s tests/linux_libpq` passed 12 tests, including valid fake results and one-field changes through the live command, row and error validators, plus client/probe failure and timeout outcomes.
- `PG_BIN=/tmp/bpg-ref/pg/bin python3 tests/linux_libpq/check.py /usr/bin/false` failed as expected and reported both child outcomes: libpq client exit 1 after socket closure and Blood probe exit 1.
- `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check` passed: 222 Blood tests, 44 oracle regressions, 12 live simple fixtures, 20 live transaction queries, the existing live extended and libpq checks, and 31 benchmark contract checks. That shared script does not invoke this new directory; the focused command above is its separate live gate.

## Provenance and limits

The Blood engine and Linux socket process are original BloodPG code from
`tests/int4/linux_socket.blood` and its existing session, storage and wire
modules. The Python harness is original test code. It uses only Python's
standard library plus the repository's `tests/oracle/libpq_live.py` ctypes
bindings, result capture and version guards. PostgreSQL 18.6, licensed under
the PostgreSQL License, supplies only the pinned libpq shared library and
behavioral version constants. The test does not copy PostgreSQL or pgrust
code, fixtures or generated translations.

This proves only the selected SQL and transaction sequence through one local
test process per connection on the current host. It does not test extended
query messages, parameters, authentication, TLS, TCP, concurrent clients,
general SQL conformance, crash or power-loss durability, a standalone server,
or production endpoints and data. The live check is separate from
`scripts/check`; it does not modify shared CI or shared test wiring.
