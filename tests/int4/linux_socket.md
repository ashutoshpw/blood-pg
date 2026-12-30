# Interactive Linux socket probe

`int4_probe.linux_socket.main` is a test-only process entry for one connected
private Unix socket inherited as fd 0. It has no listener. Pass exactly two
arguments: `fresh` or `reopen`, then an absolute existing private root. A fresh
root must be empty and mode `0700`. The process keeps the database lock and file
descriptors open until the client sends `X` or the connection fails.

## Local run

From the repository root, build and run the bounded Python socketpair smoke:

```sh
set -eu
build_dir=$(mktemp -d "${TMPDIR:-/tmp}/bloodpg-linux-socket.XXXXXX")
trap 'rm -rf "$build_dir"' EXIT
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build int4_probe.linux_socket.main \
  -o "$build_dir/probe"
python3 tests/int4/linux_socket_check.py "$build_dir/probe"
```

The Python controller uses only `socket`, `subprocess`, `select`, `struct`, and
other Python 3.10+ standard-library modules. It creates private temporary roots
and a local `AF_UNIX` socketpair, starts one Blood process at a time, and applies
three-second socket and five-second process timeouts. Its startup bytes are sent
in fragments; it waits for Blood to consume each partial fragment before sending
the next. Each `Q` is sent only after the previous response has arrived. The
controller sends `X` and closes the client write side only after the final
response. It then starts a separate `reopen` process and checks a SQL read.

The fixed smoke schedule creates and populates an int4 table, stages an update,
receives a missing-relation error, rolls back, and reads the old row. It then
stages and commits a second update, reads the COMMIT acknowledgment while the
socket remains open, and checks the updated row through a separate process after
reopen.

Every backend response is compared as a complete ordered list of frame tags and
bodies. This includes both startup responses, row description metadata, row
values, command tags, ReadyForQuery states, and the missing-relation SQLSTATE,
message, and position. Four offline negative controls reject a contradictory
ErrorResponse plus COMMIT, missing SELECT metadata, a wrong SELECT command tag,
and a wrong SQLSTATE. The controller fragments a Query and Terminate, waits for
the server to consume each incomplete prefix, and checks that no response arrives
early. It waits for the process to exit after the final Terminate byte while the
client write side remains open.

## Process contract

The entry uses the same Linux locked fresh/reopen file lifecycle as
[`linux.blood`](linux.blood): fresh validates an empty root, creates the private
database layout and initializes it under the exclusive lock; reopen validates
the layout and locks before opening control, WAL, or data. Both paths use
`read_reopen_locked`, prepare redo from the checked control and WAL bytes, apply
Linux repair, and restore the transaction engine from verified readback before
startup completes.

Startup is decoded incrementally with
`bloodpg.session.test_startup_step` in preauthorized synthetic-test mode. The
query loop uses `bloodpg.session.step_transaction` and accepts its simple Query
and Terminate frames. Before each SQL response, it snapshots the proposed
committed engine, reads the current files under the held lock, and builds an
int4 delta. A changed snapshot goes through `storage.linux_publish.publish`;
the complete transaction id, terminal LSN, and WAL end must match the committed
receipt before the engine advances and `send_all` writes the response. Admission
and receipt validation call the shared `int4_probe.linux.admit` and
`int4_probe.linux.require_receipt` helpers. An unchanged snapshot is still
checked against the reopened bytes before its reply. Terminate produces no
response and ends the process.

Input is capped at 8,192 bytes for the complete connection, including startup.
Output is capped at 1 MiB. Malformed or incomplete protocol input, unsupported
transactions, I/O errors, or a receipt mismatch fail the process. This entry is
not part of `scripts/check`; run the focused command above separately. The
existing `scripts/check` continues to run its staged publication and repair
instrumentation against the finite Linux entry.

## Local evidence

Environment: Linux 5.15.0-198-generic x86-64, Python 3.14.5, Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`).

| Check | Result |
|---|---|
| Private `mktemp -d` build of `int4_probe.linux_socket.main` with `BLOOD_NO_VERDICT_CACHE=1` | Built the interactive entry. |
| `python3 tests/int4/linux_socket_check.py "$build_dir/probe"` | Passed exact response checks, fragmented startup/Query/Terminate, four rejected response controls, rollback and error recovery, COMMIT acknowledgment, exit on Terminate before client shutdown, and a separate reopen read. |
| `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check` | Passed 222 Blood tests, 44 offline oracle regressions, transaction and process-ledger tests, all existing staged Linux interruption/contention/history/partial-write gates, socket/client checks, and 31 benchmark contract checks. The live PostgreSQL leg was skipped because `PG_BIN` was unset. |

The direct socket smoke and the full shared check are separate runs. The shared
check's staged probes retain their existing hook boundaries in `linux.blood`.
The staged builder adjusts the shared admission helper arguments in its private
copy so the finite interruption probe can still add its repair instrumentation.

## Provenance and limits

`linux_socket.blood` is original BloodPG test code and reuses the repository's
session, Linux file, redo, repair, delta, and publication APIs. The Python
controller is original test code using only the Python standard library. The
Blood 0.0.26 standard-library and local API signatures were checked with
`blood guide std` and `blood map` for the used `std.os`, `std.bytes.Bytes`,
session, Linux file, repair, delta, and publish APIs. No pgrust code, foreign
fixtures, generated translation, network service, real credentials, production
data, or secret is used.

This verifies the selected successful local syscalls, exact response ordering,
and one synthetic transaction/reopen history on this host. It does not test the
socket entry's SSL-refusal branch or input-limit rejection, concurrent clients,
spontaneous short I/O, syscall fault injection, process interruption, a host
crash, storage-device failure, or power loss. It does not add authentication,
a listener, TCP, production recovery policy, or a durability guarantee.
