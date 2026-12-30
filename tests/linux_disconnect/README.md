# Linux client write EOF and COMMIT acknowledgment

This focused controller uses the merged frame helpers in
[`tests/int4/linux_socket_check.py`](../int4/linux_socket_check.py) and the
private process, file-layout, and failure-artifact helpers in
[`tests/linux_socket_interrupt/check.py`](../linux_socket_interrupt/check.py).
It launches the unmodified `int4_probe.linux_socket.main` entry as the direct
child with one end of a private Unix `socketpair` inherited as fd 0.

## Run

From the repository root on Linux with the pinned Blood 0.0.26 compiler:

```sh
set -eu
build_dir=$(mktemp -d "${TMPDIR:-/tmp}/bloodpg-linux-disconnect.XXXXXXXX")
trap 'rm -rf "$build_dir"' EXIT
BLOOD="${BLOOD:-$HOME/.blood/blood}"
BLOOD_NO_VERDICT_CACHE=1 "$BLOOD" build int4_probe.linux_socket.main \
  --offline -o "$build_dir/probe"
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/linux_disconnect -p 'test_*.py' -v
PYTHONDONTWRITEBYTECODE=1 python3 tests/linux_disconnect/check.py "$build_dir/probe"
```

Each SQL request is sent only after the previous complete backend response is
read. There are no sleeps or stop-event timing assumptions. Socket draining and
child reaping have three-second and five-second bounds. The controller explicitly
calls `shutdown(SHUT_WR)`, drains actual backend bytes until socket EOF, and
checks that every drained byte belongs to a complete frame.

## Schedules and acknowledgment boundary

1. A fresh private root creates `items`, inserts `(7, 70)`, updates it to `99`
   inside a transaction, and receives the exact `COMMIT` plus
   `ReadyForQuery(I)` response. The files are recorded after that client-observed
   acknowledgment. The first later SQL reopen can repair the derived data file
   from WAL, so a second reopen establishes and checks the stable full data
   image used by the remaining schedules.
2. One reopened child begins a transaction and stages `UPDATE ... = 55`, then
   the client half-closes without sending COMMIT. The controller drains to EOF,
   requires no additional backend frame and requires the direct child to exit
   with the socket entry's protocol EOF error. Control, WAL, and all 65,536 data
   bytes stay equal to the stable `99` image. A separate SQL process reads `99`.
3. Another child stages `UPDATE ... = 66` and receives a COMMIT Query frame one
   byte short: the final NUL byte is omitted while the original frame length is
   retained. After client write EOF, no COMMIT response may appear, the exact
   protocol EOF exit is required, and the complete stable `99` image must remain.
   A separate SQL process reads `99` again.
4. A final child stages `UPDATE ... = 77`, sends a complete COMMIT Query, then
   half-closes without sending `X` or first reading the reply. The acknowledgment
   is marked in-flight at write EOF. The controller drains through socket EOF
   and only records it as client-observed after reading exactly
   `CommandComplete("COMMIT")` followed by `ReadyForQuery(I)`. The process then
   exits with the expected protocol EOF error. Two separate SQL processes both
   read `77`; their complete 65,536-byte data images, control files, and WAL
   files must match byte-for-byte. The acknowledgment enters the ledger before
   the controller waits for or validates the child outcome. An unexpected child
   status remains fatal, and failure artifacts retain the already observed ack.

After the complete COMMIT, the WAL must strictly grow while preserving the
entire previously certified WAL prefix. A longer replacement WAL does not pass.

The CLI reports the typed Blood error module, not its variant. The test expects
exactly `blood failure: int4_probe.linux_socket.Error` for this path. In the
source, the only error raised after the fully consumed startup and query stream
in these schedules is `UnexpectedEof` when the fd read returns zero. Storage
and publication errors have different error modules and are explicitly rejected
by negative controls. The controller does not start another SQL process after
any other child outcome, so an uncertain I/O root is never reopened.

Eight negative controls reject missing, partial, wrong-tag and wrong-status
COMMIT replies; clean exit and signal exit in place of protocol EOF; storage and
publication errors mislabeled as protocol EOF; and a partial backend frame.
Python unit tests also verify complete frame parsing and detect one-byte drift
at the end of the full derived-data image.

## Failure evidence and limits

On failure, the reused interruption helper retains a private `0700` workspace
and writes `0600` raw requests, drained responses, stdout, stderr, child status,
scenario events, acknowledgment ledger, and full control/WAL/data snapshots.
Passing runs remove their private workspace.

The first implementation run found that the first separate reopen repairs the
derived data image even though certified control and WAL bytes stay unchanged.
The final schedule establishes a recovered `99` image first, then requires full
byte stability for subsequent `99` reopens, both incomplete-COMMIT cases, and
the two post-COMMIT `77` reopens.

This is process and local socket evidence on a running Linux host. It does not
test TCP, concurrent clients, spontaneous short I/O, storage fault injection,
power loss, or a reply lost after publication. The complete-Q schedule observes
the full reply while draining after write EOF; it does not force an incomplete
or lost reply. The result does not establish hardware or power-loss durability.
The test uses synthetic int4 rows, private temporary files, Python 3.10+
standard-library modules, and original BloodPG code. It uses no pgrust code,
foreign fixtures, generated translations, production endpoint, user data, real
secret, or paid service.

## Recorded local evidence

Environment: Linux 5.15.0-198-generic x86-64, pinned Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`), Python 3.14.5, 2026-12-30.

| Check | Result |
|---|---|
| Private offline build of `int4_probe.linux_socket.main` | Built the original entry from this checkout. |
| `PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tests/linux_disconnect -p 'test_*.py' -v` | 13 tests passed, including frame truncation, error classification, retained-ack ordering, WAL-prefix, and full-image drift controls. |
| `PYTHONDONTWRITEBYTECODE=1 python3 tests/linux_disconnect/check.py "$build_dir/probe"` | Passed all three half-close schedules, exact child outcomes, stable full data images, and 8 negative controls. |
| `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check` | Passed the uncached shared suite, including 222 Blood tests and offline Linux, transaction, oracle, and benchmark checks. `PG_BIN` was unset, so live PostgreSQL checks were not run. |

This focused controller is not added to the shared `scripts/check` gate in this
slice. The shared check validates the unchanged repository gate separately.
