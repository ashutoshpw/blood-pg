# Linux COMMIT reply loss

This focused Linux test runs the unmodified `int4_probe.linux_socket.main`
through two private Unix socketpairs. The Python controller has distinct client,
relay, and probe socket endpoints; it does not patch or instrument the Blood
entry.

## Run

From the repository root with the pinned Blood 0.0.26 compiler:

```sh
set -eu
build_dir=$(mktemp -d "${TMPDIR:-/tmp}/bloodpg-reply-loss-build.XXXXXXXX")
trap 'rm -rf "$build_dir"' EXIT
BLOOD="${BLOOD:-$HOME/.blood/blood}"
BLOOD_NO_VERDICT_CACHE=1 "$BLOOD" build int4_probe.linux_socket.main \
  --offline -o "$build_dir/probe"
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/linux_reply_loss -p 'test_*.py' -v
python3 tests/linux_reply_loss/check.py "$build_dir/probe"
```

Each socket operation has a three-second timeout and each probe reap has a
five-second timeout. The response reader caps evidence at 64 KiB. Successful
runs remove their private workspace. On failure, the controller retains a
private workspace and writes a mode `0600` raw evidence set beneath its mode
`0700` `failure-evidence` directory. It records client requests, backend and
client response bytes, relay-delivered bytes, child output/status, file images,
and the client ledger without serializing environment values.

## Schedule and separate observations

For each delivery mode, a fresh root runs this sequence through one
`int4_probe.linux_socket.main` child:

1. Create `items`, insert `(7, 60)`, update it to `70` in an explicit
   transaction, and deliver the complete baseline `COMMIT` reply. A following
   SQL `SELECT` confirms `(7, 70)` before the next transaction.
2. Stage `UPDATE items SET value = 99` and verify that the uncommitted update
   has not changed control, WAL, or data bytes.
3. Send `COMMIT` to the probe. The relay first reads and validates the actual
   complete backend `CommandComplete("COMMIT")` plus
   `ReadyForQuery("I")` response. It then runs one of three deliveries:
   complete response (control), zero bytes, or only `CommandComplete` followed
   by client EOF.
4. For the two loss modes, after client EOF the relay sends a separate
   `Terminate` to the backend socket so the probe can exit cleanly. The client
   cannot see or ledger that relay-generated request. The complete response
   was already received by the relay before it chose to drop bytes.
5. Before dirtying files, start a separate clean `reopen` probe process and
   issue an actual SQL `SELECT`. It must return `(7, 99)`; its control and WAL
   bytes must match the post-COMMIT image, and its complete data image becomes
   the undamaged recovery reference.
6. Replace only the derived data image with a deterministic private byte
   pattern. Start two more distinct `reopen` probe processes, each issuing an
   actual SQL `SELECT`. Both must return `(7, 99)`. Compare every repaired data
   byte from each process with the clean reference, in addition to checking
   the certified control and WAL bytes. Repeated but identical damage in the
   same final byte therefore still fails.

Each delivery mode uses one fresh process and three separate reopen processes.
Across the full, zero-byte, and CommandComplete-only schedules, the expected
process count is 3 fresh COMMIT sessions plus 9 SQL reopen processes, 12 total.

The relay observation and client ledger are separate. The backend observation
validates bytes received on the relay-to-probe socket. The independent ledger
accepts only the raw bytes read from the client socket and its EOF observation.
Only the exact complete COMMIT response counts as acknowledged. Zero bytes at
EOF and `CommandComplete` without `ReadyForQuery` remain unacknowledged and
ambiguous even though the later SQL reopens show the actual new value `99`.
After the client reaches EOF, a separate check compares its exact bytes with
the required raw backend prefix for that schedule; this check does not trust
the relay's delivery selector. Offline controls reject a one-byte `C`, a full
Ready tag without its body, missing EOF, incomplete backend replies, wrong
Ready status, empty client EOF, partial client replies, and repeated one-byte
drift at data byte 65,535 against the clean recovery reference.

## Recorded local evidence

Environment: Linux 5.15.0-198-generic x86-64, Python 3.14.5, and Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`) on 2026-12-30.

| Check | Result |
|---|---|
| `PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tests/linux_reply_loss -p 'test_*.py' -v` | 16 offline tests passed, including the exact client-byte/EOF and final-byte recovery drift controls. |
| `BLOOD_NO_VERDICT_CACHE=1 "$BLOOD" build int4_probe.linux_socket.main --offline -o "$build_dir/probe"` | Built the existing unmodified socket entry from this checkout. |
| `python3 tests/linux_reply_loss/check.py "$build_dir/probe"` | Passed full delivery, zero-byte delivery, and `CommandComplete`-only delivery. The baseline was acknowledged at `70`; a clean reference reopen and two dirty-data SQL reopens returned `99` in every mode. Both repair images matched all 65,536 clean reference bytes. All 12 probe processes exited cleanly. |
| `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check` | Passed at `bc69190a9c4013d8948c94de9618bee9f6bf28cf` on the Linux host. The 222 Blood tests, 44 offline oracle protocol regressions, and shared offline/Linux checks passed, including the merged half-close suite. PostgreSQL live checks were skipped because `PG_BIN` was unset. |

The shared `scripts/check` integration for this directory is owned by the
integration owner and is the next dependency. This work adds files only under
`tests/linux_reply_loss/`.

## Provenance and limits

The Python controller and negative controls are original BloodPG test code and
use only Python 3.10+ standard-library modules. It reuses frame constructors,
expected response builders, and the frame reader from
[`tests/int4/linux_socket_check.py`](../int4/linux_socket_check.py). No
third-party source, pgrust code, external fixtures, generated translation,
network service, production endpoint, user data, real credential, or secret is
used. Blood 0.0.26 is the repository-pinned local compiler; this test vendors
none of its source. The project distribution license remains an owner decision
as recorded in [ADR 0001](../../docs/adr/0001-foundations.md).

The lost bytes are deliberately suppressed by the test relay after a complete
backend reply reaches that relay. This is not a server-side write failure, a
server crash, a client-process crash, a kernel or filesystem crash, or power
loss. Clean process exits and SQL reopens on the same running host do not prove
device durability or survival of power loss. The test also does not exercise
concurrent writers, production sockets, PostgreSQL, or external data.
