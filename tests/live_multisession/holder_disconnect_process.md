# Holder-disconnect process evidence

`holder_disconnect_process.py` runs the fixed holder-disconnect candidate in
an isolated server process, checks its certified end, performs two locked
reopens, and calls a comparator supplied by the caller. It uses only the
merged holder-disconnect reference and candidate modules. The comparator stays
injected so this wrapper does not depend on another pending branch.

```python
from pathlib import Path

from holder_disconnect_process import run_holder_disconnect_process


outcome = run_holder_disconnect_process(
    Path("/absolute/path/to/holder-disconnect-server"),
    Path("/absolute/path/to/postgres-trace.jsonl"),
    expected_method="terminate",  # or "socket-close"
    compare_holder_disconnect=reviewed_compare_holder_disconnect,
)
print(outcome.evidence_dir)
```

`reviewed_compare_holder_disconnect` is defined by the caller; this wrapper
does not import a comparator from a pending branch.

The comparator receives a reference whose `trace_path` points to the retained
snapshot and must treat that file as read-only. After the callback returns or
raises, the wrapper checks the snapshot's byte count and SHA-256 against the
captured values before it writes `comparison.json`. Missing snapshots and
content changes, including same-length changes, fail the run. If a callback
both changes the snapshot and raises, `run.json` retains the integrity error
and the original callback error.

This integrity check is the post-callback boundary: it verifies the snapshot
after the callback and before comparison success is recorded. It detects
callback changes but does not prevent an unrelated writer from changing the
file after that check.

The comparator must return a dictionary that `json.dumps` accepts with NaN
disabled, or raise to reject the comparison. The wrapper calls it only after
the candidate driver succeeds, the process exits with status 0 and no cleanup
errors, `MSL_CERTIFIED_END` matches the candidate result, and both
`reopen-holder-disconnect <root> <certified_end>` invocations return the exact
`MSL_RECOVERED_END`. The shared reopen helper also requires identical database
file images after both repairs.

The evidence directory is created privately under the system temporary
directory and retained. Before validation or server launch, the wrapper reads
the source trace once and writes those bytes to the exclusive
`reference-trace.jsonl` snapshot with mode `0600`. The validator reads only
that retained snapshot. `reference.json` records both the resolved source path
and snapshot path, the SHA-256 and byte count of the captured bytes, and a
summary whose `trace` path points to the snapshot. Invalid input still leaves
the captured snapshot and validation error in `run.json`, and the server is
not launched.

`run.json` summarizes each gate and its error, including the post-callback
snapshot integrity result and any callback error. `candidate.json` contains
the serialized result or partial timeline; `comparison.json` exists only after
a valid comparator result and passing snapshot integrity check. The directory
also retains `server.stdout` and `server.stderr`.

## Manual checks

Run the scripted wrapper controls for both disconnect methods:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_holder_disconnect_process.py' -v
```

Run the uncached PostgreSQL-enabled repository checks with the pinned local
tools. `scripts/check` creates fresh private evidence directories for its live
checks:

```sh
BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
git diff --check
```

For live wrapper evidence, first capture a fresh PostgreSQL 18.6
holder-disconnect trace for the selected method with
`tests/pg_multisession/check.py --holder-disconnect <method> --evidence-dir
<new-private-directory>`. Supply that trace, a built server implementing the
`holder-disconnect` and `reopen-holder-disconnect` commands, and a reviewed
comparator to the Python API above. This wrapper does not start PostgreSQL,
build the candidate server, choose a comparator, or add itself to shared CI.

## Provenance and evidence limits

The reference authority is PostgreSQL 18.6 under the PostgreSQL License, as
recorded in [ADR 0001](../../docs/adr/0001-foundations.md). Reference parsing,
candidate driving, process ownership, end-marker parsing, and reopen checking
reuse the repository's merged modules. The wrapper and its tests use Python
standard-library facilities and synthetic test fixtures; they contain no
third-party engine code, generated translations, production endpoints, user
data, or real secrets.

The scripted child processes verify argument order, process lifecycle,
evidence retention, source mutation after capture, gate ordering,
method-specific A socket cleanup, callback snapshot mutation, and comparator
validation. They do not
establish live BloodPG scheduling, disconnect semantics, event provenance, or
storage durability. Clean reopens alone cannot prove those outcomes. A live
claim requires a real built server, a fresh PostgreSQL reference trace for the
same method, and an independently reviewed comparator.
