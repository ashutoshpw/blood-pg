# Process restart response ledger

This package is the independent parent-side ledger for the bounded
items/created process-restart case. It accepts actual raw simple-query
response bytes for each operation and, for each recovery pass, the actual
responses to SELECT * FROM items and SELECT * FROM created.

The fixed operation order follows
src/session/publication_atomicity_tests.blood:

1. CREATE TABLE items (id int4, amount int4)
2. INSERT INTO items (id, amount) VALUES (7, 70)
3. BEGIN
4. UPDATE items SET amount = 80 WHERE id = 7
5. CREATE TABLE created (id int4, amount int4)
6. INSERT INTO created (id, amount) VALUES (9, 90)
7. COMMIT or ROLLBACK

The post-restart ledger accepts exactly two complete states. Unpublished means
items has row (7,70) with relation OID 16,384 and created returns the exact
missing-relation error. Published means items has (7,80) with OID 16,384 and
created has (9,90) with OID 16,385. Both descriptors, row values, command
tags, frame ordering, error fields and idle ReadyForQuery status are checked.

## Outcome rules

| Parent-observed outcome | COMMIT response bytes | Accepted recovered state |
|---|---|---|
| Clean | Complete COMMIT plus idle ReadyForQuery | Published |
| Known pre-marker | Empty and connection closed | Unpublished |
| Marker uncertain | Empty and connection closed | Unpublished or published, as one complete cross-table state |
| Marker sync succeeded, reply lost | Empty and connection closed | Published |
| Explicit rollback | Complete ROLLBACK plus idle ReadyForQuery | Unpublished |

A complete COMMIT response is acknowledgment evidence even when the parent
also observes disconnect immediately afterward. An empty or partial COMMIT
response does not become an acknowledgment. Every run needs two to four
recovery observations, and all observations must agree.

The parent supplies the outcome label from its scheduled process boundary.
This module validates the SQL evidence against that label; it does not inspect
WAL/control files, drive the child, signal a process, or determine whether a
marker reached storage.

## Run

From the repository root:

    python3 -m unittest discover -s tests/process_ledger -v

The shared gate also runs:

    BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check

## Run evidence

On 2026-12-30, the focused command above passed 14 synthetic tests. The
uncached full command above also passed at Blood 0.0.26
(#9278c48e, store vintage #33f2e756) and PostgreSQL 18.6: 217 Blood tests,
44 oracle regressions, 12 live reference fixtures, 20 transaction queries,
3 extended exchanges, both libpq runs, 13 transaction comparator checks,
11 client regressions, and 31 benchmark contract checks. The private
PostgreSQL cluster was stopped and removed. The root script at that commit did not
discover this new directory, so its result was separate from the 14 focused
ledger tests.

The ledger uses the existing generic simple-query wire parser in
tests/oracle/check. Its semantic expectations are local constants derived
from the cross-table BloodPG test above; it imports no PostgreSQL fixture and
does not regenerate expectations from a live reference.

## Evidence and limits

The unit tests construct synthetic protocol frames in Python and exercise
positive and negative ledger controls. They cover clean acknowledgment,
disconnect after a complete acknowledgment, known pre-marker, uncertain
marker with either whole state, successful marker sync before lost reply,
rollback, lost acknowledgment, mixed table visibility, wrong rows and
descriptors, wrong status and error, malformed/truncated responses, and
inconsistent repeated recovery.

These are synthetic controls only. They are not actual BloodPG process
responses and make no claim about process durability, filesystem behavior,
marker ordering, or real engine integration. The [Linux controller](linux.md) separately checks actual
Blood responses across clean process exits and reopens. Power-loss behavior remains a separate gate.

## Provenance

The controller and tests are original BloodPG Python standard-library code.
The operation sequence, literal rows, relation OIDs, and missing-table error
are taken from the local publication atomicity tests. The only reused code is
the local raw PostgreSQL simple-query decoder from tests/oracle/check; no
external implementation, fixture, generated translation, production data,
or endpoint is used. No repository LICENSE, COPYING, or NOTICE file was
present in this checkout, so no project license is asserted here.

## Shared simulated restart gate

The shared `scripts/check` runs 15 synthetic ledger tests, 15 clean restart
controller tests and 14 interruption supervisor tests. The ledger rejects
both tables agreeing on the wrong state for a known outcome. The script also builds
`int4_probe.restart.main` and runs `check_simulated.py` separately. For each
of COMMIT and ROLLBACK, one Blood process receives three simple-query streams.
The first two Terminate frames fence the session and trigger
`Session.restart` with clean hooks. Each restart reopens simulated files,
applies redo, and restores an idle engine before the next pair of SELECTs.
The final Terminate must end the input. The original 20-query candidate still
accepts one stream only.

The parent splits actual responses at ReadyForQuery and checks all seven
operation replies and both SELECT pairs against the ledger. This exercises
one process with in-memory files. On Linux the shared gate also runs the real-file
controller with separate processes. The [interruption supervisor](interrupt.md)
then verifies recovery after scheduled process kills in a separate run.
