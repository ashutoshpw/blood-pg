# Seeded SQL publication histories

`publication_history_tests.blood` replays six bounded histories through the public
`publication.Session` frame API. The fixed replay seeds are 13, 29, 47, 61, 73,
and 89. Each seed creates one `items(id, amount)` table with four rows, then runs
six explicit transactions and a final autocommit update. The generated updates
target only those four IDs, so the independent model keeps insertion order while
replacing amounts.

For seed `s`, transaction `t`, and statement `o`, the history uses
`(s * 31 + t * 17 + o * 13 + 7) mod 101` to select the row ID and
`s * 1000 + t * 20 + o + 1` for the assigned amount. Each transaction has one or
two updates, then reads `SELECT * FROM items` while staged. The model calculates
the expected rows from those SQL inputs and visible statement outcomes. It does
not inspect WAL, control slots, redo images, or publication counters.

Transactions 0 and 4 and the final autocommit update receive successful visible
replies and advance the acknowledgment model. Transaction 2 rolls back. The
commit in transaction 1 fails marker sync without persisting the marker, so the
recovered rows follow the previous model state. The commit in transaction 3
fails marker sync after persisting the marker. It receives no commit reply, but
the selected schedule makes its new rows recoverable. The acknowledgment model
does not advance for either uncertain commit. The tests restart after every
transaction and compare the actual `SELECT` response bytes with the independent
row model. Transaction 3 first interrupts redo after an 11-byte short write and
an EIO, checks that the session remains fenced, then retries recovery and checks
the rows. Later acknowledged writes run after that recovery, and a final restart
checks the resulting visible bytes.

The fault hook uses the ADR marker byte at the slot selected by this fixed event
sequence. That address only chooses what the simulator persists. The expected
rows and acknowledgment ledger use the SQL model, client-visible replies, and
the selected old/new fault outcome; no observed storage metadata feeds them.

## Replay and provenance

Each seed is a separately named test, so a failed seed can be rerun directly:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  "$HOME/.blood/blood" test src/session/publication_history_tests.blood
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test \
  src/session/publication_history_tests.blood --release
```

The model and SQL histories are original BloodPG test code written for this
repository. They use the local `publication.Session`, SQL subset, response
encoders, and fault-file interfaces. No external fixture, database result,
third-party implementation, generated translation, or borrowed code is used.
There is no top-level `LICENSE` file in this checkout, so no external source or
license was imported for these files.

## Validation on 2026-12-30

The requested Blood 0.0.26 compiler and PostgreSQL 18.6 reference build passed:

- The targeted test file passed 6/6 in normal mode.
- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test` passed 213/213.
- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release` passed 213/213.
- `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check`
  passed. It included 44 oracle checks, 20 live transaction-query responses,
  12 live fixtures, 3 extended exchanges, 13 transaction comparator cases, the
  client and socket replays, and 31 benchmark contract checks.

These are deterministic tests of one in-memory publication simulator and one
session. They do not test concurrent sessions, a filesystem, real process death,
or hardware persistence. The shared `scripts/check` gate and parent review remain
integration dependencies.
