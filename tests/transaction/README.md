# Offline transaction response comparison

`comparator.py` exposes `compare_candidate_responses(response_streams)`. Pass an
ordered sequence of exactly 20 `bytes` objects. Each object is the complete,
concatenated backend frame stream returned for one simple Query, in the order
listed by `tests/oracle/transaction_query_fixtures.json`:

```python
import sys

sys.path.insert(0, "tests/transaction")
from comparator import compare_candidate_responses

report = compare_candidate_responses(response_streams)
print(report.case_count, report.relation_oid)
```

The function loads and validates the checked-in oracle with the existing
`tests/oracle/check` fixture validator and parser. It checks full frame lengths,
parses each candidate response, and compares parsed results and raw frames in
order. It returns a `ComparisonReport` on success and raises `CandidateMismatch`
for malformed streams, missing or extra queries or frames, or any response
drift.

The comparison allows only two fixture-specific normalizations:

1. On the five `relation_oid_mapping.case_ids`, RowDescription table OIDs at
   field indexes 0 and 1 may use one shared candidate user relation OID of at
   least 16384. Both fields in all five cases must report that same OID. No
   other RowDescription field or case is rewritten.
2. The reference ErrorResponse bytes have only PostgreSQL-specific `F`, `L`,
   and `R` fields removed, and their frame lengths are recomputed. The candidate
   must omit those fields. Severity, localized severity, SQLSTATE, message,
   position, field order, and all other bytes remain exact.

Every other byte is pinned, including command tags, row values, metadata,
message order, and `ReadyForQuery` status `I`, `T`, or `E`. No candidate query,
socket, server, or external service is started by this comparator.

## Local checks

Run the synthetic positive and negative comparator tests:

```sh
python3 -m unittest discover -s tests/transaction -v
```

Run the repository check with the pinned local Blood and PostgreSQL 18.6 tools:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

The synthetic positive is built from checked-in fixture frames using test-local
byte transformations. Negative tests independently alter framing, order,
command tags, row values, error fields, transaction status, and mapped or
unmapped OIDs. This tests the comparator contract only; it is not evidence that
BloodPG executed the transaction trace.

## Oracle provenance and limits

The unchanged transaction fixture records a capture from PostgreSQL source
release 18.6 under the PostgreSQL License. The capture used a standard-library
protocol 3.0 client and a disposable local-only PostgreSQL cluster; the fixture
retains the raw backend frames. This comparator imports only the existing
fixture validator/parser and uses no PostgreSQL or pgrust implementation code,
fixtures, or generated translations of its own.

The fixture covers one connection, one simple Query and one statement per case,
int4 DML, commit, rollback, transactional DDL error recovery, and text-format
responses. It does not cover concurrent sessions, savepoints, isolation-level
behavior, crash durability, multi-statement Query strings, extended protocol,
bound parameters, binary results, non-int4 DML, or general PostgreSQL
conformance.

## Candidate execution

After the synthetic tests, [scripts/check](../../scripts/check) builds
`int4_probe.transaction.main`. The [runner](run_candidate.py) sends the 20
SQL statements as Query frames to one in-memory BloodPG process over stdio.
It splits the actual output at ReadyForQuery frames and passes those streams
to the comparator. A failed process, missing response or mismatch fails the
check.

Both offline CI and local runs compare against the checked-in capture. Setting
`PG_BIN` also verifies the capture against a private PostgreSQL 18.6 cluster.
The [session](../../src/session/publication.md) uses simulated WAL publication
with clean hooks. Separate Blood tests inject failures and check SQL responses
after simulated restart.
