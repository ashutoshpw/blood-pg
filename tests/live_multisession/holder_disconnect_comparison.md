# PostgreSQL and BloodPG holder-disconnect comparison

`compare_holder_disconnect(reference, candidate_run)` compares one validated
PostgreSQL 18.6 `HolderDisconnectReference` with one complete
`HolderDisconnectCandidateRun`. It returns JSON-compatible outcome evidence or
raises `HolderDisconnectComparisonError` at the first mismatch. It does not
read traces, launch a process, create sockets, or claim that the input came from
a live candidate process.

The caller selects `terminate` or `socket-close` when capturing each side. The
reference and candidate methods must match. The comparator revalidates the
candidate's complete 21-event v3 sequence and correlates all six candidate
captures with their `QUERY_DISPATCH` and `REPLY_READY` event sequences and
controller timeline records.

The candidate timeline must retain one `event_received` followed by one
`event_accepted` for each v3 event, in v3 sequence order. Both records must
carry the event's expected peer and fixed query operation; the receipt must
retain the exact event and the acceptance must name its kind. Other controller
records may appear between these projected pairs. This preserves legal
cross-stream timing, including a B3 SQL result before its publication receipt.

For each operation, the controller timeline must put Query send before dispatch
receipt and acceptance, and dispatch acceptance before `REPLY_READY` receipt and
acceptance. The SQL result may arrive before dispatch visibility or after
`REPLY_READY`. Capture authorization must follow both the SQL result and accepted
`REPLY_READY`, and each next Query must wait for the preceding capture
authorization. This retains valid cross-stream timing, including B3's result
arriving before its publication receipt is visible.

## Compared roles and evidence sources

| Role | PostgreSQL source | Candidate source | Required result |
|---|---|---|---|
| A1 | A's `BEGIN` | A1 capture | `BEGIN`, Ready `T` |
| A2 | A's holder update | A2 capture | `UPDATE 1`, Ready `T` |
| B1 | B's `BEGIN` | B1 capture | `BEGIN`, Ready `T` |
| B2 | B's update after the disconnect intent | B2 capture | `UPDATE 1`, Ready `T` |
| B3 | B's `COMMIT` | B3 capture | `COMMIT`, Ready `I` |
| Final rows | Observer O's SELECT | B4 SELECT capture on B | `(1,20),(2,200)`, Ready `I` |

The semantic RowDescription comparison checks column name, type OID, size,
modifier, and format in column order. It validates but does not compare the
engine-specific table OID or attribute number. Raw frames and full descriptors
remain in the report under their own source. All six commands, transaction
states, rows, and semantic descriptors must match the fixed schedule.

The precommit baseline is a separate comparison. PostgreSQL source is observer
O's SELECT response `(1,10),(2,200)`. Candidate source is the v3
`COMMITTED_BASELINE` event with the same rows and its own certified WAL end.
That event must precede B3 dispatch. The candidate publication receipt must
identify B's transaction, precede B3's successful reply, and agree with
`RUN_END` and `candidate_run.certified_end`. PostgreSQL has no corresponding
receipt, so BloodPG WAL transaction IDs, LSNs, certified ends, and relation OIDs
are kept separate from PostgreSQL identifiers.

The PostgreSQL reference must retain both named confirmed wait samples, in
order: `before_disconnect_1` and
`negative_control_holder_still_connected`. Each sample must include observer
polls whose final row confirms B waiting on the exact update with A as its
direct blocker. PostgreSQL may expose A in `pg_blocking_pids` while B is active
before it publishes the `Lock/transactionid` wait event. The comparator accepts
that queue-visible row only as a preliminary poll; each sample still needs a
final poll with the confirmed lock wait.

For PostgreSQL ordering, B2 completion must follow A's disconnect intent. B2
may complete before disconnect completion or before O observes A's backend
disappearance. The comparison preserves this race and does not require either
later event to precede B2 completion. The baseline must follow B2 completion
and complete before B3 dispatch.

For the candidate, accepted B2 `BLOCKED` must precede A's sole physical action.
That action must precede the `HOLDER_DISCONNECTED` receipt, and B2's SQL result
must follow the action. The action records must agree with the selected method:
one A2 Terminate send for `terminate`, or one A2 local socket close for
`socket-close`, with no contradictory holder action record.

## Disconnect and identity evidence

PostgreSQL evidence includes A's selected disconnect intent and completion,
followed by observer O's exact-PID disappearance result. Candidate evidence
includes the v3 `HOLDER_DISCONNECTED` event and physical controller records:

* `terminate`: the A Terminate frame was sent and A EOF was observed.
* `socket-close`: the A descriptor was closed locally and no A Terminate or
  later A EOF was recorded.

The report stores PostgreSQL backend PIDs and candidate book IDs, XIDs, relation
OID, stable row ID, transport ticket, wait ticket, WAL transaction ID, LSN, and
certified end in separate source-specific fields. Equal numeric values across
these namespaces are allowed; the comparator never treats them as matching
identities.

The candidate baseline event carries values and a certified end, but those
fields cannot prove by themselves that the live owner read a locked committed
storage snapshot. That provenance must come from the separate BloodPG server
integration. The report labels the event as an owner-reported storage
snapshot and records this limit.

## Offline controls

Run the focused mutation suite from the repository root:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/live_multisession -p 'test_holder_disconnect_comparison.py' -v
```

The tests build PostgreSQL traces through the existing synthetic reference
fixture and candidate runs through its scripted socketpair owner. They cover
both disconnect methods, six-role mapping, the four allowed post-intent B2
completion placements, duplicate reference capture cross-checks, strict
candidate capture count/order/identity, SQL response mutations, both wait
samples, ordered v3 receipt/acceptance pairs and role mutations, allowed
cross-stream result/event interleavings, B2 BLOCKED/action/result chronology,
physical disconnect evidence, baseline and final-row source mutations, JSON
serialization, and coincident numeric identifiers in separate namespaces.

Result-order cases are built as deterministic timeline permutations from each
captured candidate, with completion and authorization metadata updated for the
new result position. Matching `terminate` and `socket-close` fixtures exercise
both initial result positions around A1, B3, and B4 events; they include B3
results before and after `PUBLICATION_COMMITTED` and `REPLY_READY`, B4 results
before dispatch receipt and before or after `REPLY_READY`, and post-acceptance
results before capture authorization.

These fixtures test comparison and rejection behavior. They do not establish a
live PostgreSQL/BloodPG match, a real BloodPG disconnect, committed-storage
provenance, process cleanup, crash recovery, durability, or performance.

## Live input preparation and provenance

The PostgreSQL side can be captured with the private PostgreSQL 18.6
holder-disconnect harness and validated without starting a candidate:

```sh
evidence_parent=$(mktemp -d)
evidence_dir="$evidence_parent/terminate"
PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/pg_multisession/check.py \
  --holder-disconnect terminate --evidence-dir "$evidence_dir"
PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/live_multisession/holder_disconnect_reference.py \
  --trace "$evidence_dir/trace.jsonl" --expected-method terminate
```

Use a new empty evidence directory for each capture and repeat with
`--holder-disconnect socket-close` and `--expected-method socket-close` for the
other branch. The current comparison module has no standalone live process
wrapper. A live result requires the separate process integration to produce
six captures from the real candidate, supply the v3 stream and physical action
evidence, verify process cleanup, and establish storage-baseline provenance
before it calls `compare_holder_disconnect`.

The PostgreSQL behavior authority is release 18.6 under the PostgreSQL License
per [ADR 0001](../../docs/adr/0001-foundations.md). This comparison code and
fixtures use Python standard-library tooling and original repository code. No
pgrust code, fixtures, or generated translations are used.
