# Linux two-peer publication interruption controller

## Phase 2a boundary

`check.py` is the offline validator for one fixed two-peer SQL prefix. It
consumes raw response captures, run-specific certified WAL ends, and two
already-verified reopen observations. It does not launch a server, create
sockets, choose a stop hook, or produce owner, process-stop, catalog, heap, or
lock evidence. The child command, hook names, socket lifecycle, and actual WAL
ends remain pending the staged builder contract.

The semantic `Boundary` values are validator states, not child CLI or hook
strings. Phase 2b will map builder evidence into these values after confirming
that the instrumented child reaches each requested publication point.

## Fixed schedule ledger

| Operation | Peer | SQL effect | Required complete response |
|---|---|---|---|
| A1 | A | Reset row 1 to 10 | `UPDATE 1`, Ready `I` |
| A2 | A | Reset row 2 to 200 | `UPDATE 1`, Ready `I` |
| A3 | A | `BEGIN ISOLATION LEVEL READ COMMITTED` | `BEGIN`, Ready `T` |
| A4 | A | Set row 1 to 11 | `UPDATE 1`, Ready `T` |
| B1 | B | `BEGIN ISOLATION LEVEL READ COMMITTED` | `BEGIN`, Ready `T` |
| B2 | B | Set row 2 to 201 | `UPDATE 1`, Ready `T` |
| B3 | B | `COMMIT` | `COMMIT`, Ready `I`, only after the reply boundary |

A1/A2 are required response acknowledgments. `baseline_rows()` already has
their reset values, so the validator does not infer extra publication steps or
claim that an unchanged row proves a reset write persisted. A4 and B2 are
acknowledged statements inside transactions; their row effects are not
committed until B3. A remains active through B3’s publication boundary. After
the interrupted child is killed, A’s staged row 1 value must be absent.

`Acknowledgment.raw_response` is compared byte-for-byte with the fixed
CommandComplete and ReadyForQuery frames, including command tag and transaction
status. The six pre-B3 acknowledgments must appear in exact A1, A2, A3, A4,
B1, B2 order. The separate `b3_bytes` input preserves any bytes captured after
B3 dispatch: it must be empty before a reply is allowed, and complete through
ReadyForQuery `I` at the acknowledged boundary. A partial response is never an
acknowledgment.

## Whole recovery outcomes

| Semantic boundary | B3 response | Allowed rows | Certified WAL end |
|---|---|---|---|
| Before marker write | Empty | `(1,10), (2,200)` | `before_commit` |
| Marker written, sync uncertain | Empty | `(1,10), (2,200)` or `(1,10), (2,201)` | Either supplied end |
| Marker sync complete, reply absent | Empty | `(1,10), (2,201)` | `after_commit` |
| Complete B3 response observed | Full `COMMIT` + Ready `I` | `(1,10), (2,201)` | `after_commit` |

These are whole states. The validator rejects the staged A value `(1,11)`,
partial rows, unexpected rows, an old state after marker sync, and a new state
before marker write. `WalEnds` keeps both end values supplied per run; no actual
WAL offset is fixed here.

Each `VerifiedReopenObservation` must come from Phase 2b’s real locked
catalog/heap verification. This module deliberately defines no SELECT and no
lock probe. The two observations must report the same permitted rows, same
certified end, and byte-identical control, WAL, and data images.

## Offline controls

`test_check.py` covers all four semantic boundaries, both permitted outcomes
for the uncertain marker, exact status/tag frames, reset acknowledgment order,
missing and extra B3 bytes, incomplete COMMIT replies, staged A and hybrid row
states, invalid WAL ends, mismatched reopen results, and changing file images.
It uses in-memory byte fixtures only. Passing these tests validates this
ledger; it is not evidence that a live child reached a stop point or that a
database reopened under a lock.

## Phase 2b evidence still required

The launch controller must add bounded private local sockets and raw per-peer
wire capture, correlate the owner’s active A transaction and B publication to
the selected boundary, prove the exact direct child entered `SIGSTOP`, send
`SIGKILL`, and verify the child was reaped. It must then obtain the two real
locked catalog/heap observations used above. The integration must capture the
builder’s actual WAL ends and map the builder’s stop contract to semantic
boundaries without guessing CLI arguments or event strings.

After that contract is available, Phase 2b’s deterministic controls should
cover a mismatched stop event, a child that reports a stop but does not enter
the kernel stop state, an incorrect stopping signal, a child that exits before
the stop, and a no-stop or stalled-peer timeout with cleanup and reaping.

These checks use same-kernel process termination and reopen observations. They
do not model power loss and make no durability claim.

## Provenance

The schedule uses the repository’s existing multi-session reset values and the
M4 disjoint-row intent. The validator and synthetic protocol fixtures use only
Python 3.10+ standard-library types and byte handling. No foreign engine code,
fixtures, external service, user data, or secret is involved.
