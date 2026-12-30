# Single-session simulated publication

The stdio transaction probe calls `Session.step` for one frontend frame at a
time. The underlying SQL executor works on a private copy. A reply is eligible
only when the committed snapshot matches the certified state or the writer
returns a commit receipt matching the proposed transaction ID, terminal LSN
and WAL end. Staged statements can reply before COMMIT. A failed operation
can change the SQL transaction status without publishing data.

A storage error withholds the reply and fences both reads and writes. This
includes capacity errors. Terminate closes the stream. Restart reopens all
three simulated files, runs full redo, reads stable bytes and installs a
fresh idle engine only after restore succeeds. A missing reply leaves the
client uncertain. Automatic retry could apply a committed change twice.

Run `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check` from
the repository root. Set PG_BIN to the absolute PostgreSQL 18.6 bin directory
to revalidate the reference capture. The 20-query stdio run uses clean hooks.
Separate Blood tests inject WAL sync failure, marker sync failure with either
marker outcome, reply loss and repeated interrupted repairs. They compare
actual SELECT responses after restart with independently specified row values.

This original BloodPG model uses the local ADR 0002 simulator. Every reply
can scan the certified history. It provides no performance evidence, shared
sessions, filesystem persistence, real process restart or network delivery.
