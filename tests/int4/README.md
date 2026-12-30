# Private query replay

Run `BLOOD="$HOME/.blood/blood" scripts/check` from the repository root. Set
`PG_BIN=/tmp/bpg-ref/pg/bin` or the absolute path to another pinned PostgreSQL 18.6
build to verify the captures against a disposable cluster in the same run.

The [Blood socket adapter](socket.blood) serves one inherited connection. It keeps an
extended-query session per connection, consumes one complete frame at a time and
preserves the input on short reads. An idle session accepts a simple Query. Other
supported requests go to the extended step. Terminate closes the connection in any
post-startup state. A simple Query before Sync, an invalid Bind sequence or an
unsupported operation closes the test peer with a local failure. These local failures
do not reproduce PostgreSQL diagnostics.

The [controller](socket_check.py) sends the three [reference exchanges](../oracle/extended_query_fixtures.json)
on one socket. It waits for the expected bytes through each ReadyForQuery before sending
the next cycle. An incomplete unary sign must emit a syntax error and discard queued
Bind, Describe and Execute through Sync. The next cycle must return 42. The controller
then sends the simple-query stream. A second connection reverses the order in one
write. It checks all response bytes with the [existing error exclusions](../../docs/testing.md#m2-post-startup-replay).
Two negative cases check Bind without Parse and Query before Sync.

The adapter and controller are original BloodPG test code using the existing PostgreSQL
18.6 behavioral captures. The controller supplies the listener. The raw extended
gate exercises unnamed, zero-parameter, default-text messages only.

With `PG_BIN`, libpq 18.6 sends nine simple queries followed by three zero-parameter
`PQexecParams` calls on the same connection. Its Bind explicitly requests one text
result format. The [shared oracle](../oracle/libpq_live.py) checks typed rows, tags,
diagnostics, absence of notices and idle status after each extended result. Expect 42,
SQLSTATE 42601 at position 9, then 42 again. Only the Blood expectations exclude
PostgreSQL's scanner file, line and routine. The original reference stays intact.

No standalone server, real authentication, named statements, parameter values,
binary results, explicit transactions or cross-Sync statement reuse are covered.
