"""Feed actual Blood replies from two simulated restarts into the parent ledger."""

from pathlib import Path
import subprocess
import sys

from ledger import (
    OPERATION_PREFIX, OperationResponse, Outcome, ProcessRun,
    RecoveryObservation, evaluate_process_run,
)

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "transaction"))
try:
    from run_candidate import frontend_frame, split_at_ready
finally:
    sys.path.pop(0)


def stream(*queries: str) -> bytes:
    return b"".join(
        frontend_frame(b"Q", query.encode("ascii") + b"\0") for query in queries
    ) + frontend_frame(b"X", b"")


def check(executable: Path, terminal: str, outcome: Outcome) -> None:
    initial = stream(
        "CREATE TABLE items (id int4, amount int4)",
        "INSERT INTO items (id, amount) VALUES (7, 70)",
        "BEGIN",
        "UPDATE items SET amount = 80 WHERE id = 7",
        "CREATE TABLE created (id int4, amount int4)",
        "INSERT INTO created (id, amount) VALUES (9, 90)",
        terminal,
    )
    reads = stream("SELECT * FROM items", "SELECT * FROM created")
    result = subprocess.run(
        [str(executable)], input=initial + reads + reads, stdout=subprocess.PIPE,
        check=True, timeout=10,
    )
    names = (*OPERATION_PREFIX, terminal.lower())
    replies = split_at_ready(result.stdout, len(names) + 4)
    operations = tuple(
        OperationResponse(name, raw)
        for name, raw in zip(names, replies[:len(names)], strict=True)
    )
    passes = tuple(
        RecoveryObservation(replies[i], replies[i + 1])
        for i in range(len(names), len(replies), 2)
    )
    report = evaluate_process_run(ProcessRun(outcome, operations, passes))
    print(f"Blood {terminal} after two simulated restarts recovered {report.recovered_state.value}")


if __name__ == "__main__":
    binary = Path(sys.argv[1]).resolve(strict=True)
    check(binary, "COMMIT", Outcome.CLEAN)
    check(binary, "ROLLBACK", Outcome.ROLLED_BACK)
