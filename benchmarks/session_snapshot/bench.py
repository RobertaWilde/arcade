"""Benchmark the session snapshot performance gate.

Measures end-to-end :meth:`arcade.session_snapshot.SessionSnapshotManager.take_snapshot`
time for a 100 MiB game state (a dict containing a large bytes blob, the
worst realistic shape for the streaming pickle path) and the matching
recovery time.

Run from the repository root::

    python -m benchmarks.session_snapshot.bench
    python -m benchmarks.session_snapshot.bench <commit> --runs 7

The acceptance gate is a snapshot below 200 ms for 100 MB of state.
"""

from __future__ import annotations

import argparse
import shutil
import statistics
import tempfile
import time
from pathlib import Path

from arcade.session_snapshot import SessionSnapshotManager

STATE_BYTES = 100 * 1024 * 1024
BUDGET_MS = 200.0


def build_large_state() -> dict[str, object]:
    return {
        "player": "benchmark_tester",
        "level": 42,
        "position": (1234.5, 678.9),
        "inventory": [f"item-{index}" for index in range(1000)],
        "blob": b"\x7f" * STATE_BYTES,
    }


def run_once(run_index: int) -> tuple[float, float]:
    directory = Path(tempfile.mkdtemp(prefix=f"arcade_snap_bench_{run_index}_"))
    manager = SessionSnapshotManager(directory, state=build_large_state())
    try:
        manager.take_snapshot("warmup")

        started = time.perf_counter()
        record = manager.take_snapshot("performance_gate")
        snapshot_ms = (time.perf_counter() - started) * 1000.0
        assert record is not None
        assert record.size_bytes >= STATE_BYTES

        started = time.perf_counter()
        outcome = manager.recover()
        recovery_ms = (time.perf_counter() - started) * 1000.0
        assert outcome.ok, outcome.detail
        assert outcome.state is not None
    finally:
        manager.close()
        shutil.rmtree(directory, ignore_errors=True)

    return snapshot_ms, recovery_ms


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Session snapshot 100 MiB benchmark")
    parser.add_argument(
        "commit", nargs="?", default=None, help="Ignored; for bench.sh compatibility"
    )
    parser.add_argument("--runs", type=int, default=5, help="Number of measured runs")
    args = parser.parse_args(argv)

    snapshot_times: list[float] = []
    recovery_times: list[float] = []
    for index in range(max(1, args.runs)):
        snapshot_ms, recovery_ms = run_once(index)
        snapshot_times.append(snapshot_ms)
        recovery_times.append(recovery_ms)
        print(
            f"run {index + 1}/{args.runs}: "
            f"snapshot={snapshot_ms:7.1f} ms  recovery={recovery_ms:7.1f} ms"
        )

    print("-" * 64)
    print(
        f"snapshot  min={min(snapshot_times):7.1f} ms  "
        f"median={statistics.median(snapshot_times):7.1f} ms  "
        f"max={max(snapshot_times):7.1f} ms"
    )
    print(
        f"recovery  min={min(recovery_times):7.1f} ms  "
        f"median={statistics.median(recovery_times):7.1f} ms  "
        f"max={max(recovery_times):7.1f} ms"
    )

    worst = max(snapshot_times)
    if worst < BUDGET_MS:
        print(f"GATE PASS: worst 100 MiB snapshot {worst:.1f} ms < {BUDGET_MS:.0f} ms")
        return 0
    print(f"GATE FAIL: worst 100 MiB snapshot {worst:.1f} ms >= {BUDGET_MS:.0f} ms")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
