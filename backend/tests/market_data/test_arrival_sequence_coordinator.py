from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import multiprocessing
from pathlib import Path
import time

import pytest

from app.market_data.arrival_sequence_coordinator import SQLiteArrivalSequenceCoordinator
from app.market_data.daily_shard_catalog import DailyMarketDataShardCatalog


def _reserve_sequences_in_process(base_path: str, output_path: str, count: int) -> None:
    coordinator = SQLiteArrivalSequenceCoordinator(base_path)
    for _ in range(count):
        def append_sequence(sequence: int) -> int:
            # Keep the cross-process critical section open long enough for
            # competing workers to contend on the same advisory lock.
            with open(output_path, "a", encoding="utf-8") as output:
                output.write(f"{sequence}\n")
                output.flush()
            time.sleep(0.002)
            return sequence

        coordinator.run_serialized(
            source="shared-index-runner",
            timeframe="tick",
            operation=append_sequence,
        )


def test_arrival_sequence_is_unique_and_commit_ordered_across_processes(tmp_path):
    base_path = str(tmp_path / "shared-journal.sqlite3")
    output_path = str(tmp_path / "committed-sequences.txt")
    context = multiprocessing.get_context("fork")
    workers = [
        context.Process(
            target=_reserve_sequences_in_process,
            args=(base_path, output_path, 8),
        )
        for _ in range(4)
    ]

    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=10)
        assert worker.exitcode == 0

    sequences = [
        int(value)
        for value in Path(output_path).read_text(encoding="utf-8").splitlines()
    ]
    assert len(sequences) == 32
    assert len(set(sequences)) == len(sequences)
    assert sequences == sorted(sequences)


def test_failed_event_commit_leaves_gap_without_reusing_sequence(tmp_path):
    coordinator = SQLiteArrivalSequenceCoordinator(tmp_path / "crash-recovery.sqlite3")
    reserved: list[int] = []

    def simulated_crash(sequence: int) -> None:
        reserved.append(sequence)
        raise OSError("simulated process failure after durable reservation")

    with pytest.raises(OSError, match="simulated process failure"):
        coordinator.run_serialized(
            source="shared-index-runner",
            timeframe="tick",
            operation=simulated_crash,
        )

    recovered = coordinator.run_serialized(
        source="shared-index-runner",
        timeframe="tick",
        operation=lambda sequence: sequence,
    )
    assert len(reserved) == 1
    assert recovered > reserved[0]


def test_daily_shard_open_returns_one_connection_under_thread_race(tmp_path):
    catalog = DailyMarketDataShardCatalog(tmp_path / "race.sqlite3")
    shard = tmp_path / "race_2026_11_30.sqlite3"

    with ThreadPoolExecutor(max_workers=12) as pool:
        opened = list(pool.map(lambda _: catalog._open(shard), range(48)))

    assert len({id(item) for item in opened}) == 1
    catalog.close()
