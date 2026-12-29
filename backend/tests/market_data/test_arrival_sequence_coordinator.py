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



def _reserve_ranges_in_process(base_path: str, output_path: str, count: int) -> None:
    coordinator = SQLiteArrivalSequenceCoordinator(base_path)
    reserved = coordinator.reserve_range(
        source="shared-index-receive-identity",
        timeframe="tick",
        count=count,
    )
    with open(output_path, "a", encoding="utf-8") as output:
        for value in reserved:
            output.write(f"{value}\n")
        output.flush()


def test_reserved_ranges_are_disjoint_across_processes(tmp_path):
    base_path = str(tmp_path / "receive-identity.sqlite3")
    output_path = str(tmp_path / "reserved-ranges.txt")
    context = multiprocessing.get_context("fork")
    workers = [
        context.Process(
            target=_reserve_ranges_in_process,
            args=(base_path, output_path, 16),
        )
        for _ in range(4)
    ]

    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=10)
        assert worker.exitcode == 0

    values = [
        int(value)
        for value in Path(output_path).read_text(encoding="utf-8").splitlines()
    ]
    assert len(values) == 64
    assert len(set(values)) == 64
    assert sorted(values) == list(range(1, 65))


def test_abandoned_reserved_range_is_never_reused_after_restart(tmp_path):
    base_path = tmp_path / "receive-identity-restart.sqlite3"
    first = SQLiteArrivalSequenceCoordinator(base_path)
    abandoned = first.reserve_range(
        source="shared-index-receive-identity",
        timeframe="tick",
        count=7,
    )

    # Simulate a crash after the durable reservation but before spool append.
    recovered = SQLiteArrivalSequenceCoordinator(base_path)
    following = recovered.reserve_range(
        source="shared-index-receive-identity",
        timeframe="tick",
        count=3,
    )

    assert abandoned == tuple(range(1, 8))
    assert following == (8, 9, 10)


def test_reserve_range_rejects_invalid_count(tmp_path):
    coordinator = SQLiteArrivalSequenceCoordinator(tmp_path / "invalid-range.sqlite3")
    for invalid in (0, -1, True, 1.5):
        with pytest.raises(ValueError, match="count must be a positive integer"):
            coordinator.reserve_range(
                source="shared-index-receive-identity",
                timeframe="tick",
                count=invalid,
            )


def test_daily_shard_open_returns_one_connection_under_thread_race(tmp_path):
    catalog = DailyMarketDataShardCatalog(tmp_path / "race.sqlite3")
    shard = tmp_path / "race_2026_11_30.sqlite3"

    with ThreadPoolExecutor(max_workers=12) as pool:
        opened = list(pool.map(lambda _: catalog._open(shard), range(48)))

    assert len({id(item) for item in opened}) == 1
    catalog.close()


def _admit_journal_records_in_process(path: str, worker_id: int, count: int) -> None:
    from time import time_ns

    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
    from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal

    journal = SharedIndexObservationJournal(path)
    first_timestamp = time_ns() + worker_id * 1_000_000
    try:
        for index in range(count):
            record = MarketDataRecord(
                instrument=InstrumentKey("NFO", "DERIVATIVES", "424242"),
                symbol="NIFTY26DEC25000CE",
                instrument_type=InstrumentType.EQUITY,
                timestamp_ns=first_timestamp + index,
                ltp=100.0 + index,
                provider_session_id=f"process:{worker_id}",
                provider_sequence_number=index + 1,
            )
            assert journal.admit(record) is True
    finally:
        journal.close()


def test_shared_index_journal_admit_is_globally_ordered_across_processes(tmp_path):
    path = str(tmp_path / "multi-process-journal.sqlite3")
    context = multiprocessing.get_context("fork")
    workers = [
        context.Process(
            target=_admit_journal_records_in_process,
            args=(path, worker_id, 5),
        )
        for worker_id in range(3)
    ]

    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=15)
        assert worker.exitcode == 0

    catalog = DailyMarketDataShardCatalog(path)
    try:
        records = tuple(catalog.iter_records_by_sequence(
            source="shared-index-runner",
            instrument="NFO:DERIVATIVES:424242",
            timeframe="tick",
            after_sequence=0,
            limit=100,
        ))
        sequences = [record.sequence for record in records]
        assert len(sequences) == 15
        assert all(sequence is not None for sequence in sequences)
        assert len(set(sequences)) == 15
        assert sequences == sorted(sequences)
    finally:
        catalog.close()


def test_profile_callback_failure_does_not_interrupt_durable_operation(tmp_path):
    phases: list[str] = []

    def broken_profiler(phase: str, _milliseconds: float) -> None:
        phases.append(phase)
        raise RuntimeError("diagnostic callback failed")

    coordinator = SQLiteArrivalSequenceCoordinator(
        tmp_path / "profile-callback-failure.sqlite3",
        profile_callback=broken_profiler,
    )
    result = coordinator.run_serialized(
        source="shared-index-runner",
        timeframe="tick",
        operation=lambda sequence: sequence,
    )

    assert result > 0
    assert phases == ["lock_wait", "sequence_ledger", "event_operation"]

    # A callback failure must not strand the advisory lock or poison later calls.
    next_result = coordinator.run_serialized(
        source="shared-index-runner",
        timeframe="tick",
        operation=lambda sequence: sequence,
    )
    assert next_result > result


def test_latest_reserved_sequence_is_a_read_only_stream_watermark(tmp_path):
    coordinator = SQLiteArrivalSequenceCoordinator(tmp_path / "arrival.sqlite3")
    assert coordinator.latest_reserved_sequence(
        source="shared-index-runner", timeframe="tick",
    ) == 0

    coordinator.ensure_at_least(
        source="shared-index-runner", timeframe="tick", minimum=5,
    )
    assert coordinator.latest_reserved_sequence(
        source="shared-index-runner", timeframe="tick",
    ) == 5

    assert coordinator.reserve_range(
        source="shared-index-runner", timeframe="tick", count=3,
    ) == (6, 7, 8)
    assert coordinator.latest_reserved_sequence(
        source="shared-index-runner", timeframe="tick",
    ) == 8


@pytest.mark.parametrize("fail_commit", [False, True])
def test_single_arrival_sequence_profiling_does_not_hold_process_lock(tmp_path, fail_commit):
    import fcntl

    phases = []
    lock_available = []
    coordinator = SQLiteArrivalSequenceCoordinator(tmp_path / "profile-lock.sqlite3")

    def profile(phase, milliseconds):
        phases.append(phase)
        with coordinator.lock_path.open("a+b") as handle:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                lock_available.append(False)
            else:
                lock_available.append(True)
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    coordinator._profile_callback = profile

    def commit(sequence):
        if fail_commit:
            raise OSError("commit failure")
        return sequence

    if fail_commit:
        with pytest.raises(OSError, match="commit failure"):
            coordinator.run_serialized(source="test", timeframe="tick", operation=commit)
    else:
        assert coordinator.run_serialized(source="test", timeframe="tick", operation=commit) == 1
    assert phases == ["lock_wait", "sequence_ledger", "event_operation"]
    assert lock_available == [True, True, True]
    assert coordinator.latest_reserved_sequence(source="test", timeframe="tick") == 1


@pytest.mark.parametrize("legacy", [False, True])
def test_all_allocator_paths_preserve_durable_ranges_and_sql_count(tmp_path, monkeypatch, legacy):
    import sqlite3

    if not legacy and sqlite3.sqlite_version_info < (3, 35, 0):
        pytest.skip("SQLite RETURNING unavailable")
    if legacy:
        monkeypatch.setattr(sqlite3, "sqlite_version_info", (3, 34, 0))
    path = tmp_path / "allocator.sqlite3"
    coordinator = SQLiteArrivalSequenceCoordinator(path)
    statements = []
    coordinator._connection.set_trace_callback(statements.append)
    try:
        assert coordinator.reserve_range(source="test", timeframe="tick", count=3) == (1, 2, 3)
        assert coordinator.run_serialized(source="test", timeframe="tick", operation=lambda n: n) == 4
        assert coordinator.run_serialized_batch(
            source="test", timeframe="tick", count=2, operation=lambda ns: ns,
        ) == (5, 6)
        assert sum(sql.startswith("BEGIN IMMEDIATE") for sql in statements) == 3
        assert sum(sql.startswith("COMMIT") for sql in statements) == 3
        assert sum(sql.startswith("INSERT INTO arrival_sequence") for sql in statements) == 3
        assert sum(sql.startswith("SELECT last_sequence") for sql in statements) == (3 if legacy else 0)
    finally:
        coordinator.close()
    recovered = SQLiteArrivalSequenceCoordinator(path)
    try:
        assert recovered.reserve_range(source="test", timeframe="tick", count=1) == (7,)
    finally:
        recovered.close()


@pytest.mark.parametrize("legacy", [False, True])
def test_allocator_overflow_rolls_back_without_running_event_operation(tmp_path, monkeypatch, legacy):
    import sqlite3

    if not legacy and sqlite3.sqlite_version_info < (3, 35, 0):
        pytest.skip("SQLite RETURNING unavailable")
    if legacy:
        monkeypatch.setattr(sqlite3, "sqlite_version_info", (3, 34, 0))
    coordinator = SQLiteArrivalSequenceCoordinator(tmp_path / "overflow.sqlite3")
    maximum = (1 << 63) - 1
    called = []
    try:
        coordinator.ensure_at_least(source="test", timeframe="tick", minimum=maximum - 1)
        with pytest.raises(OverflowError):
            coordinator.run_serialized_batch(
                source="test", timeframe="tick", count=2, operation=called.append,
            )
        assert called == []
        assert coordinator.latest_reserved_sequence(source="test", timeframe="tick") == maximum - 1
        assert coordinator.reserve_range(source="test", timeframe="tick", count=1) == (maximum,)
        with pytest.raises(OverflowError):
            coordinator.run_serialized(source="test", timeframe="tick", operation=called.append)
        assert called == []
        assert coordinator.latest_reserved_sequence(source="test", timeframe="tick") == maximum
    finally:
        coordinator.close()


def test_batch_ledger_phase_diagnostics_preserve_full_sync_and_release_locks(tmp_path):
    import fcntl
    phases = {}
    coordinator = SQLiteArrivalSequenceCoordinator(tmp_path/"phase.sqlite3")
    def profile(phase, milliseconds):
        assert milliseconds >= 0
        with coordinator.lock_path.open("a+b") as handle:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        assert coordinator._ledger_lock.acquire(blocking=False)
        coordinator._ledger_lock.release()
        phases[phase] = milliseconds
    coordinator._profile_callback = profile
    try:
        assert coordinator._connection.execute("PRAGMA synchronous").fetchone()[0] == 2
        assert coordinator.run_serialized_batch(source="test",timeframe="tick",count=3,
            operation=lambda seq: seq) == (1,2,3)
        assert {"sequence_ledger_mutex_wait","sequence_ledger_begin","sequence_ledger_statement",
                "sequence_ledger_commit","sequence_ledger","event_operation","lock_hold"} <= phases.keys()
        assert coordinator.latest_reserved_sequence(source="test",timeframe="tick") == 3
    finally:
        coordinator.close()


def test_ensure_at_least_skips_unchanged_watermark_write(tmp_path):
    path = tmp_path/"watermark.sqlite3"
    coordinator = SQLiteArrivalSequenceCoordinator(path)
    try:
        coordinator.ensure_at_least(source="test",timeframe="tick",minimum=20)
        before = coordinator._connection.total_changes
        for minimum in (20,5,0):
            coordinator.ensure_at_least(source="test",timeframe="tick",minimum=minimum)
        assert coordinator._connection.total_changes == before
        coordinator.ensure_at_least(source="test",timeframe="tick",minimum=21)
        assert coordinator._connection.total_changes == before + 1
    finally:
        coordinator.close()
    recovered = SQLiteArrivalSequenceCoordinator(path)
    try:
        assert recovered.reserve_range(source="test",timeframe="tick",count=2)==(22,23)
    finally:
        recovered.close()


def test_ordered_reservation_reuses_durable_range_and_extends_without_gaps(tmp_path, monkeypatch):
    coordinator = SQLiteArrivalSequenceCoordinator(tmp_path / "journal.sqlite3")
    identity = {"source": "shared-index-runner", "timeframe": "tick"}
    reservations = []
    reserve = coordinator._reserve_durable_end

    def tracked(source, timeframe, count, **kwargs):
        reservations.append(count)
        return reserve(source, timeframe, count, **kwargs)

    monkeypatch.setattr(coordinator, "_reserve_durable_end", tracked)
    try:
        def allocate(count):
            return coordinator.run_serialized_batch(
                **identity, count=count, reservation_block_size=8, operation=lambda ids: ids)

        assert allocate(3) == (1, 2, 3)
        assert allocate(3) == (4, 5, 6)
        assert reservations == [8]
        assert allocate(4) == (7, 8, 9, 10)
        assert reservations == [8, 8]
        assert coordinator.latest_reserved_sequence(**identity) == 16
    finally:
        coordinator.close()


def test_ordered_reservation_fences_older_tail_after_competing_writer(tmp_path):
    path = tmp_path / "journal.sqlite3"
    first, second = SQLiteArrivalSequenceCoordinator(path), SQLiteArrivalSequenceCoordinator(path)
    identity = {"source": "shared-index-runner", "timeframe": "tick"}
    try:
        assert first.run_serialized_batch(
            **identity, count=2, reservation_block_size=8, operation=lambda ids: ids) == (1, 2)
        # Legacy peer uses exact reservation under the same ordered lock.
        assert second.run_serialized_batch(
            **identity, count=2, operation=lambda ids: ids) == (9, 10)
        assert first.run_serialized_batch(
            **identity, count=2, reservation_block_size=8, operation=lambda ids: ids) == (11, 12)
    finally:
        first.close()
        second.close()


def test_ordered_reservation_burns_uncertain_tail_and_restart(tmp_path):
    path = tmp_path / "journal.sqlite3"
    identity = {"source": "shared-index-runner", "timeframe": "tick"}
    first = SQLiteArrivalSequenceCoordinator(path)
    try:
        def fail(ids):
            assert ids == (1, 2)
            raise RuntimeError("uncertain event commit")

        with pytest.raises(RuntimeError, match="uncertain event commit"):
            first.run_serialized_batch(
                **identity, count=2, reservation_block_size=8, operation=fail)
        assert first.run_serialized_batch(
            **identity, count=1, reservation_block_size=8, operation=lambda ids: ids) == (9,)
    finally:
        first.close()
    recovered = SQLiteArrivalSequenceCoordinator(path)
    try:
        assert recovered.run_serialized_batch(
            **identity, count=1, reservation_block_size=8, operation=lambda ids: ids) == (17,)
    finally:
        recovered.close()
