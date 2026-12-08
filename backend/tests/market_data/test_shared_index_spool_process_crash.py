from __future__ import annotations

import os
import subprocess
import sys
import textwrap
import time
from pathlib import Path

from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool


def _run_crash_child(script: str, *args: str, expected_exit: int) -> None:
    backend_root = Path(__file__).resolve().parents[2]
    env = dict(os.environ)
    current = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = str(backend_root) + (os.pathsep + current if current else "")
    completed = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(script), *args],
        cwd=backend_root,
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert completed.returncode == expected_exit, (
        f"crash child exit={completed.returncode}, stdout={completed.stdout}, "
        f"stderr={completed.stderr}"
    )


def _wait_until(predicate, timeout: float = 4.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    assert predicate(), "recovery condition did not become true before timeout"


def test_process_crash_after_spool_fsync_before_sqlite_commit_replays(tmp_path):
    db = str(tmp_path / "hard-crash-append.sqlite3")
    spool = str(tmp_path / "hard-crash-append.spool")
    _run_crash_child(
        """
        import os, sys, time
        from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
        from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal

        journal = SharedIndexObservationJournal(sys.argv[1], spool_path=sys.argv[2])
        recorder = journal._spool_recorder
        original = recorder.spool.append_many
        def fsync_then_crash(payloads):
            original(payloads)
            os._exit(73)
        recorder.spool.append_many = fsync_then_crash
        record = MarketDataRecord(
            instrument=InstrumentKey("NSE", "NSE", "HARD-CRASH"),
            symbol="HARD-CRASH",
            instrument_type=InstrumentType.INDEX,
            timestamp_ns=time.time_ns(),
            ltp=25000.0,
            underlying="NIFTY",
            received_at_wall_ns=time.time_ns(),
        )
        journal.admit(record)
        os._exit(74)
        """,
        db,
        spool,
        expected_exit=73,
    )

    recovered = SharedIndexObservationJournal(db, spool_path=spool, spool_batch_wait_seconds=0.0)
    recovered.start()
    try:
        _wait_until(lambda: recovered.snapshot()["recorder"]["sqlite_committed"] == 1)
        events = recovered.replay_arrivals_page(instrument="NSE:NSE:HARD-CRASH", limit=10)["events"]
        assert len(events) == 1
        assert events[0].payload["ltp"] == 25000.0
        assert recovered.snapshot()["recorder"]["pending_bytes"] == 0
    finally:
        recovered.close(timeout=4.0)


def test_process_crash_after_sqlite_commit_before_checkpoint_is_idempotent(tmp_path):
    db = str(tmp_path / "hard-crash-commit.sqlite3")
    spool = str(tmp_path / "hard-crash-commit.spool")
    _run_crash_child(
        """
        import os, sys, time
        from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
        from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal

        journal = SharedIndexObservationJournal(
            sys.argv[1], spool_path=sys.argv[2], spool_batch_wait_seconds=0.0
        )
        recorder = journal._spool_recorder
        def crash_before_checkpoint(_offset):
            os._exit(74)
        recorder._save_checkpoint = crash_before_checkpoint
        journal.start()
        record = MarketDataRecord(
            instrument=InstrumentKey("NSE", "NSE", "HARD-CRASH-COMMIT"),
            symbol="HARD-CRASH-COMMIT",
            instrument_type=InstrumentType.INDEX,
            timestamp_ns=time.time_ns(),
            ltp=25001.0,
            underlying="NIFTY",
            received_at_wall_ns=time.time_ns(),
        )
        journal.admit(record)
        time.sleep(10)
        os._exit(75)
        """,
        db,
        spool,
        expected_exit=74,
    )

    recovered = SharedIndexObservationJournal(db, spool_path=spool, spool_batch_wait_seconds=0.0)
    recovered.start()
    try:
        _wait_until(
            lambda: recovered.snapshot()["recorder"]["sqlite_duplicates"] >= 1
            and not recovered.snapshot()["recorder"]["failed"]
        )
        events = recovered.replay_arrivals_page(
            instrument="NSE:NSE:HARD-CRASH-COMMIT", limit=10
        )["events"]
        assert len(events) == 1
        assert events[0].payload["ltp"] == 25001.0
        assert recovered.snapshot()["recorder"]["pending_bytes"] == 0
    finally:
        recovered.close(timeout=4.0)


def test_process_crash_after_compaction_replace_reopens_valid_tail(tmp_path):
    spool_path = str(tmp_path / "hard-crash-compact.spool")
    _run_crash_child(
        """
        import os, sys
        from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool

        spool = SharedIndexDurableSpool(sys.argv[1])
        offsets = spool.append_many([
            {"id": "committed-prefix"},
            {"id": "uncommitted-tail"},
        ])
        original_replace = os.replace
        def replace_then_crash(source, destination):
            original_replace(source, destination)
            os._exit(75)
        os.replace = replace_then_crash
        spool.compact_prefix(offsets[1])
        os._exit(76)
        """,
        spool_path,
        expected_exit=75,
    )

    recovered = SharedIndexDurableSpool(spool_path)
    try:
        frames = list(recovered.replay())
        assert len(frames) == 1
        assert frames[0][1] == {"id": "uncommitted-tail"}
    finally:
        recovered.close()


def test_process_crash_after_checkpoint_temp_fsync_before_replace_replays_idempotently(tmp_path):
    db = str(tmp_path / "hard-crash-checkpoint-temp.sqlite3")
    spool = str(tmp_path / "hard-crash-checkpoint-temp.spool")
    _run_crash_child(
        """
        import os, sys, time
        from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
        from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal

        journal = SharedIndexObservationJournal(
            sys.argv[1], spool_path=sys.argv[2], spool_batch_wait_seconds=0.0
        )
        record = MarketDataRecord(
            instrument=InstrumentKey("NSE", "NSE", "CHECKPOINT-TEMP"),
            symbol="CHECKPOINT-TEMP",
            instrument_type=InstrumentType.INDEX,
            timestamp_ns=time.time_ns(),
            ltp=25002.0,
            underlying="NIFTY",
            received_at_wall_ns=time.time_ns(),
        )
        # First make the callback frame durable, then start SQLite replay.
        assert journal.admit(record) is True
        original_fsync = os.fsync
        def fsync_then_crash(fd):
            original_fsync(fd)
            os._exit(77)
        os.fsync = fsync_then_crash
        journal.start()
        time.sleep(10)
        os._exit(78)
        """,
        db,
        spool,
        expected_exit=77,
    )

    recovered = SharedIndexObservationJournal(db, spool_path=spool, spool_batch_wait_seconds=0.0)
    recovered.start()
    try:
        _wait_until(
            lambda: recovered.snapshot()["recorder"]["sqlite_duplicates"] >= 1
            and not recovered.snapshot()["recorder"]["failed"]
        )
        events = recovered.replay_arrivals_page(
            instrument="NSE:NSE:CHECKPOINT-TEMP", limit=10
        )["events"]
        assert len(events) == 1
        assert events[0].payload["ltp"] == 25002.0
        assert recovered.snapshot()["recorder"]["pending_bytes"] == 0
    finally:
        recovered.close(timeout=4.0)


def test_process_crash_after_checkpoint_replace_preserves_committed_cursor(tmp_path):
    db = str(tmp_path / "hard-crash-checkpoint-replace.sqlite3")
    spool = str(tmp_path / "hard-crash-checkpoint-replace.spool")
    _run_crash_child(
        """
        import os, sys, time
        from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
        from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal

        journal = SharedIndexObservationJournal(
            sys.argv[1], spool_path=sys.argv[2], spool_batch_wait_seconds=0.0
        )
        recorder = journal._spool_recorder
        original_replace = os.replace
        checkpoint = str(recorder.checkpoint_path)
        def replace_then_crash(source, destination):
            original_replace(source, destination)
            if str(destination) == checkpoint:
                os._exit(79)
        os.replace = replace_then_crash
        journal.start()
        record = MarketDataRecord(
            instrument=InstrumentKey("NSE", "NSE", "CHECKPOINT-REPLACE"),
            symbol="CHECKPOINT-REPLACE",
            instrument_type=InstrumentType.INDEX,
            timestamp_ns=time.time_ns(),
            ltp=25003.0,
            underlying="NIFTY",
            received_at_wall_ns=time.time_ns(),
        )
        journal.admit(record)
        time.sleep(10)
        os._exit(80)
        """,
        db,
        spool,
        expected_exit=79,
    )

    recovered = SharedIndexObservationJournal(db, spool_path=spool, spool_batch_wait_seconds=0.0)
    recovered.start()
    try:
        _wait_until(
            lambda: recovered.snapshot()["recorder"]["pending_bytes"] == 0
            and not recovered.snapshot()["recorder"]["failed"]
        )
        events = recovered.replay_arrivals_page(
            instrument="NSE:NSE:CHECKPOINT-REPLACE", limit=10
        )["events"]
        assert len(events) == 1
        assert events[0].payload["ltp"] == 25003.0
        assert recovered.snapshot()["recorder"]["sqlite_committed"] == 0
        assert recovered.snapshot()["recorder"]["sqlite_duplicates"] == 0
    finally:
        recovered.close(timeout=4.0)


def test_process_crash_during_partial_frame_write_truncates_only_torn_tail(tmp_path):
    spool_path = str(tmp_path / "hard-crash-torn-tail.spool")
    _run_crash_child(
        """
        import os, sys
        from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool

        spool = SharedIndexDurableSpool(sys.argv[1])
        original_write = os.write
        def partial_write_then_crash(fd, data):
            if len(data) > 1:
                original_write(fd, data[: max(1, len(data) // 2)])
                os._exit(81)
            return original_write(fd, data)
        os.write = partial_write_then_crash
        spool.append({"id": "must-not-be-acknowledged"})
        os._exit(82)
        """,
        spool_path,
        expected_exit=81,
    )

    recovered = SharedIndexDurableSpool(spool_path)
    try:
        assert list(recovered.replay()) == []
        assert recovered.snapshot()["bytes"] == 0
    finally:
        recovered.close()


def test_concurrent_append_group_crash_recovers_only_complete_fsynced_frames(tmp_path):
    db = str(tmp_path / "concurrent-crash.sqlite3")
    spool = str(tmp_path / "concurrent-crash.spool")
    _run_crash_child(
        """
        import os, sys, time
        from threading import Barrier, Thread
        from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
        from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal

        count = 12
        journal = SharedIndexObservationJournal(
            sys.argv[1], spool_path=sys.argv[2], spool_batch_wait_seconds=0.01
        )
        recorder = journal._spool_recorder
        # Hold the append batch briefly so all barrier-released producers can
        # enter the same bounded group before the durable write starts.
        recorder._append_batch_wait_seconds = 0.05
        original = recorder.spool.append_many
        def fsync_group_then_crash(payloads):
            original(payloads)
            # Crash after a complete append group has been fsynced but before
            # any waiting producer receives its append acknowledgement.
            os._exit(83)
        recorder.spool.append_many = fsync_group_then_crash
        barrier = Barrier(count)
        def produce(index):
            record = MarketDataRecord(
                instrument=InstrumentKey("NSE", "NSE", f"CONCURRENT-{index}"),
                symbol=f"CONCURRENT-{index}",
                instrument_type=InstrumentType.INDEX,
                timestamp_ns=time.time_ns() + index,
                ltp=25000.0 + index,
                underlying="NIFTY",
                received_at_wall_ns=time.time_ns(),
            )
            barrier.wait(timeout=3.0)
            journal.admit(record)
        workers = [Thread(target=produce, args=(index,)) for index in range(count)]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=5.0)
        os._exit(84)
        """,
        db,
        spool,
        expected_exit=83,
    )

    recovered = SharedIndexObservationJournal(
        db, spool_path=spool, spool_batch_wait_seconds=0.0
    )
    recovered.start()
    try:
        _wait_until(
            lambda: recovered.snapshot()["recorder"]["sqlite_committed"] > 0
            and recovered.snapshot()["recorder"]["pending_bytes"] == 0
        )
        frames = list(recovered._spool_recorder.spool.replay())
        identities = [payload["receive_identity_ns"] for _offset, payload in frames]
        assert 2 <= len(frames) <= 12
        assert identities == sorted(identities)
        assert len(identities) == len(set(identities))
        recovered_symbols = set()
        for index in range(12):
            events = recovered.replay_arrivals_page(
                instrument=f"NSE:NSE:CONCURRENT-{index}", limit=20
            )["events"]
            recovered_symbols.update(event.payload["symbol"] for event in events)
        assert len(recovered_symbols) == len(frames)
        assert all(symbol.startswith("CONCURRENT-") for symbol in recovered_symbols)
        assert not recovered.snapshot()["recorder"]["failed"]
    finally:
        recovered.close(timeout=4.0)



def test_process_crash_after_identity_block_commit_never_reuses_unused_ids(tmp_path):
    from app.market_data.arrival_sequence_coordinator import SQLiteArrivalSequenceCoordinator
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord

    db = str(tmp_path / "hard-crash-identity-block.sqlite3")
    spool = str(tmp_path / "hard-crash-identity-block.spool")
    _run_crash_child(
        """
        import os, sys, time
        from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
        from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal

        journal = SharedIndexObservationJournal(sys.argv[1], spool_path=sys.argv[2])
        recorder = journal._spool_recorder
        original = recorder._identity_coordinator.reserve_range
        def reserve_then_crash(**kwargs):
            original(**kwargs)
            os._exit(84)
        recorder._identity_coordinator.reserve_range = reserve_then_crash
        journal.admit(MarketDataRecord(
            instrument=InstrumentKey("NSE", "NSE", "NEVER-ACKNOWLEDGED"),
            symbol="NEVER-ACKNOWLEDGED", instrument_type=InstrumentType.INDEX,
            timestamp_ns=time.time_ns(), ltp=25000.0,
        ))
        os._exit(85)
        """,
        db, spool, expected_exit=84,
    )
    burned_high = SQLiteArrivalSequenceCoordinator(db).latest_reserved_sequence(
        source="shared-index-receive-identity", timeframe="tick"
    )
    recovered = SharedIndexObservationJournal(db, spool_path=spool)
    recorder = recovered._spool_recorder
    try:
        assert burned_high > 0
        assert list(recorder.spool.replay()) == []
        assert recovered.admit(MarketDataRecord(
            instrument=InstrumentKey("NSE", "NSE", "AFTER-IDENTITY-CRASH"),
            symbol="AFTER-IDENTITY-CRASH", instrument_type=InstrumentType.INDEX,
            timestamp_ns=time.time_ns(), ltp=25001.0,
        )) is True
        frames = list(recorder.spool.replay())
        assert len(frames) == 1
        assert frames[0][1]["receive_identity_ns"] > burned_high
        recovered.start()
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 1)
        events = recovered.replay_all_arrivals_page(limit=10)["events"]
        assert len(events) == 1
        assert events[0].payload["symbol"] == "AFTER-IDENTITY-CRASH"
    finally:
        recovered.close(timeout=4.0)


def test_process_crash_after_three_sqlite_batches_before_coalesced_checkpoint(tmp_path):
    db = str(tmp_path / "coalesced-crash.sqlite3")
    spool = str(tmp_path / "coalesced-crash.spool")
    _run_crash_child(
        """
        import os, sys, time
        from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
        from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal

        journal = SharedIndexObservationJournal(
            sys.argv[1], spool_path=sys.argv[2], spool_batch_size=1,
            spool_batch_wait_seconds=0.0, spool_checkpoint_interval_seconds=1.0,
            spool_checkpoint_max_frames=3,
        )
        recorder = journal._spool_recorder
        def crash_before_checkpoint(_offset):
            assert recorder._checkpoint_dirty_frames == 3
            assert recorder._checkpoint_cursor == 0
            assert recorder._metrics["sqlite_committed"] == 2
            os._exit(82)
        recorder._save_checkpoint = crash_before_checkpoint
        for i in range(3):
            assert journal.admit(MarketDataRecord(
                instrument=InstrumentKey("NSE", "NSE", "COALESCED"),
                symbol="COALESCED", instrument_type=InstrumentType.INDEX,
                timestamp_ns=time.time_ns(), ltp=25000.0 + i, underlying="NIFTY",
            ))
        journal.start()
        time.sleep(10)
        os._exit(83)
        """,
        db, spool, expected_exit=82,
    )
    recovered = SharedIndexObservationJournal(db, spool_path=spool, spool_batch_wait_seconds=0.0)
    recovered.start()
    try:
        _wait_until(lambda: recovered.snapshot()["recorder"]["sqlite_duplicates"] == 3)
        events = recovered.replay_arrivals_page(instrument="NSE:NSE:COALESCED", limit=10)["events"]
        assert [event.payload["ltp"] for event in events] == [25000., 25001., 25002.]
        recorder = recovered.snapshot()["recorder"]
        assert recorder["sqlite_committed"] == 0
        assert recorder["pending_bytes"] == 0
    finally:
        recovered.close(timeout=4.0)
