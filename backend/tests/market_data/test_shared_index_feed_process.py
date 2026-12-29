"""Real process-boundary regression; all broker callbacks here are synthetic."""
import asyncio
import json
import multiprocessing
import os
from pathlib import Path
import subprocess
import sys
import time
from types import SimpleNamespace

from loguru import logger
import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.feed_owner_lease import PRODUCTION_FEED_OWNER_LOCK, acquire_feed_owner_lease
from app.market_data.shared_index_feed_process import serve_feed_owner, validate_configuration
from app.market_data.shared_index_process_snapshot import (
    FeedProcessSnapshotPublisher, FeedSnapshotUnavailable, MAX_BYTES,
    read_feed_process_snapshot, validate_snapshot_destination,
)
from app.market_data.shared_index_market_data_runner import SharedIndexMarketDataRunner
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from tests.market_data.test_shared_index_market_data_runner import FakeMaster, RunnerManager, FrozenDateTime, _rows, _wait_until


def _spot(manager, runner, underlying, token, price, timestamp):
    manager.callbacks[runner.lifecycle.SPOT_CONSUMER](MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", token), symbol=underlying,
        instrument_type=InstrumentType.INDEX, timestamp_ns=timestamp,
        exchange_timestamp_ns=timestamp, ltp=price, underlying=underlying,
        payload={"private_sdk_field": "must not cross process boundary"},
    ))


def _prepare(runner, manager):
    old = time.time_ns() - 60_000_000_000
    _spot(manager, runner, "NIFTY", "99001", 22000.0, old)
    _spot(manager, runner, "BANKNIFTY", "99002", 48000.0, old)
    assert _wait_until(lambda: runner._bootstrap_options_done and len(manager.registry.active_keys()) == 52, timeout=10)
    return old


def test_snapshot_canonical_roster_and_fail_closed_reader(tmp_path, monkeypatch):
    import app.market_data.shared_index_market_data_runner as module
    monkeypatch.setattr(module, "datetime", FrozenDateTime)
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(_rows()), manager=manager)
    # Simulate a previous generation's newer cached quote. An owner must not
    # feed that cache back through ingress as a broker observation. A distinct
    # delayed exchange frame should remain the exact exported source record.
    from app.market_data.shared_cache import put_market_data_record, get_shared_market_data_cache
    cached_key = InstrumentKey("NSE", "NSE", "99001")
    cached_time = time.time_ns()
    put_market_data_record(MarketDataRecord(
        instrument=cached_key, symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=cached_time, exchange_timestamp_ns=cached_time,
        underlying="NIFTY", ltp=99999.,
    ))
    runner.start()
    path = tmp_path / "snapshot.json"
    publisher = FeedProcessSnapshotPublisher(runner, path)
    try:
        old = _prepare(runner, manager)
        # Populate every descriptor (three physical affinity groups).
        for key in manager.registry.active_keys():
            d = manager.registry.get(key)
            if d.instrument_type == "index":
                continue
            consumer = runner.lifecycle.FUTURES_CONSUMER if d.instrument_type == "future" else runner.lifecycle.OPTIONS_CONSUMER
            manager.callbacks[consumer](MarketDataRecord(
                instrument=key, symbol=d.symbol, instrument_type=InstrumentType(d.instrument_type),
                timestamp_ns=old, exchange_timestamp_ns=old, ltp=100.,
                underlying=d.underlying, expiry=d.expiry, strike=d.strike,
                option_type=OptionType(d.option_type) if d.option_type else None,
            ))
        def captured_all():
            capture = runner.capture_process_export()
            return capture is not None and len(capture["records"]) == 52
        assert _wait_until(captured_all, timeout=10)
        assert _wait_until(publisher.publish_once)
        frame = read_feed_process_snapshot(path)
        assert frame.processing_ready
        assert len(frame.records) == len(frame.descriptors) == 52
        assert {d.preferred_socket_lane for d in frame.descriptors} == {0, 1, 2}
        assert {r.instrument.value: r.exchange_timestamp_ns for r in frame.records} == {
            d.key.value: old for d in frame.descriptors
        }
        assert all(not r.payload for r in frame.records)
        assert next(r for r in frame.records if r.instrument == cached_key).ltp == 22000.
        # The independent API preserves delayed exchange timestamps from
        # the same canonical mailbox, without reading the broker or database.
        from app.market_data.external_projection_api import _build_projection
        projection = json.loads(_build_projection(path).body)
        assert projection["processing_ready"] and projection["live_orders"] == "OFF"
        assert len(projection["records"]) == 52
        assert all(r["exchange_timestamp_ns"] == old and "payload" not in r
                   for r in projection["records"])
        raw = path.read_bytes()
        assert b"private_sdk_field" not in raw
        assert len(raw) < MAX_BYTES
        assert path.stat().st_mode & 0o777 == 0o640
        for modify in (
            lambda f: f.update(capture_monotonic_ns=1),
            lambda f: f["owner"].update(start_ticks=1),
            lambda f: f["owner"].update(pid=2**30),
            lambda f: f.update(records=f["records"] * 2),
            lambda f: f["records"][0].update(payload={"secret": True}),
            lambda f: f["descriptors"][0].update(tick_size=float("inf")),
            lambda f: f["lanes"].pop("spot"),
        ):
            damaged = json.loads(raw)
            modify(damaged)
            path.write_text(json.dumps(damaged))
            with pytest.raises(FeedSnapshotUnavailable):
                read_feed_process_snapshot(path)
        path.write_bytes(b"x" * (MAX_BYTES + 1))
        with pytest.raises(FeedSnapshotUnavailable):
            read_feed_process_snapshot(path)
        path.write_bytes(raw)
        link = tmp_path / "link.json"
        link.symlink_to(path)
        with pytest.raises(FeedSnapshotUnavailable):
            read_feed_process_snapshot(link)
        with pytest.raises(ValueError):
            validate_snapshot_destination(link)
        fifo = tmp_path / "pipe.json"
        os.mkfifo(fifo)
        with pytest.raises(FeedSnapshotUnavailable):
            read_feed_process_snapshot(fifo)
    finally:
        get_shared_market_data_cache().delete(cached_key.value)
        publisher.stop()
        runner.stop()


def test_destination_and_owner_configuration_refuse_unsafe_modes(tmp_path):
    path = tmp_path / "snapshot.json"
    settings = SimpleNamespace(
        SHARED_INDEX_OWNER_LOCK=PRODUCTION_FEED_OWNER_LOCK,
        SHARED_INDEX_OBSERVATION_JOURNAL_ENABLED=True,
        LIVE_MARKET_DATA_PERSISTENCE_ENABLED=False,
        SHARED_INDEX_OBSERVATION_JOURNAL_DB=str(tmp_path / "journal.sqlite"),
    )
    validate_configuration(settings, path)
    settings.SHARED_INDEX_SEGMENTED_SPOOL_ENABLED = True
    with pytest.raises(ValueError, match="requires microbatch admission"):
        validate_configuration(settings, path)
    settings.SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED = True
    with pytest.raises(ValueError, match="requires continuation admission"):
        validate_configuration(settings, path)
    settings.SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED = True
    with pytest.raises(ValueError, match="requires isolated recorder"):
        validate_configuration(settings, path)
    settings.SHARED_INDEX_RECORDER_PROCESS_ENABLED = True
    validate_configuration(settings, path)
    settings.SHARED_INDEX_EMBEDDED_RECEIPT_ADMISSION_ENABLED = True
    with pytest.raises(ValueError, match="cannot be combined with isolated recorder"):
        validate_configuration(settings, path)
    settings.SHARED_INDEX_EMBEDDED_RECEIPT_ADMISSION_ENABLED = False
    seg_dir = Path(settings.SHARED_INDEX_OBSERVATION_JOURNAL_DB + ".spool.segments")
    seg_dir.mkdir()
    with pytest.raises(ValueError, match="overlaps segmented spool"):
        validate_configuration(settings, seg_dir / "snapshot.json")
    with pytest.raises(ValueError):
        validate_snapshot_destination(path, protected_paths=(path,))
    path.write_text('{"unrelated":"data"}')
    with pytest.raises(ValueError):
        validate_configuration(settings, path)
    assert path.read_text() == '{"unrelated":"data"}'
    path.unlink()
    settings.SHARED_INDEX_OWNER_LOCK = str(tmp_path / "different.lock")
    with pytest.raises(ValueError):
        validate_configuration(settings, path)
    settings.SHARED_INDEX_OWNER_LOCK = PRODUCTION_FEED_OWNER_LOCK
    settings.SHARED_INDEX_OBSERVATION_JOURNAL_ENABLED = False
    with pytest.raises(ValueError):
        validate_configuration(settings, path)


def _owner_process(directory, stop, result):
    import app.market_data.shared_index_market_data_runner as module
    module.datetime = FrozenDateTime
    directory = Path(directory)
    acquire_feed_owner_lease(str(directory / "owner.lock"))
    journal = SharedIndexObservationJournal(
        str(directory / "journal.sqlite"), spool_path=str(directory / "feed.spool"),
        flush_seconds=.05, spool_batch_wait_seconds=.001,
    )
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(
        instrument_master=FakeMaster(_rows()), manager=manager, admit=journal.admit_with_sequence,
    )
    publisher = FeedProcessSnapshotPublisher(runner, directory / "snapshot.json", interval_seconds=.1)

    async def run():
        stopped = asyncio.Event()
        owner = asyncio.create_task(serve_feed_owner(runner, journal, publisher, logger=logger, stopped=stopped))
        try:
            assert await asyncio.to_thread(_wait_until, lambda: runner.capture_process_export() is not None and len(manager.registry.active_keys()) == 4, 15)
            await asyncio.to_thread(_prepare, runner, manager)
            # Continue ingress while an independent reader churns CPU and reads.
            sent = 0
            while not stop.is_set():
                for _ in range(5):
                    _spot(manager, runner, "NIFTY", "99001", 22000., time.time_ns())
                    sent += 1
                await asyncio.sleep(.025)
            assert await asyncio.to_thread(_wait_until, lambda: journal.recorder_snapshot().get("sqlite_committed", 0) >= sent + 2, 15)
            result.put((sent, journal.recorder_snapshot()["sqlite_committed"]))
        finally:
            stopped.set()
            await owner
    asyncio.run(run())


def test_dedicated_owner_survives_reader_cpu_and_exit(tmp_path):
    ctx = multiprocessing.get_context("spawn")
    stop, result = ctx.Event(), ctx.Queue()
    owner = ctx.Process(target=_owner_process, args=(str(tmp_path), stop, result))
    owner.start()
    path = tmp_path / "snapshot.json"
    hog = None
    try:
        def ready():
            try:
                return read_feed_process_snapshot(path).processing_ready
            except FeedSnapshotUnavailable:
                return False
        assert _wait_until(ready, timeout=35), f"owner exit={owner.exitcode}"
        first = read_feed_process_snapshot(path)
        assert first.owner_pid == owner.pid != os.getpid()
        contender = subprocess.run(
            [sys.executable, "-c", "from app.market_data.feed_owner_lease import acquire_feed_owner_lease; import sys; acquire_feed_owner_lease(sys.argv[1])", str(tmp_path / "owner.lock")],
            capture_output=True, text=True, timeout=10,
        )
        assert contender.returncode != 0 and "another process owns" in contender.stderr
        hog = subprocess.Popen([sys.executable, "-c",
            "import sys,json; from pathlib import Path; p=Path(sys.argv[1]);\nwhile True: json.loads(p.read_bytes()); sum(i*i for i in range(20000))",
            str(path)])
        time.sleep(1.0)
        middle = read_feed_process_snapshot(path)
        assert middle.sequence > first.sequence
        hog.kill()
        hog.wait(timeout=5)
        time.sleep(.5)
        last = read_feed_process_snapshot(path)
        assert last.sequence > middle.sequence and last.owner_instance == first.owner_instance
        stop.set()
        sent, committed = result.get(timeout=20)
        assert sent >= 100 and committed >= sent + 2
        owner.join(timeout=20)
        assert owner.exitcode == 0
        # Even a recent heartbeat cannot impersonate the retired owner.
        with pytest.raises(FeedSnapshotUnavailable):
            read_feed_process_snapshot(path)
    finally:
        stop.set()
        if hog is not None and hog.poll() is None:
            hog.kill()
            hog.wait(timeout=5)
        owner.join(timeout=5)
        if owner.is_alive():
            owner.kill()
            owner.join(timeout=5)
        result.close()
        result.join_thread()


def test_strict_shutdown_keeps_durable_handles_open_if_owner_retirement_fails():
    from unittest.mock import AsyncMock, Mock

    async def exercise():
        runner = Mock()
        runner.health_snapshot.return_value = {"enabled": True}
        journal = Mock()
        journal.recorder_snapshot.return_value = {"failed": False}
        publisher = Mock()
        publisher.stop.return_value = True
        worker = Mock()
        worker.close = AsyncMock(side_effect=TimeoutError("worker retirement timed out"))
        manager_close = Mock()
        stopped = asyncio.Event()
        stopped.set()
        with pytest.raises(TimeoutError, match="retirement"):
            await serve_feed_owner(
                runner, journal, publisher, logger=logger, stopped=stopped,
                lifecycle_worker=worker, manager_close=manager_close,
            )
        publisher.stop.assert_called_once()
        worker.close.assert_awaited_once()
        journal.close.assert_not_called()
        manager_close.assert_not_called()

    asyncio.run(exercise())


def test_optional_roster_dictionary_config_requires_separate_provisioned_directory(tmp_path):
    from types import SimpleNamespace
    from app.market_data.feed_owner_lease import PRODUCTION_FEED_OWNER_LOCK
    settings=SimpleNamespace(
        SHARED_INDEX_OWNER_LOCK=PRODUCTION_FEED_OWNER_LOCK,
        SHARED_INDEX_OBSERVATION_JOURNAL_ENABLED=True,
        LIVE_MARKET_DATA_PERSISTENCE_ENABLED=False,
        SHARED_INDEX_OBSERVATION_JOURNAL_DB=str(tmp_path/"journal.sqlite3"),
    )
    roster=tmp_path/"rosters"
    roster.mkdir()
    snapshot=tmp_path/"snapshot.json"
    validate_configuration(settings,snapshot,roster_dictionary_directory=roster)
    with pytest.raises(ValueError,match="overlaps"):
        validate_configuration(settings,snapshot,roster_dictionary_directory=tmp_path)
    with pytest.raises(OSError):
        validate_configuration(settings,snapshot,roster_dictionary_directory=tmp_path/"absent")
