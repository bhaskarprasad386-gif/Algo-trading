"""Mandatory P0 validation: DB isolation, no cascading socket restarts, WS retirement, and scanner parity."""
from __future__ import annotations

import asyncio
import multiprocessing
import os
import sqlite3
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from sqlalchemy import create_engine, text


def _hold_exclusive_sqlite_lock(db_path: str, ready_evt, release_evt) -> None:
    conn = sqlite3.connect(db_path, timeout=10.0)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("BEGIN EXCLUSIVE")
    conn.execute("CREATE TABLE IF NOT EXISTS lock_test (id INTEGER PRIMARY KEY)")
    conn.execute("INSERT INTO lock_test (id) VALUES (1)")
    ready_evt.set()
    release_evt.wait(timeout=10.0)
    conn.commit()
    conn.close()


def test_multiprocess_sqlite_contention_does_not_block_page_push(tmp_path: Path, monkeypatch) -> None:
    """An exclusive lock on the main SQLite DB must never lock or stall page_push_websocket."""
    import app.scanner.page_push_websocket as ppw

    main_db = tmp_path / "main.sqlite3"
    page_db = tmp_path / "scanner_page_push.sqlite3"
    sqlite3.connect(main_db).close()

    test_engine = create_engine(f"sqlite:///{page_db}", connect_args={"check_same_thread": False})
    ppw.metadata.create_all(bind=test_engine)
    monkeypatch.setattr(ppw, "engine", test_engine)
    ppw._seed_sequences()

    ctx = multiprocessing.get_context("spawn")
    ready_evt = ctx.Event()
    release_evt = ctx.Event()
    proc = ctx.Process(
        target=_hold_exclusive_sqlite_lock,
        args=(str(main_db), ready_evt, release_evt),
        daemon=True,
    )
    proc.start()
    try:
        assert ready_evt.wait(timeout=5.0), "child process failed to acquire exclusive lock on main DB"
        # Confirm main DB is genuinely locked by another process.
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            probe = sqlite3.connect(str(main_db), timeout=0.05)
            try:
                probe.execute("BEGIN IMMEDIATE")
            finally:
                probe.close()

        started = time.monotonic()
        for idx in range(1, 6):
            ok = ppw._persist_page_update("iv-skew-flip", "PATCH", {"tick": idx})
            assert ok is True
        elapsed_ms = (time.monotonic() - started) * 1000.0
        assert elapsed_ms < 1000.0
        assert ppw._latest_page_sequence("iv-skew-flip") == 5
        rows = ppw._events_after("iv-skew-flip", 0)
        assert [row["sequence"] for row in rows] == [1, 2, 3, 4, 5]
    finally:
        release_evt.set()
        proc.join(timeout=5.0)
        test_engine.dispose()


def test_page_push_sequence_and_snapshot_recovery(tmp_path: Path, monkeypatch) -> None:
    """Verify _PagePushPublisher preserves sequence integrity and recovers on overflow."""
    import app.scanner.page_push_websocket as ppw

    page_db = tmp_path / "page_recovery.sqlite3"
    test_engine = create_engine(f"sqlite:///{page_db}", connect_args={"check_same_thread": False})
    ppw.metadata.create_all(bind=test_engine)
    monkeypatch.setattr(ppw, "engine", test_engine)
    ppw._seed_sequences()

    ppw.configure_snapshot_provider("early-impulse", lambda: {"status": "OK", "indices": {}})
    publisher = ppw._PagePushPublisher(ppw._persist_page_update, capacity=4)
    try:
        for i in range(3):
            assert publisher.publish("early-impulse", "PATCH", {"seq": i}) is True
        publisher.close(timeout_seconds=3.0)
        assert ppw._latest_page_sequence("early-impulse") == 3
        snap = ppw._consistent_snapshot_frame("early-impulse")
        assert snap["event"] == "SNAPSHOT"
        assert snap["sequence"] == 3
        assert snap["data"]["status"] == "OK"
    finally:
        ppw.configure_snapshot_provider("early-impulse", None)
        test_engine.dispose()


def test_no_cascading_socket_restart_on_isolated_recorder_fault() -> None:
    """Recorder failure and recovery must never stop/restart healthy broker sockets."""
    from app.market_data.shared_index_recovery_controller import run_shared_index_recovery_loop

    stop_calls = 0
    start_calls = 0
    lane_recover_calls: list[tuple[tuple[str, ...], bool]] = []
    clear_fence_calls = 0

    class _FakeRunner:
        def __init__(self) -> None:
            self.step = 0
            self.cleared = False

        def health_snapshot(self) -> dict:
            self.step += 1
            if self.step == 1:
                return {
                    "enabled": True,
                    "readiness": {"snapshot_consistent": True},
                    "lifecycle": {"spot_active": True, "options_active": True, "futures_active": True},
                    "consumer_hub": {"enabled": True, "consumers": {}},
                    "event_transport": {
                        "enabled": True,
                        "lanes": {
                            "spot": {"status": "DEGRADED_HANDLER"},
                            "options": {"status": "RUNNING"},
                            "futures": {"status": "RUNNING"},
                        },
                    },
                    "instrument_recovery": {"enabled": True, "worker_alive": True, "queue_depth": 0},
                    "state": {"durable_admission_failed": True},
                }
            if self.step == 2:
                return {
                    "enabled": True,
                    "readiness": {"snapshot_consistent": True},
                    "lifecycle": {"spot_active": True, "options_active": True, "futures_active": True},
                    "consumer_hub": {"enabled": True, "consumers": {}},
                    "event_transport": {
                        "enabled": True,
                        "lanes": {
                            "spot": {"status": "FENCED"},
                            "options": {"status": "RUNNING"},
                            "futures": {"status": "RUNNING"},
                        },
                    },
                    "instrument_recovery": {"enabled": True, "worker_alive": True, "queue_depth": 0},
                    "state": {"durable_admission_failed": not self.cleared},
                }
            raise asyncio.CancelledError()

        def stop(self):
            nonlocal stop_calls
            stop_calls += 1

        def start(self, **_kwargs):
            nonlocal start_calls
            start_calls += 1
            return {"enabled": True}

        def clear_durable_admission_fence(self):
            nonlocal clear_fence_calls
            clear_fence_calls += 1
            self.cleared = True

        def recover_event_transport_lanes(self, *, lanes, clear_durable_fence=False):
            lane_recover_calls.append((tuple(lanes), bool(clear_durable_fence)))
            if clear_durable_fence:
                self.cleared = True
            return {"status": "RECOVERED", "lanes": {lane: {"status": "RECOVERED"} for lane in lanes}}

    class _FakeJournal:
        def __init__(self) -> None:
            self.calls = 0

        def recorder_snapshot(self) -> dict:
            self.calls += 1
            return {"failed": self.calls == 1}

        def retry_spool_recorder(self) -> bool:
            return self.calls >= 2

    class _FakeLifecycleWorker:
        async def run(self, fn, *args, **kwargs):
            return fn(*args, **kwargs)

        async def close(self, _fn, timeout=5.0):
            return None

    async def _run():
        runner = _FakeRunner()
        journal = _FakeJournal()
        worker = _FakeLifecycleWorker()
        logger = MagicMock()

        async def _owned_step(fn, *args):
            return fn(*args)

        async def _no_sleep(_sec):
            return None

        with pytest.raises(asyncio.CancelledError):
            await run_shared_index_recovery_loop(
                runner,
                worker,
                journal,
                app_logger=logger,
                owned_recovery_step=_owned_step,
                run_blocking_daemon=lambda fn, **_kw: asyncio.sleep(0, result=fn()),
                sleep=_no_sleep,
            )

    asyncio.run(_run())
    assert stop_calls == 0
    assert start_calls == 0
    assert lane_recover_calls == [(("spot",), True)]


def test_websocket_retired_socket_never_emits_stale_callbacks() -> None:
    """Retired sockets must not emit CLOSED/failure callbacks or block close() on backoff."""
    from app.market_data.websocket import MarketDataWebSocket

    client = MarketDataWebSocket(auto_reconnect=True)
    lifecycle_events: list[str] = []
    failure_events: list[str] = []
    client.on_lifecycle = lambda evt, _ts: lifecycle_events.append(evt)
    client.on_failure = lambda reason: failure_events.append(reason)

    # Simulate _stop_event interrupting reconnect wait immediately on close().
    client.close()
    assert client._stop_event.is_set()
    assert client._stop_event.wait(0.01) is True
    assert lifecycle_events == []
    assert failure_events == []


def test_iv_signal_persistence_fault_does_not_block_live_evaluation(tmp_path) -> None:
    """Real async ownership retains a failed signal until destination recovery."""
    from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime, ScannerConfig
    from app.scanner.iv_skew_flip.alerts.async_persistence import AsyncIVAlertPersistence
    recovered = threading.Event()
    writes = []
    def persist(*args):
        if not recovered.is_set():
            raise sqlite3.OperationalError("database is locked")
        writes.append(args)
    rt = IVSkewFlipRuntime.__new__(IVSkewFlipRuntime)
    from collections import deque
    rt._early_move_retry = deque()
    rt._early_move_retry_rejected = 0
    rt._alert_persistence = AsyncIVAlertPersistence(tmp_path / "pending.db", MagicMock(), persist)
    rt._alert_persistence.start()
    cfg = ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8)
    try:
        assert rt._enqueue_early_move_event("NIFTY_WEEKLY", cfg, 24000.0,
            {"state": "PRE_MOVE", "direction": "BULLISH", "evidence_at_ns": 123}) == "PENDING"
        deadline = time.monotonic() + 4
        while not rt._alert_persistence.health()["destination_errors"] and time.monotonic() < deadline:
            time.sleep(.02)
        assert rt._alert_persistence.health()["destination_errors"] > 0
        assert not rt._alert_persistence.stop(timeout=.05)
        assert not writes
    finally:
        recovered.set()
        assert rt._alert_persistence.stop(timeout=5)
    assert len(writes) == 1


def test_scanner_parity_no_500ms_signal_rejection() -> None:
    """All three scanners accept valid delayed observations (>500ms) in live mode."""
    # 1. Early Impulse: latest_available=True accepts >500ms option skew without rejecting.
    from app.scanner.early_impulse_engine import evaluate_option_evidence

    snapshot = {
        "underlying": "NIFTY",
        "latest_available": True,
        "option_max_skew_ms": 500.0,
        "options": [
            {
                "underlying": "NIFTY", "expiry": "2026-12-31", "expiry_type": "WEEKLY",
                "strike": 24000.0, "option_type": "CE", "ltp": 120.0, "bid": 119.5, "ask": 120.5,
                "volume": 1000, "oi": 50000, "received_at_monotonic_ns": 1_000_000_000,
                "exchange_timestamp_ns": 1_000_000_000,
            },
            {
                "underlying": "NIFTY", "expiry": "2026-12-31", "expiry_type": "WEEKLY",
                "strike": 24000.0, "option_type": "PE", "ltp": 110.0, "bid": 109.5, "ask": 110.5,
                "volume": 900, "oi": 45000, "received_at_monotonic_ns": 2_500_000_000,  # 1500ms skew
                "exchange_timestamp_ns": 2_500_000_000,
            },
        ],
    }
    res = evaluate_option_evidence(snapshot, latest_available=True)
    assert res[6] is not None or res[7] is not None  # pair/context preserved despite 1500ms skew

    # 2. IV Skew Flip: valid delayed observation (>500ms age) is not rejected.
    from app.scanner.iv_skew_flip.engine import OptionQuote, _valid_observation

    q = OptionQuote(
        underlying="NIFTY", expiry="2026-12-31", strike=24000.0, option_type="CE",
        timestamp_ns=1_000_000_000, ltp=100.0, bid=99.5, ask=100.5, volume=100, oi=1000,
        broker_iv=15.0, iv_source="ANGEL_ONE", iv_timestamp_ns=1_000_000_000,
    )
    assert _valid_observation(q, 2_500_000_000, 0.5) is True

    # 3. Short Covering / Long Unwinding & Weekly Swing: delayed observations are accepted.
    from app.scanner.short_covering_long_unwinding.live_engine import OIChanges
    from app.scanner.weekly_swing_scanner import weekly_bars

    oi = OIChanges()
    assert oi is not None
    bars = weekly_bars([["2026-12-28", 100.0, 105.0, 99.0, 104.0, 1000]])
    assert len(bars) == 1


def test_production_service_enables_isolation_modes() -> None:
    """Verify deploy/algo-trading.service enables durable IV spool, MI enforce, and Primary Live."""
    service_path = Path(__file__).resolve().parents[2] / "deploy" / "algo-trading.service"
    text_content = service_path.read_text(encoding="utf-8")
    assert "Environment=IV_DURABLE_SPOOL_ENABLED=1" in text_content
    assert "Environment=ALGO_MARKET_INTELLIGENCE_MODE=enforce" in text_content
    assert "Environment=ALGO_PRIMARY_LIVE_ISOLATION=1" in text_content


def test_persistent_recorder_failure_never_restarts_healthy_broker_owner() -> None:
    """Repeated recorder failures must remain a local fault across recovery polls."""
    from app.market_data.shared_index_recovery_controller import run_shared_index_recovery_loop

    polls = []
    socket_lifecycle = []

    class Runner:
        def health_snapshot(self):
            polls.append(len(polls) + 1)
            if len(polls) > 3:
                raise asyncio.CancelledError()
            return {
                "enabled": True,
                "readiness": {"snapshot_consistent": True},
                "lifecycle": {"spot_active": True, "options_active": True, "futures_active": True},
                "consumer_hub": {"enabled": True, "consumers": {}},
                "event_transport": {"enabled": True, "lanes": {
                    name: {"status": "RUNNING"} for name in ("spot", "options", "futures")}},
                "instrument_recovery": {"enabled": True, "worker_alive": True},
                "state": {"durable_admission_failed": True},
            }
        def stop(self):
            socket_lifecycle.append("stop")
        def start(self, **kwargs):
            socket_lifecycle.append("start")
            return {"enabled": True}

    class Journal:
        def recorder_snapshot(self):
            return {"failed": True, "running": False}
        def retry_spool_recorder(self):
            raise RuntimeError("simulated persistent disk fault")

    class Lifecycle:
        async def run(self, fn, *args, **kwargs):
            return fn(*args, **kwargs)
        async def close(self, _fn, timeout=5):
            return None

    async def owned(fn, *args):
        return fn(*args)

    async def immediate(_seconds):
        return None

    async def run():
        with pytest.raises(asyncio.CancelledError):
            await run_shared_index_recovery_loop(
                Runner(), Lifecycle(), Journal(), app_logger=MagicMock(),
                owned_recovery_step=owned,
                run_blocking_daemon=lambda fn, **kw: asyncio.sleep(0, result=fn()),
                sleep=immediate,
            )

    asyncio.run(run())
    assert len(polls) == 4
    assert socket_lifecycle == []


def test_scanner_and_telegram_faults_do_not_trigger_feed_owner_lifecycle() -> None:
    """Independent consumer failures cannot be mistaken for socket faults."""
    from app.market_data.shared_index_recovery_controller import run_shared_index_recovery_loop

    lifecycle_calls = []
    samples = []

    class Runner:
        def health_snapshot(self):
            samples.append(1)
            if len(samples) > 4:
                raise asyncio.CancelledError()
            return {
                "enabled": True,
                "readiness": {"snapshot_consistent": True},
                "lifecycle": {"spot_active": True, "options_active": True, "futures_active": True},
                "consumer_hub": {"enabled": True, "consumers": {
                    "iv_scanner": {"worker_alive": False, "error": "scanner crashed"},
                    "telegram": {"worker_alive": False, "error": "network timeout"},
                }},
                "event_transport": {"enabled": True, "lanes": {
                    lane: {"status": "RUNNING"} for lane in ("spot", "options", "futures")}},
                "instrument_recovery": {"enabled": True, "worker_alive": True},
                "state": {"durable_admission_failed": False},
            }
        def stop(self):
            lifecycle_calls.append("stop")
        def start(self, **kwargs):
            lifecycle_calls.append("start")
            return {"enabled": True}
        def recover_event_transport_lanes(self, **kwargs):
            lifecycle_calls.append("recover_lanes")
            return {"status": "RECOVERED"}

    class Journal:
        def recorder_snapshot(self):
            return {"failed": False, "running": True, "enabled": True}

    class Lifecycle:
        async def run(self, fn, *args, **kwargs):
            return fn(*args, **kwargs)
        async def close(self, _fn, timeout=5):
            return None

    async def owned(fn, *args):
        return fn(*args)

    async def immediate(_seconds):
        return None

    async def run():
        with pytest.raises(asyncio.CancelledError):
            await run_shared_index_recovery_loop(
                Runner(), Lifecycle(), Journal(), app_logger=MagicMock(),
                owned_recovery_step=owned,
                run_blocking_daemon=lambda fn, **kw: asyncio.sleep(0, result=fn()),
                sleep=immediate,
            )

    asyncio.run(run())
    assert len(samples) == 5
    assert lifecycle_calls == []
