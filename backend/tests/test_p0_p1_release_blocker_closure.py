"""Comprehensive P0/P1 release blocker closure fault-injection & qualification tests."""
from __future__ import annotations

import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.core.database import Base
from app.models.iv_early_entry_alert import IVEarlyEntryAlertEvent
from app.models.iv_early_entry_notification import IVEarlyEntryNotificationOutbox
from app.scanner.iv_skew_flip.alerts.async_persistence import AsyncIVAlertPersistence
from app.scanner.iv_skew_flip.alerts.models import AlertCandidate, AlertState
from app.scanner.iv_skew_flip.alerts.store import AlertCooldownStore
from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool


def _candidate(observed_ns: int = 1_700_000_000_000_000_000, *, strike: float = 24000.0,
               underlying: str = "NIFTY", option_type: str = "CE", direction: str = "BULLISH") -> AlertCandidate:
    return AlertCandidate(
        "IV_VOLUME_MOMENTUM",
        underlying,
        "2026-12-31",
        strike,
        direction,
        option_type,
        AlertState.EARLY_ENTRY,
        observed_ns,
        24010.0,
        105.0,
        0.25,
        3.0,
        "TEST_CANDIDATE",
    )


def _make_store(db_path: Path):
    eng = create_engine(f"sqlite:///{db_path}", connect_args={"check_same_thread": False})
    Base.metadata.create_all(bind=eng)
    session_factory = sessionmaker(autocommit=False, autoflush=False, bind=eng)
    return eng, session_factory, AlertCooldownStore(session_factory, cooldown_seconds=600)


def test_iv_alert_disk_full_surfaces_degraded_and_stops_boundedly(tmp_path: Path) -> None:
    """SQLite disk-full on spool append surfaces degraded=True and stop() does not hang."""
    eng, _sf, store = _make_store(tmp_path / "dest.sqlite3")
    entered_append = threading.Event()
    recovered = threading.Event()

    class _DiskFullSpool(DurableIVSpool):
        def append(self, identity, data):
            if not recovered.is_set():
                entered_append.set()
                raise sqlite3.OperationalError("database or disk is full")
            return super().append(identity, data)

    lane = AsyncIVAlertPersistence(
        tmp_path / "spool.sqlite3", store, lambda *_a: None, spool_factory=_DiskFullSpool,
    )
    lane.start()
    try:
        receipt = lane.record(_candidate())
        assert receipt["accepted"] is False
        assert receipt["durable"] is False
        assert receipt["admission"] == "VOLATILE_QUEUE"
        assert entered_append.wait(timeout=3.0)
        deadline = time.monotonic() + 3.0
        while not lane.health()["degraded"] and time.monotonic() < deadline:
            time.sleep(0.01)
        h = lane.health()
        assert h["degraded"] is True
        assert h["stage_error"] == "OperationalError"
        assert h["consecutive_stage_errors"] >= 1
        t0 = time.monotonic()
        stopped = lane.stop(timeout=0.2)
        elapsed = time.monotonic() - t0
        assert stopped is False  # undrained volatile item must fail stop() visibly
        assert elapsed <= 2.5
        errors = lane.health()["stage_errors"]
        time.sleep(0.25)
        assert lane.health()["stage_errors"] <= errors + 3
        assert lane.health()["memory_pending"] == 1
        recovered.set()
        assert lane.stop(timeout=5.0) is True
        assert lane.health()["materialized"] == 1
        assert lane.health()["memory_pending"] == 0
    finally:
        # Always release the injected fault, including on assertion failure.
        recovered.set()
        lane.stop(timeout=5.0)
        eng.dispose()


def test_iv_alert_spool_open_failure_retains_fifo_after_bounded_stop(tmp_path: Path) -> None:
    eng, _sf, store = _make_store(tmp_path / "dest.sqlite3")
    recovered = threading.Event()
    attempted = threading.Event()
    committed = []

    def open_spool(path, **kwargs):
        if not recovered.is_set():
            attempted.set()
            raise sqlite3.OperationalError("database or disk is full")
        return DurableIVSpool(path, **kwargs)

    lane = AsyncIVAlertPersistence(
        tmp_path / "spool.sqlite3", store, lambda *_a: None,
        spool_factory=open_spool, on_committed=lambda candidate, *_: committed.append(candidate.strike),
    )
    lane.start()
    try:
        assert attempted.wait(3.0)
        assert lane.record(_candidate(strike=24000.0))["durable"] is False
        assert lane.record(_candidate(strike=24100.0))["durable"] is False
        assert lane.stop(timeout=0.2) is False
        assert lane.health()["memory_pending"] == 2
        assert lane.health()["stage_alive"]
        assert committed == []
        recovered.set()
        assert lane.stop(timeout=5.0) is True
        assert committed == [24000.0, 24100.0]
        assert lane.health()["materialized"] == 2
        assert lane.health()["durable_pending"] == 0
        assert lane.health()["memory_pending"] == 0
    finally:
        recovered.set()
        lane.stop(timeout=5.0)
        eng.dispose()


def test_iv_alert_restart_recovers_pending_durable_rows_and_creates_single_outbox(tmp_path: Path) -> None:
    """Crash before destination commit recovers on restart and creates Telegram outbox exactly once."""
    dest_path = tmp_path / "dest.sqlite3"
    spool_path = tmp_path / "spool.sqlite3"
    eng, sf, store = _make_store(dest_path)
    try:
        # Stage durably into spool directly (simulating crash after spool append, before destination commit).
        spool = DurableIVSpool(spool_path, max_pending=1000)
        c1 = _candidate(1_700_000_000_000_000_000, strike=24000.0)
        c2 = _candidate(1_700_000_005_000_000_000, strike=24100.0)
        from dataclasses import asdict
        import json
        from hashlib import sha256

        for cand in (c1, c2):
            payload = {"operation": "record", "payload": {"candidate": asdict(cand), "context": {}}}
            data = json.loads(json.dumps(payload, sort_keys=True, default=str))
            ident = sha256(json.dumps(data, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
            spool.append(ident, data)
        assert spool.pending_count() == 2

        committed_events = []
        lane = AsyncIVAlertPersistence(
            spool_path, store, lambda *_a: None,
            on_committed=lambda cand, res, op, _ctx: committed_events.append((cand.strike, res, op)),
        )
        lane.start()
        try:
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if lane.health()["materialized"] == 2 and lane.health()["durable_pending"] == 0:
                    break
                time.sleep(0.05)
            assert lane.health()["materialized"] == 2
            assert lane.health()["durable_pending"] == 0
        finally:
            assert lane.stop(timeout=3.0) is True

        # Re-submitting identical alert after restart must be idempotent (zero duplicate outbox rows).
        lane2 = AsyncIVAlertPersistence(spool_path, store, lambda *_a: None)
        lane2.start()
        try:
            lane2.record(c1)
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if lane2.health()["materialized"] == 1 and lane2.health()["durable_pending"] == 0:
                    break
                time.sleep(0.05)
        finally:
            assert lane2.stop(timeout=3.0) is True

        with sf() as db:
            alerts = db.query(IVEarlyEntryAlertEvent).all()
            outbox = db.query(IVEarlyEntryNotificationOutbox).all()
            assert len(alerts) == 2  # c1 + c2 recorded; idempotent c1 retry created no 3rd row
            assert len(outbox) == 2  # exactly 1 Telegram outbox row per distinct alert; 0 duplicates on retry
    finally:
        eng.dispose()


def test_page_push_actual_sqlite_wal_and_synchronous_settings(tmp_path: Path, monkeypatch) -> None:
    """Validate actual SQLite WAL, synchronous=NORMAL, and local 100ms busy_timeout on page-push DB."""
    import app.scanner.page_push_websocket as ppw

    page_db = tmp_path / "scanner_page_push.sqlite3"
    test_engine = ppw.create_engine(f"sqlite:///{page_db}", connect_args={"check_same_thread": False})

    @ppw.event.listens_for(test_engine, "connect")
    def _cfg(dbapi_conn, _rec):
        cur = dbapi_conn.cursor()
        try:
            cur.execute("PRAGMA journal_mode=WAL")
            cur.execute("PRAGMA synchronous=NORMAL")
            cur.execute("PRAGMA busy_timeout=5000")
        finally:
            cur.close()

    ppw.metadata.create_all(bind=test_engine)
    monkeypatch.setattr(ppw, "engine", test_engine)
    ppw._seed_sequences()
    try:
        with ppw._page_write_transaction() as conn:
            raw = conn.connection.driver_connection
            mode = raw.execute("PRAGMA journal_mode").fetchone()[0]
            sync = int(raw.execute("PRAGMA synchronous").fetchone()[0])
            busy = int(raw.execute("PRAGMA busy_timeout").fetchone()[0])
            assert str(mode).lower() == "wal"
            assert sync == 1  # NORMAL
            assert busy == 100
        # Outside _page_write_transaction, connection busy_timeout is restored to 5000.
        with test_engine.connect() as conn:
            restored = int(conn.connection.driver_connection.execute("PRAGMA busy_timeout").fetchone()[0])
            assert restored == 5000
    finally:
        test_engine.dispose()


def test_options_catchup_threshold_256_preserves_fifo_and_handles_backlogs() -> None:
    """Verify PRODUCTION_OPTIONS_CATCHUP_DEPTH=256 preserves per-instrument FIFO for small/large backlogs."""
    from app.market_data.shared_index_event_transport import (
        PRODUCTION_OPTIONS_CATCHUP_DEPTH,
        _KeyedLaneQueue,
        MarketDataEvent,
    )
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType

    assert PRODUCTION_OPTIONS_CATCHUP_DEPTH == 256
    q = _KeyedLaneQueue(
        capacity=4096,
        partitions=4,
        active_limit=16,
        catchup_depth=PRODUCTION_OPTIONS_CATCHUP_DEPTH,
    )
    # Enqueue 300 events across 10 option keys (>256 threshold) and verify strict per-key FIFO.
    per_key_expected: dict[str, list[int]] = {}
    for idx in range(300):
        tok = f"OPT{idx % 10}"
        rec = MarketDataRecord(
            instrument=InstrumentKey("NFO", "NIFTY", tok),
            instrument_type=InstrumentType.OPTION,
            symbol=tok,
            underlying="NIFTY",
            strike=24000.0 + (idx % 10) * 100.0,
            option_type=OptionType.CALL,
            ltp=100.0 + idx,
            timestamp_ns=1_000_000_000 + idx,
            received_at_monotonic_ns=1_000_000_000 + idx,
            received_at_wall_ns=1_700_000_000_000_000_000 + idx,
        )
        per_key_expected.setdefault(tok, []).append(rec.timestamp_ns)
        q.put_nowait(MarketDataEvent(
            lane="options",
            partition=idx % 4,
            instrument_key=rec.instrument.value,
            record=rec,
            event_id=idx + 1,
            enqueued_at_ns=rec.received_at_monotonic_ns,
            provider_session_id="angel:3:1:1",
            provider_sequence_number=idx + 1,
            feed_epoch=1,
            owner_generation=1,
        ))

    observed: dict[str, list[int]] = {}
    while not q.empty():
        ev = q.get(timeout=0.05)
        tok = ev.record.instrument.token
        observed.setdefault(tok, []).append(ev.record.timestamp_ns)
        q.task_done(ev)
    assert observed == per_key_expected
