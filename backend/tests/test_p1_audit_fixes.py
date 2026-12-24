"""Consolidated regression tests for post-PR #1030 P1 audit fixes."""
from __future__ import annotations

import hashlib
import sqlite3
import subprocess
import sys
import time
import types
from pathlib import Path

import pytest

from app.scanner.early_impulse_durable_delivery import DurableImpulseDelivery
from app.scanner.early_impulse_durable_outbox import DurableImpulseOutbox
from app.scanner.short_covering_long_unwinding.positioning_telegram import PositioningOutbox


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


# ---------------------------------------------------------------------------
# 1. Early Impulse — Telegram HTTP 429 retry, restart, duplicate, bounded max
# ---------------------------------------------------------------------------

def test_early_impulse_outbox_429_retry_backoff_bounded_and_restart_safe(tmp_path):
    db_path = tmp_path / "impulse.sqlite3"
    # Legacy DB without attempts / next_attempt_at upgrades idempotently
    legacy = sqlite3.connect(db_path)
    legacy.executescript("""
        CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE alerts(
            id TEXT PRIMARY KEY, symbol TEXT NOT NULL, stage TEXT NOT NULL,
            message TEXT NOT NULL, source_ns INTEGER NOT NULL,
            status TEXT NOT NULL, attempt TEXT
        );
    """)
    legacy.close()

    box = DurableImpulseOutbox(db_path, destination=_sha("dest-1"), session="2026-12-24")
    try:
        eid = _sha("evt-429")
        assert box.enqueue(eid, "NIFTY", "ENTRY", "hello", 1_000_000_000) == "COMMITTED"
        assert box.enqueue(eid, "NIFTY", "ENTRY", "hello", 1_000_000_000) == "DUPLICATE"

        # Attempt 1 -> 429 RETRY with 5s backoff
        c1 = box.claim(now=100.0)
        assert c1 is not None
        assert box.finish(c1, "RETRY", retry_after=5.0, now=100.0, max_attempts=3) is True
        # Not claimable before backoff expires
        assert box.claim(now=104.0) is None
        st = box.status()
        assert st["pending_entries"] == 1
        assert st["retried"] == 1
        assert st["unknown"] == 0
    finally:
        box.close()

    # Restart preserves PENDING + backoff
    box2 = DurableImpulseOutbox(db_path, destination=_sha("dest-1"), session="2026-12-24")
    try:
        assert box2.claim(now=104.0) is None
        c2 = box2.claim(now=106.0)
        assert c2 is not None
        # Attempt 2 -> RETRY again
        assert box2.finish(c2, "RETRY", retry_after=2.0, now=106.0, max_attempts=3) is True
        # Attempt 3 -> succeeds
        c3 = box2.claim(now=109.0)
        assert c3 is not None
        assert box2.finish(c3, "SENT") is True
        assert box2.status()["sent"] == 1
        assert box2.status()["pending_entries"] == 0

        # Bounded max_attempts=2 transitions to terminal UNKNOWN on exhaustion
        eid2 = _sha("evt-exhaust")
        assert box2.enqueue(eid2, "NIFTY", "ENTRY", "hello2", 2_000_000_000) == "COMMITTED"
        a1 = box2.claim(now=200.0)
        assert box2.finish(a1, "RETRY", retry_after=1.0, now=200.0, max_attempts=2) is True
        a2 = box2.claim(now=202.0)
        assert box2.finish(a2, "RETRY", retry_after=1.0, now=202.0, max_attempts=2) is True
        assert box2.status()["unknown"] == 1
        assert box2.status()["pending_entries"] == 0
    finally:
        box2.close()


def test_early_impulse_delivery_retries_429_then_succeeds_and_handles_network_unknown(tmp_path):
    outcomes = [
        types.SimpleNamespace(ok=False, status="RETRY", retry_after_seconds=1.0),
        types.SimpleNamespace(ok=True, status="SENT", retry_after_seconds=0.0),
        types.SimpleNamespace(ok=False, status="UNKNOWN", retry_after_seconds=0.0),
    ]
    calls: list[str] = []

    class _FakeNotifier:
        configured = True
        config = types.SimpleNamespace(bot_token="tok")

        def send_result(self, _chat_id, msg):
            calls.append(msg)
            return outcomes.pop(0)

    delivery = DurableImpulseDelivery(
        _FakeNotifier(),
        "12345",
        path=str(tmp_path / "imp.sqlite3"),
        session_open=lambda: True,
        session=lambda: "2026-12-24",
    )
    delivery.start()
    try:
        assert delivery.ready.wait(timeout=2.0)
        delivery.entries.put_nowait(("2026-12-24", _sha("sig-1"), "NIFTY", "ENTRY", "msg-1", time.time_ns()))
        delivery.wake.set()
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if delivery.snapshot().get("durable", {}).get("sent", 0) == 1:
                break
            time.sleep(0.05)
        snap = delivery.snapshot()
        assert snap["durable"]["sent"] == 1
        assert snap["durable"]["retried"] == 1
        assert snap["durable"]["unknown"] == 0

        # Network failure -> terminal UNKNOWN (not retried)
        delivery.entries.put_nowait(("2026-12-24", _sha("sig-2"), "NIFTY", "ENTRY", "msg-2", time.time_ns()))
        delivery.wake.set()
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if delivery.snapshot().get("durable", {}).get("unknown", 0) == 1:
                break
            time.sleep(0.05)
        assert delivery.snapshot()["durable"]["unknown"] == 1
        assert calls == ["msg-1", "msg-1", "msg-2"]
    finally:
        delivery.stop()


# ---------------------------------------------------------------------------
# 2. Positioning — Generation rollover, stale rejection, restart, repeated ordinal
# ---------------------------------------------------------------------------

def test_positioning_generation_rollover_rejects_stale_and_deduplicates(tmp_path):
    from datetime import datetime, timezone

    from app.scanner.vptx_live_mailbox import SOURCE
    from app.scanner.short_covering_long_unwinding.notification_stream import STRATEGY

    db_path = tmp_path / "pos.sqlite3"
    sid = "a" * 32
    base_ns = int(datetime(2026, 12, 24, 4, 30, tzinfo=timezone.utc).timestamp() * 1_000_000_000)

    def _frame(gen: str, last_ordinal: int, events: list[dict]) -> dict:
        return {
            "version": 1,
            "source": SOURCE,
            "strategy": STRATEGY,
            "scanner_only": True,
            "order_routing_enabled": False,
            "owns_broker_websocket": False,
            "input_status": "TRACKING",
            "generation": gen,
            "notification_stream": {
                "id": sid,
                "last_ordinal": last_ordinal,
                "events": events,
            },
        }

    def _evt(eid_char: str, ordinal: int, gen: str, offset_s: int) -> dict:
        src_ns = base_ns + offset_s * 1_000_000_000
        return {
            "event_id": eid_char * 64,
            "setup_id": eid_char * 64,
            "ordinal": ordinal,
            "generation": gen,
            "state": "TRIGGERED",
            "underlying": "NIFTY",
            "contract": "NIFTY24DEC24000CE",
            "direction": "BULLISH",
            "positioning": "SHORT_COVERING",
            "expiry": "2026-12-31",
            "session_date": "2026-12-24",
            "price": 24000.0,
            "score": 85.0,
            "trigger_level": 23980.0,
            "invalidation_level": 23950.0,
            "entry_limit": 24010.0,
            "reason": "TEST_TRIGGER",
            "arm_source_ns": base_ns,
            "source_ns": src_ns,
            "oi_confirmation": {
                "classification": "SHORT_COVERING",
                "delta": -1000,
                "price_delta": 20.0,
                "interval_start_ns": base_ns,
                "source_ns": src_ns,
            },
        }

    box = PositioningOutbox(db_path, allow_warnings=False)
    try:
        # 1. Baseline g1 ordinal=1
        box.ingest(_frame("g1", 1, [_evt("b", 1, "g1", 1)]), configured=True)
        # 2. Rollover g1 -> g2 ordinal=2 must be queued (not silently dropped!)
        box.ingest(_frame("g2", 2, [_evt("c", 2, "g2", 2)]), configured=True)
        # 3. Late stale g1 event must be suppressed without blocking g2
        box.ingest(_frame("g1", 3, [_evt("d", 3, "g1", 3)]), configured=True)
        # 4. Repeated ordinal=2 on g2 must not duplicate
        box.ingest(_frame("g2", 2, [_evt("c", 2, "g2", 2)]), configured=True)
        st = box.status(True, True, int(time.time() * 1000))
        assert st["pending"] == 1
        assert int(box._get("generation_rollovers")) == 1
        assert int(box._get("stale_generation_suppressed")) == 1
    finally:
        box.close()

    # Restart preserves retired_generations and cursor
    box2 = PositioningOutbox(db_path, allow_warnings=False)
    try:
        box2.ingest(_frame("g1", 4, [_evt("e", 4, "g1", 4)]), configured=True)
        box2.ingest(_frame("g2", 3, [_evt("f", 3, "g2", 5)]), configured=True)
        assert int(box2._get("stale_generation_suppressed")) == 2
        assert box2.status(True, True, int(time.time() * 1000))["pending"] == 2
    finally:
        box2.close()


# ---------------------------------------------------------------------------
# 3. Native IV Historical Persistence — schema & metadata fields
# ---------------------------------------------------------------------------

def test_native_iv_schema_and_metadata_persistence(tmp_path):
    from sqlalchemy import create_engine, text
    from sqlalchemy.orm import sessionmaker
    from app.scanner.iv_skew_flip.native_iv_schema import COLUMNS, ensure_native_iv_columns
    from app.scanner.iv_skew_flip.sampler import IVOneSecondSampler, OptionMetricSample

    db_path = tmp_path / "native_iv.sqlite3"
    engine = create_engine(f"sqlite:///{db_path}")
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE iv_option_observations (
                id INTEGER PRIMARY KEY,
                token VARCHAR(64) NOT NULL,
                underlying VARCHAR(32) NOT NULL,
                expiry VARCHAR(32) NOT NULL,
                strike FLOAT NOT NULL,
                option_type VARCHAR(2) NOT NULL,
                source_timestamp_ns BIGINT NOT NULL,
                spot_timestamp_ns BIGINT NOT NULL,
                spot_price FLOAT,
                sampled_at_ns BIGINT NOT NULL,
                iv FLOAT,
                iv_source VARCHAR(24) NOT NULL,
                observation_kind VARCHAR(24),
                iv_timestamp_ns BIGINT,
                oi BIGINT,
                oi_timestamp_ns BIGINT,
                bid FLOAT,
                ask FLOAT,
                ltp FLOAT,
                mark FLOAT,
                volume BIGINT
            )
        """))
        conn.execute(text("CREATE UNIQUE INDEX uq_iv_option_observation_source ON iv_option_observations(token, source_timestamp_ns)"))

    added = ensure_native_iv_columns(engine)
    assert set(added) == set(COLUMNS)
    # Idempotent second call
    assert ensure_native_iv_columns(engine) == []

    # Verify sampler persists metadata columns when source evidence exists, and NULL when absent
    Session = sessionmaker(bind=engine)
    sample_with_iv = OptionMetricSample(
        token="12345", underlying="NIFTY", expiry="2026-12-31", strike=24000.0, option_type="CE",
        sampled_at_ns=1_000_000_100, source_timestamp_ns=1_000_000_000, spot_timestamp_ns=1_000_000_000,
        spot_price=24000.0, oi=1000, mark=100.0, ltp=100.0, iv=15.5, iv_input="BROKER_NATIVE",
        bid=99.0, ask=101.0, volume=500, oi_timestamp_ns=1_000_000_000,
        iv_source="ANGEL_ONE", iv_timestamp_ns=1_000_000_050,
        native_iv_capture_digest="abc123digest", iv_change_since_prev=0.25, iv_interval_seconds=30.0,
    )
    sample_without_iv = OptionMetricSample(
        token="12346", underlying="NIFTY", expiry="2026-12-31", strike=24000.0, option_type="PE",
        sampled_at_ns=1_000_000_100, source_timestamp_ns=1_000_000_000, spot_timestamp_ns=1_000_000_000,
        spot_price=24000.0, oi=1000, mark=100.0, ltp=100.0, iv=None, iv_input=None,
        bid=99.0, ask=101.0, volume=500, oi_timestamp_ns=1_000_000_000,
        iv_source=None, iv_timestamp_ns=None,
    )
    sampler = IVOneSecondSampler.__new__(IVOneSecondSampler)
    sampler.history_session_factory = Session
    sampler._history_persisted_count = 0
    inserted = sampler._persist_history([sample_with_iv, sample_without_iv])
    assert inserted == 2

    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT token, native_iv_capture_digest, iv_change_since_prev, iv_interval_seconds "
            "FROM iv_option_observations ORDER BY token"
        )).fetchall()
    assert rows[0] == ("12345", "abc123digest", 0.25, 30.0)
    assert rows[1] == ("12346", None, None, None)


# ---------------------------------------------------------------------------
# 4. Google Drive Backup Reliability — worker.lock, online backup, failures
# ---------------------------------------------------------------------------

def test_drive_backup_lock_and_online_sqlite_fallback(tmp_path, monkeypatch):
    deploy_dir = Path(__file__).resolve().parents[2] / "deploy"
    if str(deploy_dir) not in sys.path:
        sys.path.insert(0, str(deploy_dir))
    import drive_snapshot

    # 4a. Missing worker.lock is created cleanly and locks out concurrent worker
    import fcntl
    lock_path = tmp_path / "missing_dir" / "worker.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+b") as lock1:
        fcntl.flock(lock1, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with lock_path.open("a+b") as lock2:
            with pytest.raises(BlockingIOError):
                fcntl.flock(lock2, fcntl.LOCK_EX | fcntl.LOCK_NB)

    # 4b. Concurrent writer changes live DB/WAL -> physical_snapshot raises -> fallback online_sqlite_snapshot succeeds
    src_db = tmp_path / "shared_index_observations_2026_12_24.sqlite3"
    evidence_db = tmp_path / "evidence.sqlite3"
    conn = sqlite3.connect(src_db)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("CREATE TABLE data_catalog (source TEXT, timeframe TEXT, val INTEGER)")
    conn.execute("INSERT INTO data_catalog VALUES ('shared-index-runner', 'tick', 1)")
    conn.commit()

    ev = sqlite3.connect(evidence_db)
    drive_snapshot.create_physical_table(ev)

    uploaded: list[str] = []
    monkeypatch.setattr(drive_snapshot, "STATE", tmp_path)
    monkeypatch.setattr(drive_snapshot, "physical_snapshot", lambda p, db: (_ for _ in ()).throw(ValueError("physical source changed")))
    monkeypatch.setattr(drive_snapshot, "stream_component", lambda p, remote, identity: (uploaded.append(remote) or {"sha256": "deadbeef", "size": p.stat().st_size}))
    monkeypatch.setattr(drive_snapshot, "readback_manifest", lambda key, payload: uploaded.append(key))

    drive_snapshot.physical_snapshot_with_retry(src_db, ev)
    assert len(uploaded) == 2
    row = ev.execute("SELECT records, manifest FROM physical_copies WHERE name=?", (src_db.name,)).fetchone()
    assert row is not None and row[0] == 1 and row[1].endswith("/manifest.json")

    # 4c. Failed upload / checksum mismatch must NOT record receipt
    ev.execute("DELETE FROM physical_copies")
    ev.commit()
    monkeypatch.setattr(drive_snapshot, "readback_manifest", lambda key, payload: (_ for _ in ()).throw(ValueError("checksum mismatch")))
    with pytest.raises(ValueError, match="checksum mismatch"):
        drive_snapshot.physical_snapshot_with_retry(src_db, ev)
    assert ev.execute("SELECT count(*) FROM physical_copies").fetchone()[0] == 0

    monkeypatch.setattr(drive_snapshot, "stream_component", lambda p, remote, identity: (_ for _ in ()).throw(subprocess.CalledProcessError(1, "rclone")))
    with pytest.raises(subprocess.CalledProcessError):
        drive_snapshot.physical_snapshot_with_retry(src_db, ev)
    assert ev.execute("SELECT count(*) FROM physical_copies").fetchone()[0] == 0

    ev.close()
    conn.close()
