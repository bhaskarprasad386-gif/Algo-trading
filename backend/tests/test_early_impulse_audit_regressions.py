"""Deterministic regression tests for Early Impulse Pro audit findings."""
from datetime import datetime, timezone
import json
from pathlib import Path
from unittest.mock import MagicMock

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.scanner.common_futures_evidence import FuturesEvidenceLane, LaneIdentity, Observation
from app.scanner.early_impulse_alerts import alert_text
from app.scanner.early_impulse_confirmation import GATES, POLICY
from app.scanner.early_impulse_health import EarlyImpulseHealth
from app.scanner.early_impulse_hub_adapter import EarlyImpulseHubAdapter
from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner
from app.scanner.early_impulse_structure import (
    ImpulseStructureReader, load_structure_diagnostic,
)


def _health_row(aligned, evaluations=None, **extra):
    base = {
        "scanner_active": True,
        "feed_connected": True,
        "aligned_evaluations": aligned,
        "current_evaluation": {"score": None},
        "order_routing_enabled": False,
    }
    if evaluations is not None:
        base["evaluations"] = evaluations
    base.update(extra)
    return base


def test_health_distinguishes_idle_input_from_calculation_stall():
    messages = []
    now = [0.0]
    h = EarlyImpulseHealth(
        lambda m: messages.append(m) or True,
        clock=lambda: now[0],
        startup_grace=0,
        stall_seconds=30,
        confirm_seconds=5,
        recovery_confirm_seconds=10,
    )
    # Initial progress at t=0, t=5
    now[0] = 0.0
    h.observe({"NIFTY": _health_row(1, 10), "BANKNIFTY": _health_row(1, 10)}, market_open=True)
    now[0] = 5.0
    h.observe({"NIFTY": _health_row(2, 12), "BANKNIFTY": _health_row(2, 12)}, market_open=True)

    # Quiet market: neither evaluations nor aligned_evaluations advance for 40s
    now[0] = 45.0
    h.observe({"NIFTY": _health_row(2, 12), "BANKNIFTY": _health_row(2, 12)}, market_open=True)
    now[0] = 52.0
    h.observe({"NIFTY": _health_row(2, 12), "BANKNIFTY": _health_row(2, 12)}, market_open=True)
    assert messages == []
    assert h.snapshot()["indices"]["NIFTY"]["status"] == "HEALTHY"

    # Now inputs advance (13, 14) while aligned_evaluations stays stuck at 2 -> genuine stall
    now[0] = 55.0
    h.observe({"NIFTY": _health_row(2, 13), "BANKNIFTY": _health_row(3, 13)}, market_open=True)
    now[0] = 61.0
    h.observe({"NIFTY": _health_row(2, 14), "BANKNIFTY": _health_row(4, 14)}, market_open=True)
    assert len(messages) == 1
    assert "NIFTY" in messages[0] and "NO_CALCULATION_PROGRESS" in messages[0]


def test_structure_diagnostic_classifies_missing_stale_corrupt_and_recovers(tmp_path):
    trading = datetime(2027, 1, 1, 9, 15, tzinfo=timezone.utc).date()
    daily_path = tmp_path / "previous_session.json"
    rolling_path = tmp_path / "common-index-history.json"

    # 1. Missing daily cache
    snap, status, reason = load_structure_diagnostic(daily_path, trading)
    assert snap is None and status == "MISSING" and reason == "MISSING_DAILY_CACHE"

    # 2. Corrupt daily cache
    daily_path.write_text("{not-json", encoding="utf-8")
    snap, status, reason = load_structure_diagnostic(daily_path, trading)
    assert snap is None and status == "INVALID" and reason == "CORRUPT_CACHE"

    # 3. Stale session (wrong target session)
    valid_daily = {
        "version": 1,
        "source": "NSE_AUTHORIZED_EOD",
        "for_session": "2026-12-31",
        "previous_session": "2026-12-30",
        "indices": {
            "NIFTY": {"open": 24000.0, "high": 24100.0, "low": 23900.0, "close": 24050.0},
            "BANKNIFTY": {"open": 51000.0, "high": 51200.0, "low": 50800.0, "close": 51100.0},
        },
    }
    daily_path.write_text(json.dumps(valid_daily), encoding="utf-8")
    snap, status, reason = load_structure_diagnostic(daily_path, trading)
    assert snap is None and status == "STALE" and reason == "WRONG_TARGET_SESSION"

    # 4. Valid daily cache for 2027-01-01, missing rolling history
    valid_daily["for_session"] = "2027-01-01"
    valid_daily["previous_session"] = "2026-12-31"
    daily_path.write_text(json.dumps(valid_daily), encoding="utf-8")
    snap, status, reason = load_structure_diagnostic(daily_path, trading)
    assert snap is None and status == "MISSING" and reason == "MISSING_ROLLING_HISTORY"

    # 5. Add valid rolling history with prior-week (2026-12-21..2026-12-27) + 2026-12-31
    rolling = {
        "version": 1,
        "for_session": "2027-01-01",
        "source_id": "a" * 64,
        "rows": {
            "2026-12-22": {
                "NIFTY": {"open": 23800.0, "high": 23950.0, "low": 23750.0, "close": 23900.0},
                "BANKNIFTY": {"open": 50500.0, "high": 50900.0, "low": 50400.0, "close": 50800.0},
            },
            "2026-12-31": valid_daily["indices"],
        },
    }
    rolling_path.write_text(json.dumps(rolling), encoding="utf-8")
    snap, status, reason = load_structure_diagnostic(daily_path, trading)
    assert snap is not None and status == "LOADED" and reason is None
    assert snap["for_session"] == "2027-01-01"
    assert snap["previous_session"] == "2026-12-31"


def test_structure_reader_recovers_and_resets_on_session_rollover(tmp_path):
    daily_path = tmp_path / "previous_session.json"
    rolling_path = tmp_path / "common-index-history.json"
    reader = ImpulseStructureReader(daily_path)

    # 09:05 IST on 2027-01-01 (03:35 UTC)
    t1 = int(datetime(2027, 1, 1, 3, 35, tzinfo=timezone.utc).timestamp() * 1e9)
    assert reader.snapshot_for(t1) is None
    assert reader.diagnostics()["status"] == "MISSING"
    assert reader.diagnostics()["reason"] == "MISSING_DAILY_CACHE"

    # Write valid files and retry after 60s
    daily = {
        "version": 1,
        "source": "NSE_AUTHORIZED_EOD",
        "for_session": "2027-01-01",
        "previous_session": "2026-12-31",
        "indices": {
            "NIFTY": {"open": 24000.0, "high": 24100.0, "low": 23900.0, "close": 24050.0},
            "BANKNIFTY": {"open": 51000.0, "high": 51200.0, "low": 50800.0, "close": 51100.0},
        },
    }
    rolling = {
        "version": 1,
        "for_session": "2027-01-01",
        "source_id": "b" * 64,
        "rows": {
            "2026-12-23": {
                "NIFTY": {"open": 23800.0, "high": 23950.0, "low": 23750.0, "close": 23900.0},
                "BANKNIFTY": {"open": 50500.0, "high": 50900.0, "low": 50400.0, "close": 50800.0},
            },
            "2026-12-31": daily["indices"],
        },
    }
    daily_path.write_text(json.dumps(daily), encoding="utf-8")
    rolling_path.write_text(json.dumps(rolling), encoding="utf-8")

    t2 = t1 + 61_000_000_000
    assert reader.snapshot_for(t2) is not None
    assert reader.diagnostics()["status"] == "LOADED"
    assert reader.diagnostics()["available"] is True

    # Session rollover to 2027-01-02 clears old snapshot (never carries stale structure)
    t3 = int(datetime(2027, 1, 2, 3, 35, tzinfo=timezone.utc).timestamp() * 1e9)
    assert reader.snapshot_for(t3) is None
    assert reader.diagnostics()["status"] == "STALE"
    assert reader.diagnostics()["reason"] == "WRONG_TARGET_SESSION"


def test_confirmed_alert_text_includes_decision_policy_version():
    signal = {
        "underlying": "NIFTY",
        "direction": "BUY",
        "decision_policy": POLICY,
        "pressure_sequence": 5,
        "confirmation_gates": dict.fromkeys(GATES, True),
        "entry": 24100.0,
        "invalidation": 24080.0,
        "target_1": 24130.0,
        "noise_floor": 10.0,
        "timestamp": "2027-01-01T09:45:00+05:30",
    }
    text = alert_text(signal)
    assert f"Policy: {POLICY}" in text
    assert "CONFIRMED BUY" in text


def test_zero_oi_never_produces_false_short_covering_or_long_unwinding():
    identity = LaneIdentity("NIFTY", "NFO:FUT:1", "2027-01-28", "angel-1", "1:1", "2027-01-01")
    lane = FuturesEvidenceLane(identity)
    obs1 = Observation(identity, 1, 1_000_000_000, 24000.0, volume=1000, oi=5_000_000, bid=23999.0, ask=24001.0, bid_qty=10, ask_qty=10)
    obs2 = Observation(identity, 2, 2_000_000_000, 24010.0, volume=1100, oi=0, bid=24009.0, ask=24011.0, bid_qty=10, ask_qty=10)
    e1 = lane.observe(obs1)
    e2 = lane.observe(obs2)
    assert e1.positioning is None
    assert e2.oi_delta is None
    assert e2.positioning is None


def test_signal_runner_exposes_explicit_progress_counters():
    runner = EarlyImpulseLiveRunner(latest_available=True)
    snap = runner.snapshot()
    assert snap["progress"] == {
        "inputs_received": 0,
        "eligible_evaluations": 0,
        "completed_evaluations": 0,
        "committed_candidates": 0,
    }


def test_hub_adapter_reports_primary_not_ready_instead_of_stale_feed_connected():
    runner = MagicMock()
    runner.primary_live_ready.return_value = False
    runner.strategy_epoch_snapshot.return_value = (True, 1)
    runner.consumer_snapshot.return_value = {"consumers": {"early-impulse-pro:shared-runner": {"status": "RUNNING"}}}
    adapter = EarlyImpulseHubAdapter(runner, impulse_lifecycle=True, confirmation_only=True)
    adapter._plan = MagicMock(epoch=1, selection=None, pair=(), underlying="NIFTY")
    adapter._desired = True
    adapter._off.clear()

    rec = MarketDataRecord(
        InstrumentKey("NSE", "NSE", "99926000"),
        "NIFTY",
        InstrumentType.INDEX,
        1_000_000_000,
        exchange_timestamp_ns=1_000_000_000,
        provider_session_id="angel-1",
        ltp=24000.0,
    )
    adapter._on_record(rec, adapter._registration)
    snap = adapter.snapshot()
    assert snap["runner"]["core_frame_ready"] is False
    assert snap["last_error"] == "PRIMARY_FEED_NOT_READY"
    assert snap["latency"]["primary_not_ready_skips"] == 1
    assert runner.restart_websocket.call_count == 0
