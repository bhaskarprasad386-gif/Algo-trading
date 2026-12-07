"""Live-only VPT-X acceptance without broker credentials/network."""
from copy import deepcopy
from datetime import datetime
import threading
import time
from zoneinfo import ZoneInfo

import pytest

from app.scanner.vptx_live_mailbox import (
    SharedTapePublisher, SOURCE, MAX_BYTES, read_snapshot, write_snapshot,
)
from app.scanner.vptx_live_worker import LiveScanner, classified_ticks, same_epoch_suffix, market_open

NOW = int(datetime(2026, 12, 7, 10, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp() * 1000)


def row(stamp, price, *, kind="future", symbol="NIFTY", volume=100, session="provider:3:2:1"):
    return {"key": f"NSE:{kind}:{symbol}", "session": session,
            "timestamp_ns": stamp * 1_000_000, "received_ns": stamp * 1_000_000,
            "price": price, "bid": price - .05, "ask": price + .05, "bid_qty": 100,
            "ask_qty": 80, "volume": volume, "oi": 1000, "expiry": "2026-12-29"}


def frame(now=NOW):
    out = {"version": 1, "source": SOURCE, "generation": "instance:1",
           "published_at_ms": now, "enabled": True, "tapes": {}}
    for symbol in ("NIFTY", "BANKNIFTY"):
        base = 25000 if symbol == "NIFTY" else 60000
        out["tapes"][symbol] = {
            "future": [row(now - (30-i)*500, base + i*.2 + 30, volume=1000+i*10, symbol=symbol)
                       for i in range(31)],
            "index": [row(now - (30-i)*500, base+i*.2, kind="index", symbol=symbol, session="provider:3:0:1")
                      for i in range(31)],
        }
    return out


def state(result, symbol="NIFTY"):
    return next(item for item in result["symbols"] if item["underlying"] == symbol)


def test_live_both_indices_six_independent_candidates_and_layers():
    scanner = LiveScanner()
    result = scanner.step(frame(), NOW)
    assert result["source"] == SOURCE
    assert result["owns_broker_websocket"] is result["order_routing_enabled"] is False
    for symbol in ("NIFTY", "BANKNIFTY"):
        item = state(result, symbol)
        assert item["status"] == "LIVE"
        assert len(item["candidates"]) == 6 and len(item["layers"]) == 7
        assert all(x["status"] == "WATCH" for x in item["candidates"])
        assert item["layers"]["flow_toxicity"]["classified_volume_ratio"] == 1
        assert item["layers"]["positioning"]["basis"] == 30
    assert state(scanner.step(frame(), NOW + 1000))["evaluations"] == 1


@pytest.mark.parametrize("mutation", [
    lambda f: f.update(source="MANUAL"),
    lambda f: f.update(enabled=False),
    lambda f: f.update(published_at_ms=NOW-10000),
    lambda f: f.update(published_at_ms=NOW+10000),
])
def test_feed_identity_or_heartbeat_failure_is_closed(mutation):
    scanner = LiveScanner()
    assert state(scanner.step(frame(), NOW))["status"] == "LIVE"
    f = frame()
    mutation(f)
    assert state(scanner.step(f, NOW))["candidates"] == []
    assert state(scanner.step(f, NOW))["status"] == "NO_LIVE_TICKS"


def test_reconnect_only_resets_affected_index_and_never_uses_old_session():
    scanner = LiveScanner()
    scanner.step(frame(), NOW)
    f = frame(NOW+500)
    f["tapes"]["NIFTY"]["future"][-1]["session"] = "provider:3:2:2"
    result = scanner.step(f, NOW+500)
    assert state(result)["status"] == "WARMING_UP"
    assert state(result)["candidates"] == []
    assert state(result, "BANKNIFTY")["status"] == "LIVE"


@pytest.mark.parametrize("field,value", [
    ("bid", 0), ("ask_qty", 0), ("volume", None), ("timestamp_ns", (NOW-6000)*1000000),
    ("received_ns", (NOW-6000)*1000000), ("session", None),
])
def test_bad_or_stale_last_future_cannot_trigger(field, value):
    f = frame()
    f["tapes"]["NIFTY"]["future"][-1][field] = value
    result = LiveScanner().step(f, NOW)
    assert not state(result)["candidates"]
    assert state(result, "BANKNIFTY")["status"] == "LIVE"


def test_gap_or_cumulative_volume_reset_breaks_window():
    f = frame()
    rows = f["tapes"]["NIFTY"]["future"]
    rows[-4]["timestamp_ns"] -= 4_000_000_000
    assert len(same_epoch_suffix(rows, NOW, quote=True)) < 24
    rows = frame()["tapes"]["NIFTY"]["future"]
    rows[-1]["volume"] = 1
    assert len(same_epoch_suffix(rows, NOW, quote=True)) == 1


def test_cumulative_volume_classification_does_not_use_book_qty_as_trades():
    rows = [row(NOW-1000, 100, volume=1000), row(NOW, 100, volume=1010)]
    ticks, coverage = classified_ticks(rows)
    assert coverage == 0 and ticks[0]["buy_volume"] == ticks[0]["sell_volume"] == 0
    rows[1]["price"] = 101
    ticks, coverage = classified_ticks(rows)
    assert coverage == 1 and ticks[0]["buy_volume"] == 10


def test_market_close_holiday_no_stored_signals():
    scanner = LiveScanner()
    scanner.step(frame(), NOW)
    closed = int(datetime(2026,12,7,15,31,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1000)
    holiday = int(datetime(2026,12,25,10,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1000)
    for stamp in (closed, holiday):
        assert market_open(stamp) is False
        assert state(scanner.step(frame(stamp), stamp))["reason"] == "MARKET_CLOSED"
        assert state(scanner.step(frame(stamp), stamp))["candidates"] == []


def test_stage2_requires_real_prearm_and_opposing_flow_and_sticky_invalidation():
    scanner = LiveScanner()
    candidate = {"direction": "BUY", "pattern": "SWING_EXHAUSTION", "setup_ready": True,
                 "control_shift": True, "invalidation_price": 99, "extreme_price": 100,
                 "micro_pivot": 100.1, "entry_limit": 102, "unit": 1, "score": 95, "price": 101}
    assert scanner._lifecycle("NIFTY", candidate, NOW, NOW)["status"] == "MISSED"
    # Terminal states need a genuinely new setup to re-arm.
    candidate.update(setup_ready=False, control_shift=False)
    assert scanner._lifecycle("NIFTY", candidate, NOW+500, NOW+500)["status"] == "WATCH"
    candidate.update(setup_ready=True, price=100.1)
    assert scanner._lifecycle("NIFTY", candidate, NOW+1000, NOW+1000)["status"] == "ARMED"
    candidate.update(setup_ready=False, control_shift=True, price=101)
    triggered = scanner._lifecycle("NIFTY", candidate, NOW+1500, NOW+1500)
    assert triggered["status"] == "TRIGGERED" and triggered["stage"] == "EARLY_ENTRY"
    assert triggered["entry_price"] == 101
    candidate.update(invalidation_price=95, price=98)
    invalidated = scanner._lifecycle("NIFTY", candidate, NOW+2000, NOW+2000)
    assert invalidated["status"] == "INVALIDATED" and invalidated["invalidation_price"] == 99
    assert scanner._lifecycle("NIFTY", candidate, NOW+2500, NOW+2500)["status"] == "INVALIDATED"


def test_mailbox_atomic_bounded_and_no_backlog(tmp_path):
    p = tmp_path / "frame.json"
    write_snapshot(p, {"sequence": 1})
    for n in range(2, 100):
        write_snapshot(p, {"sequence": n})
    assert read_snapshot(p) == {"sequence": 99}
    assert list(tmp_path.iterdir()) == [p]
    with pytest.raises(ValueError):
        write_snapshot(p, {"oversize": "x" * MAX_BYTES})
    assert read_snapshot(p)["sequence"] == 99


def test_snapshot_producer_does_not_need_consumer_or_service(tmp_path):
    class Runner:
        def strategy_tape_snapshot(self):
            return {"enabled": True, "generation": 7, "tapes": {}}
    publisher = SharedTapePublisher(Runner(), tmp_path / "input.json")
    assert publisher.publish_once()
    assert read_snapshot(publisher.path)["generation"].endswith(":7")
    publisher.stop()
    assert not publisher.publish_once()
    assert read_snapshot(publisher.path)["source"] == SOURCE


def test_state_sampler_skips_busy_lock_and_filters_other_contracts():
    from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
    state = SharedIndexMarketDataState()
    idx = InstrumentKey("NSE", "CASH", "1")
    fut = InstrumentKey("NFO", "FUT", "2")
    other = InstrumentKey("NFO", "FUT", "3")
    state.retain_instruments([idx, fut, other])
    for key, kind, symbol in ((idx, InstrumentType.INDEX, "NIFTY"), (fut, InstrumentType.FUTURE, "NIFTY"),
                               (other, InstrumentType.FUTURE, "FINNIFTY")):
        state.on_record(MarketDataRecord(key, symbol, kind, time.time_ns(), ltp=100, underlying=symbol))
    tapes = state.strategy_tape_snapshot()
    assert set(tapes) == {("NIFTY", "index"), ("NIFTY", "future")}
    result = []
    with state._lock:
        thread = threading.Thread(target=lambda: result.append(state.strategy_tape_snapshot()))
        thread.start()
        thread.join(timeout=.2)
        assert not thread.is_alive() and result == [None]
    state.retain_instruments([idx])
    assert ("NIFTY", "future") not in state.strategy_tape_snapshot()


def test_live_endpoint_ignores_manual_history_and_expires_stale_worker(tmp_path, monkeypatch):
    from app.scanner import vpt_x_reversal_routes as routes
    from app.scanner import vptx_live_mailbox as mailbox
    monkeypatch.setattr(mailbox, "RESULT_PATH", tmp_path / "result.json")
    monkeypatch.setattr(routes, "_now_ms", lambda: NOW)
    monkeypatch.setattr(routes, "_live_generation_provider", lambda: "instance:1")
    write_snapshot(mailbox.RESULT_PATH, LiveScanner().step(frame(), NOW))
    assert state(routes.live())["status"] == "LIVE"
    assert routes.live()["runner_status"] == "AUTO ON"
    monkeypatch.setattr(routes, "_now_ms", lambda: NOW + 6000)
    assert state(routes.live())["candidates"] == []
    assert routes.live()["runner_status"] == "UNAVAILABLE"


def test_stale_generation_result_is_not_displayed(tmp_path, monkeypatch):
    from app.scanner import vpt_x_reversal_routes as routes
    from app.scanner import vptx_live_mailbox as mailbox
    monkeypatch.setattr(mailbox, "RESULT_PATH", tmp_path / "result.json")
    monkeypatch.setattr(routes, "_now_ms", lambda: NOW)
    monkeypatch.setattr(routes, "_live_generation_provider", lambda: "new:2")
    write_snapshot(mailbox.RESULT_PATH, LiveScanner().step(frame(), NOW))
    assert state(routes.live())["candidates"] == []


def test_publisher_failure_does_not_mutate_shared_runner_state(tmp_path):
    class Runner:
        calls = 0
        def strategy_tape_snapshot(self):
            self.calls += 1
            return {"enabled": True, "generation": 1, "tapes": {}}
    runner = Runner()
    publisher = SharedTapePublisher(runner, tmp_path / "absent-directory" / "tape.json")
    with pytest.raises(OSError):
        publisher.publish_once()
    assert runner.calls == 1
    assert not publisher.stop_event.is_set()
    publisher.stop()


def test_unchanged_tape_is_debounced_without_waiting_on_worker(tmp_path, monkeypatch):
    from app.scanner import vptx_live_mailbox as mailbox

    class Runner:
        def strategy_tape_snapshot(self):
            return {"enabled": True, "generation": 1, "tapes": {}}

    clock = [100.0]
    monkeypatch.setattr(mailbox.time, "monotonic", lambda: clock[0])
    publisher = SharedTapePublisher(Runner(), tmp_path / "tape.json")
    assert publisher.publish_once()
    clock[0] += .5
    assert not publisher.publish_once()
    clock[0] += .5
    assert publisher.publish_once()
