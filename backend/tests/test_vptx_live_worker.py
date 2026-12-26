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
    ("bid", 0), ("ask_qty", 0), ("volume", None),
    ("timestamp_ns", (NOW-6000)*1000000), ("received_ns", (NOW-6000)*1000000),
])
def test_partial_or_delayed_future_always_calculates(field, value):
    f = frame()
    f["tapes"]["NIFTY"]["future"][-1][field] = value
    result = LiveScanner().step(f, NOW)
    assert len(state(result)["candidates"]) == 6
    assert state(result, "BANKNIFTY")["status"] == "LIVE"


def test_gap_and_volume_reset_keep_all_observations():
    f = frame()
    rows = f["tapes"]["NIFTY"]["future"]
    rows[-4]["timestamp_ns"] -= 4_000_000_000
    assert len(same_epoch_suffix(rows, NOW, quote=True)) == 31
    rows = frame()["tapes"]["NIFTY"]["future"]
    rows[-1]["volume"] = 1
    assert len(same_epoch_suffix(rows, NOW, quote=True)) == 31
    ticks, _ = classified_ticks(rows)
    assert ticks[-1]["buy_volume"] == ticks[-1]["sell_volume"] == 0


def test_every_new_forward_tick_and_delayed_insert_recalculates():
    scanner = LiveScanner()
    f = frame()
    initial = state(scanner.step(f, NOW))
    for i in range(1, 4):
        f["tapes"]["NIFTY"]["future"].append(row(NOW+i*500, 25040+i, volume=1500+i*10))
    out = state(scanner.step(f, NOW+60000))
    assert out["evaluations"] == initial["evaluations"] + 3
    assert out["observations"] == initial["observations"] + 3
    assert out["futures_price"] == 25043
    f["tapes"]["NIFTY"]["future"].insert(1, row(NOW-14750, 25030.1, volume=1005))
    revised = state(scanner.step(f, NOW+120000))
    assert revised["evaluations"] == out["evaluations"] + 1
    assert revised["history_revisions"] == out["history_revisions"] + 1
    assert revised["tick_count"] == out["tick_count"] + 1
    assert revised["futures_price"] == out["futures_price"]
    assert state(scanner.step(f, NOW+180000))["evaluations"] == revised["evaluations"]


def test_same_exchange_millisecond_distinct_canonical_observations():
    f = frame()
    latest = f["tapes"]["NIFTY"]["future"][-1]
    latest["canonical_ns"] = latest["timestamp_ns"]
    second = {**latest, "canonical_ns": latest["canonical_ns"]+1, "received_ns": latest["received_ns"]+1,
              "price": latest["price"]+.1, "volume": latest["volume"]+1}
    f["tapes"]["NIFTY"]["future"].append(second)
    out = state(LiveScanner().step(f, NOW+10000))
    assert out["tick_count"] == 31
    assert out["futures_price"] == second["price"]


def test_cumulative_volume_classification_does_not_use_book_qty_as_trades():
    rows = [row(NOW-1000, 100, volume=1000), row(NOW, 100, volume=1010)]
    ticks, coverage = classified_ticks(rows)
    assert coverage == 0 and ticks[0]["buy_volume"] == ticks[0]["sell_volume"] == 0
    rows[1]["price"] = 101
    ticks, coverage = classified_ticks(rows)
    assert coverage == 1 and ticks[0]["buy_volume"] == 10


def test_market_close_holiday_are_status_not_calculation_gate():
    scanner = LiveScanner()
    scanner.step(frame(), NOW)
    closed = int(datetime(2026,12,7,15,31,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1000)
    holiday = int(datetime(2026,12,25,10,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1000)
    for stamp in (closed, holiday):
        assert market_open(stamp) is False
        result = scanner.step(frame(stamp), stamp)
        assert not result["market_open"]
        assert len(state(result)["candidates"]) == 6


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


def test_live_endpoint_ignores_manual_history_and_retains_calculated_worker(tmp_path, monkeypatch):
    from app.scanner import vpt_x_reversal_routes as routes
    from app.scanner import vptx_live_mailbox as mailbox
    monkeypatch.setattr(mailbox, "RESULT_PATH", tmp_path / "result.json")
    monkeypatch.setattr(routes, "_now_ms", lambda: NOW)
    monkeypatch.setattr(routes, "_live_generation_provider", lambda: "instance:1")
    write_snapshot(mailbox.RESULT_PATH, LiveScanner().step(frame(), NOW))
    assert state(routes.live())["status"] == "LIVE"
    assert routes.live()["runner_status"] == "AUTO ON"
    monkeypatch.setattr(routes, "_now_ms", lambda: NOW + 6000)
    assert len(state(routes.live())["candidates"]) == 6
    assert routes.live()["runner_status"] == "CHECK HEARTBEAT"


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


def test_spot_only_updates_each_calculate_independently():
    scanner = LiveScanner()
    f = frame()
    before = state(scanner.step(f, NOW))
    for i in range(1, 4):
        f["tapes"]["NIFTY"]["index"].append(row(NOW+i*500, 25007+i, kind="index", session="provider:3:0:1"))
    out = state(scanner.step(f, NOW+100_000))
    assert out["evaluations"] == before["evaluations"]+3
    assert out["observations"] == before["observations"]+3
    assert out["spot_price"] == 25010
    assert out["futures_price"] == before["futures_price"]
    assert out["layers"]["positioning"]["basis"] == pytest.approx(out["futures_price"] - out["spot_price"])
    assert [c["signal_id"] for c in out["candidates"]] == [c["signal_id"] for c in before["candidates"]]


def test_multiple_delayed_observations_with_unchanged_latest_all_calculate():
    scanner = LiveScanner()
    f = frame()
    before = state(scanner.step(f, NOW))
    for i in (100, 200, 300):
        late = row(NOW-15000+i, 25030.01+i/10000, volume=1001+i//100)
        late["received_ns"] = (NOW+60000+i)*1_000_000
        f["tapes"]["NIFTY"]["future"].insert(1, late)
    out = state(scanner.step(f, NOW+120_000))
    assert out["evaluations"] == before["evaluations"]+3
    assert out["history_revisions"] == before["history_revisions"]+3
    assert out["futures_price"] == before["futures_price"]
    assert out["tick_count"] == before["tick_count"]+3



def test_publisher_notices_delayed_insert_with_same_latest_and_length(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from app.scanner import vptx_live_mailbox as mailbox
    def r(stamp):
        return SimpleNamespace(instrument=SimpleNamespace(value="NFO:FUT:2"), provider_session_id="p:1",
                               exchange_timestamp_ns=stamp, timestamp_ns=stamp, received_at_wall_ns=stamp,
                               provider_sequence_number=stamp, ltp=100, bid=99, ask=101,
                               bid_qty=10, ask_qty=10, volume=100, oi=100, expiry=None)
    class Runner:
        rows = [r(1), r(3), r(4)]
        def strategy_tape_snapshot(self):
            return {"enabled": True, "generation": 1, "tapes": {("NIFTY", "future"): self.rows}}
    runner = Runner()
    publisher = SharedTapePublisher(runner, tmp_path / "tape.json")
    monkeypatch.setattr(mailbox.time, "monotonic", lambda: 100)
    assert publisher.publish_once()
    runner.rows = [r(2), r(3), r(4)]
    assert publisher.publish_once()
    assert read_snapshot(publisher.path)["tapes"]["NIFTY"]["future"][0]["canonical_ns"] == 2


def test_state_sampler_does_not_scan_unrelated_instruments_or_guess_rollovers():
    from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
    shared = SharedIndexMarketDataState()
    spot = InstrumentKey("NSE", "CASH", "1")
    future = InstrumentKey("NFO", "FUT", "2")
    conflict = InstrumentKey("NFO", "FUT", "3")
    unrelated = [InstrumentKey("NFO", "OPT", str(100+i)) for i in range(shared.MAX_INSTRUMENTS - 3)]
    shared.retain_instruments([spot, future, conflict, *unrelated])
    for key, kind in [(spot, InstrumentType.INDEX), (future, InstrumentType.FUTURE),
                      (conflict, InstrumentType.FUTURE), *[(k, InstrumentType.OPTION) for k in unrelated]]:
        option_fields = {"strike": 25000, "option_type": OptionType.CALL} if kind is InstrumentType.OPTION else {}
        assert shared.on_record(MarketDataRecord(key, "NIFTY", kind, time.time_ns(),
                                               ltp=100, underlying="NIFTY", **option_fields))
    class NoUniverseSweep(dict):
        def items(self):
            raise AssertionError("VPT-X must not iterate all latest instruments")
    shared._latest = NoUniverseSweep(shared._latest)
    tapes, arrivals = shared.strategy_tape_snapshot(include_arrivals=True)
    assert len(tapes[("NIFTY", "index")]) == 1
    assert tapes[("NIFTY", "future")] == ()
    assert ("NIFTY", "future") not in arrivals
    shared.retain_instruments([spot, future, *unrelated])
    tapes, arrivals = shared.strategy_tape_snapshot(include_arrivals=True)
    assert len(tapes[("NIFTY", "future")]) == len(arrivals[("NIFTY", "future")]) == 1


@pytest.mark.parametrize("direction", ["BUY", "SELL"])
def test_retired_geometry_survives_watch_and_blocks_same_structure(direction):
    scanner = LiveScanner()
    side = 1 if direction == "BUY" else -1
    def price(offset): return 100 + side * offset
    c = {"direction": direction, "pattern": "V_REVERSAL", "setup_ready": True,
         "control_shift": False, "invalidation_price": price(-1), "extreme_price": price(0),
         "micro_pivot": price(.2), "entry_limit": price(2), "unit": 1, "score": 80, "price": price(0)}
    assert scanner._lifecycle("NIFTY", c, NOW, NOW)["status"] == "ARMED"
    assert scanner._lifecycle("NIFTY", {**c, "price": price(-2)}, NOW+1, NOW+1)["status"] == "INVALIDATED"
    assert scanner._lifecycle("NIFTY", {**c, "setup_ready": False}, NOW+2, NOW+2)["status"] == "WATCH"
    assert scanner._lifecycle("NIFTY", c, NOW+3, NOW+3)["status"] == "WATCH"
    fresh = {**c, **{k: c[k]+side*3 for k in ("price", "extreme_price", "micro_pivot", "entry_limit", "invalidation_price")}}
    assert scanner._lifecycle("NIFTY", fresh, NOW+4, NOW+4)["status"] == "ARMED"
    assert len(scanner.notification_events) == 2


@pytest.mark.parametrize("direction",["BUY","SELL"])
def test_fresh_structure_rearms_without_intermediate_watch_and_revision_cannot_retire(direction):
    scanner=LiveScanner()
    side=1 if direction=="BUY" else -1
    def price(x): return 100+side*x
    c={"direction":direction,"pattern":"V_REVERSAL","setup_ready":True,
       "control_shift":False,"invalidation_price":price(-1),"extreme_price":price(0),
       "micro_pivot":price(.2),"entry_limit":price(2),"unit":1,"score":80,"price":price(0)}
    assert scanner._lifecycle("NIFTY",c,NOW,NOW)["status"]=="ARMED"
    breach={**c,"price":price(-2)}
    assert scanner._lifecycle("NIFTY",breach,NOW+1,NOW+1,transition=False)["status"]=="ARMED"
    invalid=scanner._lifecycle("NIFTY",breach,NOW+2,NOW+2)
    assert invalid["status"]=="INVALIDATED"
    assert invalid["lifecycle_reason"]=="STRUCTURAL_INVALIDATION"
    fresh={**c,**{k:c[k]+side*3 for k in ("price","extreme_price","micro_pivot","entry_limit","invalidation_price")}}
    assert scanner._lifecycle("NIFTY",fresh,NOW+3,NOW+3)["status"]=="ARMED"


@pytest.mark.parametrize("direction", ["BUY", "SELL"])
def test_armed_revalidation_tracks_forward_retest_and_freezes_entry(direction):
    scanner = LiveScanner()
    side = 1 if direction == "BUY" else -1
    def price(x): return 100 + side*x
    c = {"direction": direction, "pattern": "V_REVERSAL", "setup_ready": True,
         "control_shift": False, "invalidation_price": price(-2),
         "extreme_price": price(0), "micro_pivot": price(.2),
         "entry_limit": price(3), "unit": 1, "score": 80, "price": price(0)}
    def step(n, offset, **kwargs):
        candidate = {**c, "price": price(offset), **kwargs.pop("candidate", {})}
        return scanner._lifecycle("NIFTY", candidate, NOW+n, NOW+n, **kwargs)
    arm = step(0, 0)
    assert arm["armed_revalidation"]["adverse_extension"] == 0
    revision = step(1, -1.8, transition=False)
    assert revision["armed_revalidation"]["adverse_extension"] == 0
    small = step(2, -.5)
    assert small["armed_revalidation"]["extreme_extended"]
    assert not small["armed_revalidation"]["material_retest"]
    retest = step(3, -1.25)
    assert retest["status"] == "ARMED"
    assert retest["armed_revalidation"]["extension_units"] == pytest.approx(1.25)
    entry = step(4, .8, candidate={"control_shift": True, "setup_ready": False,
        "components": {"pattern_geometry": 0, "adverse_impulse": 20},
        "direct_pivot": price(1.0)})
    assert entry["status"] == "TRIGGERED"  # shadow evidence does not delay live entry
    audit = entry["armed_revalidation"]
    assert audit["material_retest"]
    assert audit["pattern_geometry_at_entry"] is False
    assert audit["adverse_impulse_at_entry"] is True
    assert audit["current_prior_pivot_reclaimed"] is False
    assert step(5, -1.8)["armed_revalidation"] == audit
    assert step(6, 4)["armed_revalidation"] == audit
    assert scanner.recent_alerts["NIFTY"][-1]["armed_revalidation"] == audit
    assert arm["armed_revalidation"]["adverse_extension"] == 0


def test_vptx_market_open_fails_closed_for_unverified_year():
    unverified = int(datetime(2028, 1, 3, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp() * 1000)
    assert market_open(unverified) is False

