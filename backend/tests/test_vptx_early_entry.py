"""Causal replay: prefix-only setups, mirrored BUY/SELL, never chase."""
from copy import deepcopy

import pytest

from app.scanner.vptx_early_entry import early_candidates
from app.scanner.vptx_live_worker import LiveScanner
from tests.test_vptx_live_worker import NOW, frame, row, state

SWING = [25020-i*.5 for i in range(18)] + [
    25011, 25010.5, 25010, 25010.5, 25011, 25011.5, 25012, 25012.5,
    25012, 25011.5, 25011, 25010.5, 25010.2, 25010.05, 25009.95,
    25009.85, 25009.8, 25009.75, 25009.7,
]
IMPULSE = [25020-i*.5 for i in range(25)] + [
    25007.8, 25007.65, 25007.55, 25007.45, 25007.4, 25007.35, 25007.3,
]


def replay_frame(prices):
    now = NOW + (len(prices)-1)*500
    f = frame(now)
    f["tapes"]["NIFTY"]["future"] = [
        row(NOW+i*500, price, volume=1000+i*20) for i, price in enumerate(prices)
    ]
    f["tapes"]["NIFTY"]["index"] = [
        row(NOW+i*500, price-30, kind="index", session="provider:3:0:1")
        for i, price in enumerate(prices)
    ]
    return f, now


def candidate(scanner, prices, pattern, direction):
    f, now = replay_frame(prices)
    result = scanner.step(f, now)
    return next(c for c in state(result)["candidates"] if c["pattern"] == pattern and c["direction"] == direction)


@pytest.mark.parametrize("pattern,setup", [
    ("SWING_EXHAUSTION", SWING),
    ("COMPRESSION_REVERSAL", IMPULSE),
    ("V_REVERSAL", IMPULSE),
])
@pytest.mark.parametrize("direction", ["BUY", "SELL"])
def test_entry_before_full_reversal_on_observed_prefixes(pattern, setup, direction):
    sign = 1 if direction == "BUY" else -1
    prices = [p if sign == 1 else 50000-p for p in setup]
    scanner = LiveScanner()
    armed = candidate(scanner, prices, pattern, direction)
    assert armed["status"] == "ARMED" and armed["entry_at_ms"] is None
    # Append only observed ticks, never inspect the future suffix.
    for shift in (.4, .8, 1.2):
        prefix = prices + [prices[-1]+sign*i for i in (.4, .8, 1.2) if i <= shift]
        live = candidate(scanner, prefix, pattern, direction)
    assert live["status"] == "TRIGGERED"
    assert live["entry_at_ms"] > armed["armed_at_ms"]
    assert abs(live["entry_price"] - prices[-1]) == pytest.approx(1.2)
    assert abs(live["entry_price"] - prices[-1]) < .35 * abs(prices[0] - prices[-1])
    assert live["entry_limit"] == armed["entry_limit"]
    assert live["invalidation_price"] == armed["invalidation_price"]
    expanded = candidate(scanner, prices+[prices[-1]+sign*i for i in (.4,.8,1.2,4)], pattern, direction)
    assert expanded["status"] == "EXPANSION" and not expanded["trigger_ready"]
    assert expanded["entry_price"] == live["entry_price"]


def test_no_backdated_entry_if_first_observation_is_already_reversing():
    prices = IMPULSE + [IMPULSE[-1]+i for i in (.4,.8,1.2,4)]
    result = candidate(LiveScanner(), prices, "V_REVERSAL", "BUY")
    assert result["status"] not in {"TRIGGERED", "ARMED"}
    assert result["entry_at_ms"] is None


def test_gap_into_expansion_skips_entry_even_after_armed():
    scanner = LiveScanner()
    arm = candidate(scanner, IMPULSE, "V_REVERSAL", "BUY")
    assert arm["status"] == "ARMED"
    result = candidate(scanner, IMPULSE+[IMPULSE[-1]+4], "V_REVERSAL", "BUY")
    assert result["status"] == "MISSED" and result["entry_at_ms"] is None


def test_monotone_impulse_without_stall_is_watch_only():
    scanner = LiveScanner()
    prices = [25020-i*.5 for i in range(35)]
    for direction in ("BUY", "SELL"):
        for pattern in ("SWING_EXHAUSTION", "COMPRESSION_REVERSAL", "V_REVERSAL"):
            result = candidate(scanner, prices, pattern, direction)
            assert result["status"] == "WATCH"


def test_idle_time_never_expires_entry():
    scanner = LiveScanner()
    candidate(scanner, IMPULSE, "V_REVERSAL", "BUY")
    prices = IMPULSE + [IMPULSE[-1]+i for i in (.4,.8,1.2)]
    f, now = replay_frame(prices)
    result = scanner.step(f, now)
    before = next(c for c in state(result)["candidates"] if c["pattern"] == "V_REVERSAL" and c["direction"] == "BUY")
    assert before["status"] == "TRIGGERED"
    later = scanner.step(f, now+180_000)
    after = next(c for c in state(later)["candidates"] if c["pattern"] == "V_REVERSAL" and c["direction"] == "BUY")
    assert after["status"] == "TRIGGERED" and after["signal_id"] == before["signal_id"]
    assert after["trigger_ready"] and not later["source_heartbeat_ok"]


@pytest.mark.parametrize("delay", [2500, 15000, 180000])
def test_entry_on_delayed_tick_is_calculated(delay):
    scanner = LiveScanner()
    candidate(scanner, IMPULSE, "V_REVERSAL", "BUY")
    f, now = replay_frame(IMPULSE+[IMPULSE[-1]+i for i in (.4,.8,1.2)])
    f["published_at_ms"] = now+delay
    item = next(c for c in state(scanner.step(f, now+delay))["candidates"]
                if c["pattern"] == "V_REVERSAL" and c["direction"] == "BUY")
    assert item["status"] == "TRIGGERED"


def test_arm_transitions_by_price_not_elapsed_time():
    scanner = LiveScanner()
    f, now = replay_frame(IMPULSE)
    scanner.step(f, now)
    item = scanner.states["NIFTY"][("V_REVERSAL", "BUY")]
    assert item["status"] == "ARMED"
    c = {**item, "control_shift": True, "price": item["micro_pivot"] + .5 * item["unit"]}
    out = scanner._lifecycle("NIFTY", c, now+180000, now+180000)
    assert out["status"] == "TRIGGERED"


def test_api_heartbeat_and_tick_age_are_diagnostic_only(tmp_path, monkeypatch):
    from app.scanner import vpt_x_reversal_routes as routes
    from app.scanner import vptx_live_mailbox as mailbox
    scanner = LiveScanner()
    candidate(scanner, IMPULSE, "V_REVERSAL", "BUY")
    f, now = replay_frame(IMPULSE+[IMPULSE[-1]+i for i in (.4,.8,1.2)])
    result = scanner.step(f, now)
    monkeypatch.setattr(mailbox, "RESULT_PATH", tmp_path / "result.json")
    monkeypatch.setattr(routes, "_live_generation_provider", lambda: f["generation"])
    monkeypatch.setattr(routes, "_now_ms", lambda: now+180000)
    mailbox.write_snapshot(mailbox.RESULT_PATH, result)
    response = routes.live()
    item = next(x for x in state(response)["candidates"] if x["pattern"] == "V_REVERSAL" and x["direction"] == "BUY")
    assert item["status"] == "TRIGGERED" and item["trigger_ready"]
    assert not response["worker_heartbeat_ok"]


def test_regressing_tape_does_not_erase_calculation_or_armed_state():
    scanner = LiveScanner()
    arm = candidate(scanner, IMPULSE, "V_REVERSAL", "BUY")
    f, now = replay_frame(IMPULSE[:-1])
    item = state(scanner.step(f, now+500))
    assert item["status"] == "LIVE"
    assert next(c for c in item["candidates"] if c["pattern"] == "V_REVERSAL" and c["direction"] == "BUY")["signal_id"] == arm["signal_id"]


def test_elapsed_time_and_tick_density_do_not_change_geometry():
    for spacing in (1, 500, 10_000, 60_000):
        scanner = LiveScanner()
        f, now = replay_frame(IMPULSE)
        for rows in f["tapes"]["NIFTY"].values():
            for i, r in enumerate(rows):
                r["timestamp_ns"] = (NOW+i*spacing)*1_000_000
                r["received_ns"] = r["timestamp_ns"]
        result = state(scanner.step(f, now+300000))
        assert next(c for c in result["candidates"] if c["pattern"] == "V_REVERSAL" and c["direction"] == "BUY")["status"] == "ARMED"


def test_recent_alert_history_only_records_transitions_and_resets():
    scanner = LiveScanner()
    armed = candidate(scanner, IMPULSE, "V_REVERSAL", "BUY")
    assert armed["status"] == "ARMED"
    candidate(scanner, IMPULSE, "V_REVERSAL", "BUY")
    prices = IMPULSE + [IMPULSE[-1]+i for i in (.4,.8,1.2)]
    entry = candidate(scanner, prices, "V_REVERSAL", "BUY")
    assert entry["status"] == "TRIGGERED"
    candidate(scanner, prices, "V_REVERSAL", "BUY")
    f, now = replay_frame(prices + [IMPULSE[-1]+4])
    result = state(scanner.step(f, now))
    events = [a for a in result["recent_alerts"] if a["pattern"] == "V_REVERSAL" and a["direction"] == "BUY"]
    assert [a["status"] for a in events] == ["ARMED", "TRIGGERED"]
    assert len({a["signal_id"] for a in result["recent_alerts"]}) == len(result["recent_alerts"])
    assert next(c for c in result["candidates"] if c["pattern"] == "V_REVERSAL" and c["direction"] == "BUY")["status"] == "EXPANSION"
    f["enabled"] = False
    assert state(scanner.step(f, now))["recent_alerts"] == []


@pytest.mark.parametrize("direction", ["BUY", "SELL"])
def test_direct_transfer_diagnostic_uses_prior_pivot_and_never_chases(direction):
    from app.scanner.vptx_live_worker import classified_ticks
    sign = 1 if direction == "BUY" else -1
    prices = [p if sign == 1 else 50000-p for p in IMPULSE]
    for moves in ((), (.4,), (.4,.8,1.2), (.4,.8,1.2,4)):
        f, _ = replay_frame(prices+[prices[-1]+sign*x for x in moves])
        ticks, _ = classified_ticks(f["tapes"]["NIFTY"]["future"])
        for c in early_candidates(ticks):
            if c["direction"] != direction:
                continue
            assert c["direct_pivot"] == sign*max(sign*t["price"] for t in ticks[-3:-1])
            assert isinstance(c["arm_blockers"], list)
            if c["direct_entry_ready"]:
                assert c["control_shift"]
                assert sign*(c["price"]-c["direct_pivot"]) > c["pivot_margin"]
                assert sign*(c["price"]-c["entry_limit"]) <= 0


def test_adaptive_invalidation_buffer_is_bounded_and_directional_reference_unchanged():
    from app.scanner.vptx_adaptive_geometry import calibrate_geometry
    def rows(prices):
        return [{"price":p,"bid":p-.05,"ask":p+.05} for p in prices]
    directional=calibrate_geometry(rows([100+i for i in range(30)]),129)
    assert directional["invalidation_buffer"] == pytest.approx(directional["unit"])
    noisy=calibrate_geometry(rows([100,101,100,103,100,101,100,104]*4),104)
    assert noisy["unit"] <= noisy["invalidation_buffer"] <= 2*noisy["unit"]
    assert noisy["invalidation_buffer"] > noisy["unit"]


@pytest.mark.parametrize("side",[1,-1])
def test_pattern_shadow_geometry_is_prior_only_and_pattern_specific(side):
    from app.scanner.vptx_live_worker import classified_ticks
    prices=[p if side==1 else 50000-p for p in IMPULSE]
    f,_=replay_frame(prices)
    ticks,_=classified_ticks(f["tapes"]["NIFTY"]["future"])
    candidates={c["pattern"]:c for c in early_candidates(ticks) if c["direction"]==("BUY" if side==1 else "SELL")}
    for pattern,window in (("SWING_EXHAUSTION",ticks[-3:-1]),("COMPRESSION_REVERSAL",ticks[-7:-1]),("V_REVERSAL",ticks[-2:-1])):
        c=candidates[pattern];g=c["pattern_geometry_shadow"]
        assert g["pivot"]==side*max(side*t["price"] for t in window)
        assert side*(g["pivot"]-g["invalidation"])>0
        if g["direct_entry_ready"]:
            assert c["control_shift"]
            assert side*(c["price"]-g["pivot"])>c["pivot_margin"]
            assert side*(c["price"]-g["entry_limit"])<=0
    assert candidates["COMPRESSION_REVERSAL"]["pattern_geometry_shadow"]["pivot"] != candidates["V_REVERSAL"]["pattern_geometry_shadow"]["pivot"]


def test_paired_flow_window_reuse_matches_independent_direction_pressure():
    from app.scanner.vptx_pressure import paired_flow_windows, flow_window, directional_pressure
    from random import Random
    rng=Random(920921)
    for _ in range(50):
        price=25000.
        ticks=[]
        for i in range(37):
            move=rng.choice((-1.,-.15,0.,.2,1.5))
            price+=move
            buy=rng.choice((0,0,5,20))
            sell=rng.choice((0,0,10,30))
            tick={"price":price,"buy_volume":buy,"sell_volume":sell,"price_change":move}
            if i%3:
                tick["volume_delta"]=buy+sell+rng.choice((0,0,20))
                tick["volume_known"]=bool(i%4)
            ticks.append(tick)
        slow,fast,micro=ticks[:-7],ticks[-7:],ticks[-4:]
        paired=paired_flow_windows(slow,fast,micro)
        for side in (1,-1):
            assert paired[side]==tuple(flow_window(w,side) for w in (slow,fast,micro))
            assert directional_pressure(slow,fast,micro,side,.5,windows=paired[side])==directional_pressure(slow,fast,micro,side,.5)


def test_micro_noise_impulse_below_bps_floor_is_blocked():
    # ~5-point drift on 25,260 NIFTY (~2 bps) is below the 3.5 bps floor when follow_through_filter=True.
    prices = [25260.0 - i * 0.15 for i in range(30)] + [25255.4, 25255.2, 25255.1, 25255.05, 25255.0, 25255.0, 25255.0]
    result = candidate(LiveScanner(follow_through_filter=True), prices, "V_REVERSAL", "BUY")
    assert result["setup_ready"] is False
    assert "ADVERSE_IMPULSE" in result["arm_blockers"]
    assert result["status"] == "WATCH"


def test_retest_confirmation_blocks_first_spike_until_higher_low_pullback():
    scanner = LiveScanner(retest_confirmation=True)
    armed = candidate(scanner, IMPULSE, "V_REVERSAL", "BUY")
    assert armed["status"] == "ARMED"
    assert "HIGHER_LOW_RETEST" in armed["entry_blockers"]

    # First straight-up spike (+0.4, +0.8, +1.2) crosses micro_pivot but has no pullback yet.
    prices = list(IMPULSE)
    for shift in (.4, .8, 1.2):
        prices.append(IMPULSE[-1] + shift)
        res = candidate(scanner, prices, "V_REVERSAL", "BUY")
    assert res["status"] == "ARMED"
    assert res["trigger_ready"] is False
    assert "HIGHER_LOW_RETEST" in res["entry_blockers"]

    # Pullback holding above extreme_price (higher-low), then second push triggers.
    prices.append(IMPULSE[-1] + 0.5)
    pullback = candidate(scanner, prices, "V_REVERSAL", "BUY")
    assert pullback["armed_retest"]["pullback_seen"] is True

    prices.append(IMPULSE[-1] + 1.4)
    triggered = candidate(scanner, prices, "V_REVERSAL", "BUY")
    assert triggered["status"] == "TRIGGERED"
    assert triggered["trigger_ready"] is True


def test_follow_through_filter_blocks_heavy_ask_wall_and_tracks_mfe_mae():
    scanner = LiveScanner(follow_through_filter=True)
    f, now = replay_frame(IMPULSE)
    scanner.step(f, now)

    # Heavy ask wall (bid_qty=20, ask_qty=200 -> book_imbalance=-0.818) blocks TRIGGERED.
    prices = IMPULSE + [IMPULSE[-1] + i for i in (.4, .8, 1.2)]
    f_wall, now_wall = replay_frame(prices)
    for r in f_wall["tapes"]["NIFTY"]["future"][-3:]:
        r["bid_qty"] = 20
        r["ask_qty"] = 200
    blocked = next(c for c in state(scanner.step(f_wall, now_wall))["candidates"]
                   if c["pattern"] == "V_REVERSAL" and c["direction"] == "BUY")
    assert blocked["status"] == "ARMED"
    assert "FOLLOW_THROUGH_FUEL" in blocked["entry_blockers"]

    # Ask wall clears (bid_qty=180, ask_qty=40) -> TRIGGERED with MFE/MAE tracking.
    prices2 = prices + [IMPULSE[-1] + 1.3]
    f_ok, now_ok = replay_frame(prices2)
    triggered = next(c for c in state(scanner.step(f_ok, now_ok))["candidates"]
                     if c["pattern"] == "V_REVERSAL" and c["direction"] == "BUY")
    assert triggered["status"] == "TRIGGERED"
    assert triggered["mfe_points"] == 0.0
    assert triggered["mae_points"] == 0.0

    # Price moves +2.0 pts above entry -> mfe_points=2.0.
    f_up, now_up = replay_frame(prices2 + [prices2[-1] + 2.0])
    moved = next(c for c in state(scanner.step(f_up, now_up))["candidates"]
                 if c["pattern"] == "V_REVERSAL" and c["direction"] == "BUY")
    assert moved["mfe_points"] == pytest.approx(2.0)
    assert moved["mae_points"] == 0.0


def test_sweep_reclaim_fast_path_triggers_v_reversal_without_pullback():
    scanner = LiveScanner(retest_confirmation=True)
    # IMPULSE slow ends at 25008.0; fast sweeps below to 25007.3 then snaps back above 25008.0.
    armed = candidate(scanner, IMPULSE, "V_REVERSAL", "BUY")
    assert armed["status"] == "ARMED"

    for step_price in (25007.9, 25008.3, 25008.7):
        prices = list(IMPULSE) + [x for x in (25007.9, 25008.3, 25008.7) if x <= step_price]
        f, now = replay_frame(prices)
        for idx, r in enumerate(f["tapes"]["NIFTY"]["future"][-4:]):
            r["bid_qty"] = 120 + idx * 40
            r["ask_qty"] = 60 - idx * 10
        res = next(c for c in state(scanner.step(f, now))["candidates"]
                   if c["pattern"] == "V_REVERSAL" and c["direction"] == "BUY")
    assert res["status"] == "TRIGGERED"
    assert res["lifecycle_reason"] == "SWEEP_RECLAIM_FAST_ENTRY"
