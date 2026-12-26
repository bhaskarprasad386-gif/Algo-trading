"""Directional pressure and causal local-evidence regressions."""
from copy import deepcopy

import pytest

from app.scanner.vptx_early_entry import early_candidates
from app.scanner.vptx_live_worker import LiveScanner, classified_ticks
from app.scanner.vptx_pressure import directional_pressure
from tests.test_vptx_early_entry import IMPULSE, replay_frame
from tests.test_vptx_live_worker import NOW, row, state


def v_candidate(result, direction):
    return next(c for c in state(result)["candidates"]
                if c["pattern"] == "V_REVERSAL" and c["direction"] == direction)


def pressure_ticks(prices, deltas, *, sign=1):
    prices = [p if sign == 1 else 50000-p for p in prices]
    volume = 1000
    rows = [row(NOW, prices[0], volume=volume)]
    for i, (p, delta) in enumerate(zip(prices[1:], deltas), 1):
        volume += delta
        rows.append(row(NOW+i*500, p, volume=volume))
    return classified_ticks(rows)[0]


@pytest.mark.parametrize("direction,sign", [("BUY", 1), ("SELL", -1)])
def test_measured_absorption_then_causal_control_transfer(direction, sign):
    prices = [p if sign == 1 else 50000-p for p in IMPULSE]
    scanner = LiveScanner()
    f, now = replay_frame(prices)
    arm = v_candidate(scanner.step(f, now), direction)
    assert arm["status"] == "ARMED"
    assert arm["pressure"]["absorption"] and arm["pressure"]["failed_continuation"]
    assert arm["pressure"]["recent_adverse_bursts"] >= 2
    assert arm["pressure"]["adverse_impact_decay"] >= .35
    frozen = deepcopy(arm["anchor"]["armed_pressure"])
    for increment in (.4, .8, 1.2):
        prices.append((IMPULSE[-1] if sign == 1 else 50000-IMPULSE[-1]) + sign*increment)
        f, now = replay_frame(prices)
        entry = v_candidate(scanner.step(f, now), direction)
    assert entry["status"] == "TRIGGERED"
    assert entry["anchor"]["armed_pressure"] == frozen
    assert entry["entry_pressure"]["control_transfer"]
    assert entry["entry_pressure"]["latest_favorable_volume"] > 0
    saved = deepcopy(entry["entry_pressure"])
    # Expansion cannot overwrite historical entry flow or retroactively change
    # the original causal warning and entry.
    prices.append(prices[-1]+sign*4)
    f, now = replay_frame(prices)
    expanded = v_candidate(scanner.step(f, now), direction)
    assert expanded["status"] == "EXPANSION" and expanded["entry_pressure"] == saved
    alerts = [a for a in state(scanner.step(f, now))["recent_alerts"]
              if a["pattern"] == "V_REVERSAL" and a["direction"] == direction]
    assert [a["pressure"] for a in alerts] == [frozen, saved]


@pytest.mark.parametrize("direction,sign", [("BUY", 1), ("SELL", -1)])
def test_quiet_or_unclassified_book_never_proves_absorption(direction, sign):
    # Real adverse impulse, then quiet quotes without any new opposing trades.
    ticks = pressure_ticks(IMPULSE, [20]*(len(IMPULSE)-8)+[0]*7, sign=sign)
    item = next(c for c in early_candidates(ticks)
                if c["pattern"] == "V_REVERSAL" and c["direction"] == direction)
    assert item["pressure"]["adverse_impact_decay"] is None
    assert not item["pressure"]["absorption"]
    assert not item["setup_ready"] and not item["control_shift"]


@pytest.mark.parametrize("direction,sign", [("BUY", 1), ("SELL", -1)])
def test_old_unclassified_tape_does_not_gate_valid_local_entry(direction, sign):
    prefix = [25030+i*.01 for i in range(120)]
    prices = [p if sign == 1 else 50000-p for p in prefix+IMPULSE]
    scanner = LiveScanner()
    def old_bad_frame(prices):
        f, now = replay_frame(prices)
        for r in f["tapes"]["NIFTY"]["future"][:len(prefix)-1]:
            r["bid"], r["ask"] = 0, 0
        return f, now
    f, now = old_bad_frame(prices)
    initial = scanner.step(f, now)
    item = v_candidate(initial, direction)
    assert state(initial)["layers"]["flow_toxicity"]["classified_volume_ratio"] < .6
    assert item["status"] == "ARMED"
    prices += [prices[-1]+sign*i for i in (.4,.8,1.2)]
    f, now = old_bad_frame(prices)
    f["published_at_ms"] = now+180_000
    entered = scanner.step(f, now+180_000)
    assert state(entered)["layers"]["flow_toxicity"]["classified_volume_ratio"] < .6
    assert v_candidate(entered, direction)["status"] == "TRIGGERED"


@pytest.mark.parametrize("direction,sign", [("BUY", 1), ("SELL", -1)])
def test_quote_only_reclaim_cannot_inherit_prior_opposing_flow(direction, sign):
    # First two small favorable trades bring local flow into the window.
    # The next price crosses the pivot, but carries no traded volume.
    prices = [p if sign == 1 else 50000-p for p in IMPULSE]
    scanner = LiveScanner()
    f, now = replay_frame(prices)
    arm = v_candidate(scanner.step(f, now), direction)
    assert arm["status"] == "ARMED"
    prices += [prices[-1]+sign*i for i in (.4,.8,1.2)]
    f, now = replay_frame(prices)
    f["tapes"]["NIFTY"]["future"][-1]["volume"] = f["tapes"]["NIFTY"]["future"][-2]["volume"]
    item = v_candidate(scanner.step(f, now), direction)
    assert item["status"] == "ARMED"
    assert not item["pressure"]["control_transfer"]
    assert item["pressure"]["latest_favorable_volume"] == 0
    # The first genuine favorable traded observation can enter without
    # waiting for a completed reversal.
    prices.append(prices[-1]+sign*.1)
    latest, later = replay_frame(prices)
    latest["tapes"]["NIFTY"]["future"][-2]["volume"] = latest["tapes"]["NIFTY"]["future"][-3]["volume"]
    entered = v_candidate(scanner.step(latest, later), direction)
    assert entered["status"] == "TRIGGERED"


@pytest.mark.parametrize("bad_quote", [(0,100), (105,95), (80,120)])
def test_bad_previous_quote_keeps_volume_without_side_assignment(bad_quote):
    prev, latest = row(NOW, 100, volume=1000), row(NOW+500, 101, volume=1020)
    prev["bid"], prev["ask"] = bad_quote
    ticks, coverage = classified_ticks([prev, latest])
    assert len(ticks) == 1 and ticks[0]["price"] == 101
    assert ticks[0]["volume_delta"] == 20 and ticks[0]["volume_known"]
    assert ticks[0]["price_change"] == 1
    assert not ticks[0]["trade_quote_valid"]
    assert ticks[0]["buy_volume"] == ticks[0]["sell_volume"] == coverage == 0


def test_volume_reset_unknown_not_zero_known():
    ticks, _ = classified_ticks([row(NOW, 100, volume=1000), row(NOW+500, 99, volume=10)])
    assert ticks[0]["volume_delta"] == 0 and not ticks[0]["volume_known"]
    assert ticks[0]["price_change"] == -1


def test_adverse_path_not_netted_away_by_bounce():
    # Adverse force is as strong in the second window as in the first,
    # despite a favorable price bounce that makes the net move zero.
    def tick(price, change, buy=0, sell=0):
        return {"price": price, "price_change": change, "buy_volume": buy, "sell_volume": sell,
                "volume_delta": buy+sell, "volume_known": True}
    slow = [tick(100-i, -1, sell=10) for i in range(10)]
    fast = [tick(90, -1, sell=10), tick(91, 1, buy=10),
            tick(90, -1, sell=10), tick(91, 1, buy=10)]
    p = directional_pressure(slow, fast, fast, 1, 1)
    assert p["adverse_impact_decay"] == 0
    assert not p["absorption"] and not p["control_transfer"]


@pytest.mark.parametrize("direction,sign", [("BUY", 1), ("SELL", -1)])
def test_first_qualified_opposing_trade_can_enter_on_first_pivot_break(direction, sign):
    prices = [p if sign == 1 else 50000-p for p in IMPULSE]
    scanner = LiveScanner()
    f, now = replay_frame(prices)
    armed = v_candidate(scanner.step(f, now), direction)
    assert armed["status"] == "ARMED"
    f, now = replay_frame(prices+[prices[-1]+sign*.6])
    ticks = f["tapes"]["NIFTY"]["future"]
    ticks[-1]["volume"] = ticks[-2]["volume"] + 200
    f["published_at_ms"] = now+180_000
    entry = v_candidate(scanner.step(f, now+180_000), direction)
    assert entry["status"] == "TRIGGERED"
    assert entry["entry_price"] == ticks[-1]["price"]
    assert abs(entry["entry_price"]-prices[-1]) == pytest.approx(.6)
    assert entry["entry_pressure"]["micro_favorable_bursts"] == 1
    assert entry["entry_at_ms"] == now


@pytest.mark.parametrize("side", [1, -1])
@pytest.mark.parametrize("depth,expected", [(1.0, True), (1.5, True), (3.0, False)])
def test_failed_continuation_preserves_adverse_excursion_through_bounce(side, depth, expected):
    def tick(price, change, favorable=0, adverse=0):
        buy, sell = (favorable, adverse) if side == 1 else (adverse, favorable)
        return {"price": 1000 + side * price, "price_change": side * change,
                "buy_volume": buy, "sell_volume": sell,
                "volume_delta": buy + sell, "volume_known": True}
    slow = [tick(100-i, -1, adverse=10) for i in range(10)]
    fast = [tick(90, -1, adverse=100),
            tick(90-depth, -depth, adverse=100),
            tick(90-depth/2, depth/2, favorable=100),
            tick(90, depth/2, favorable=100)]
    p = directional_pressure(slow, fast, fast, side, 1.0)
    assert p["absorption"]  # impact decay alone cannot prove a failed attack
    assert p["recent_adverse_excursion"] == pytest.approx(depth)
    assert p["failed_continuation"] is expected
    assert fast[0]["price"] == fast[-1]["price"]
