"""Causal replay: prefix-only setups, mirrored BUY/SELL, never chase."""
from copy import deepcopy

import pytest

from app.scanner.vptx_early_entry import early_candidates, ARM_MAX_MS, ENTRY_MAX_MS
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


def test_stalled_mailbox_cannot_leave_a_trade_entry_active():
    scanner = LiveScanner()
    candidate(scanner, IMPULSE, "V_REVERSAL", "BUY")
    prices = IMPULSE + [IMPULSE[-1]+i for i in (.4,.8,1.2)]
    f, now = replay_frame(prices)
    result = scanner.step(f, now)
    candidate0 = next(c for c in state(result)["candidates"] if c["pattern"] == "V_REVERSAL" and c["direction"] == "BUY")
    assert candidate0["status"] == "TRIGGERED"
    f["published_at_ms"] = now+ENTRY_MAX_MS
    later = scanner.step(f, now+ENTRY_MAX_MS)
    candidate1 = next(c for c in state(later)["candidates"] if c["pattern"] == "V_REVERSAL" and c["direction"] == "BUY")
    assert candidate1["status"] == "EXPANSION"
    assert not candidate1["trigger_ready"]


def test_entry_on_delayed_tick_is_not_accepted():
    scanner = LiveScanner()
    candidate(scanner, IMPULSE, "V_REVERSAL", "BUY")
    f, now = replay_frame(IMPULSE+[IMPULSE[-1]+i for i in (.4,.8,1.2)])
    f["published_at_ms"] = now+2500
    item = next(c for c in state(scanner.step(f, now+2500))["candidates"]
                if c["pattern"] == "V_REVERSAL" and c["direction"] == "BUY")
    assert item["status"] != "TRIGGERED"


def test_arm_expires_without_reversal_or_retroactive_trigger():
    scanner = LiveScanner()
    f, now = replay_frame(IMPULSE)
    scanner.step(f, now)
    # Direct lifecycle test: a setup cannot stay armed indefinitely.
    item = scanner.states["NIFTY"][("V_REVERSAL", "BUY")]
    out = scanner._lifecycle("NIFTY", {**item, "control_shift": True}, now+ARM_MAX_MS+1, now+ARM_MAX_MS+1)
    assert out["status"] == "MISSED" and not out["trigger_ready"]


def test_api_expiry_fences_delayed_page_poll(tmp_path, monkeypatch):
    from app.scanner import vpt_x_reversal_routes as routes
    from app.scanner import vptx_live_mailbox as mailbox

    scanner = LiveScanner()
    candidate(scanner, IMPULSE, "V_REVERSAL", "BUY")
    f, now = replay_frame(IMPULSE+[IMPULSE[-1]+i for i in (.4,.8,1.2)])
    result = scanner.step(f, now)
    monkeypatch.setattr(mailbox, "RESULT_PATH", tmp_path / "result.json")
    monkeypatch.setattr(routes, "_live_generation_provider", lambda: f["generation"])
    monkeypatch.setattr(routes, "_now_ms", lambda: now+ENTRY_MAX_MS)
    mailbox.write_snapshot(mailbox.RESULT_PATH, result)
    out = state(routes.live())
    item = next(x for x in out["candidates"] if x["pattern"] == "V_REVERSAL" and x["direction"] == "BUY")
    assert item["status"] == "EXPANSION"
    assert item["trigger_ready"] is False


def test_regressing_tape_clears_armed_state():
    scanner = LiveScanner()
    candidate(scanner, IMPULSE, "V_REVERSAL", "BUY")
    f, now = replay_frame(IMPULSE[:-1])
    result = scanner.step(f, now+500)
    item = state(result)
    assert item["status"] == "WARMING_UP"
    assert item["reason"] == "SOURCE_TIMESTAMP_REGRESSION"
    assert not item["candidates"]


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
