"""Production-inspired bounded spread calibration and missed-entry evidence."""
import pytest

from app.scanner.vptx_adaptive_geometry import calibrate_geometry
from app.scanner.vptx_early_entry import early_candidates
from app.scanner.vptx_live_worker import LiveScanner
from tests.test_vptx_live_worker import NOW


def rows(side, spread, step=1.2):
    prices = [64400 + side * min(i, 9) * step for i in range(30)]
    return [{"price": p, "bid": p-spread/2, "ask": p+spread/2} for p in prices]


@pytest.mark.parametrize("side", [1, -1])
def test_production_wide_spread_cannot_dominate_price_geometry(side):
    c = calibrate_geometry(rows(side, 25.4), 64416.4)
    assert c["typical_move"] == pytest.approx(1.2)
    assert c["typical_spread"] == pytest.approx(25.4)
    assert c["price_noise_unit"] == pytest.approx(1.2)
    assert c["unit"] == pytest.approx(2.4)
    assert c["spread_geometry_capped"]
    assert 5*c["unit"] == pytest.approx(12.0)
    assert c["invalidation_buffer"] <= 2*c["unit"]


@pytest.mark.parametrize("spread, expected", [(.1, 1.2), (1.8, 1.8), (2.4, 2.4)])
def test_ordinary_spread_retains_previous_scale(spread, expected):
    c = calibrate_geometry(rows(1, spread), 64416.4)
    assert c["unit"] == pytest.approx(expected)
    assert c["unit"] == pytest.approx(max(.05, c["typical_move"],
                                         c["typical_spread"], 64416.4*.000005))


def test_flat_wide_book_never_manufactures_reversal():
    ticks = [{**r, "bid_qty": 100, "ask_qty": 100, "buy_volume": 0,
              "sell_volume": 0, "price_change": 0, "volume_delta": 0,
              "volume_known": True} for r in rows(1, 25.4, step=0)] * 2
    for c in early_candidates(ticks):
        assert not c["setup_ready"] and not c["direct_entry_ready"]
        assert "ADVERSE_IMPULSE" in c["arm_blockers"]
        assert c["entry_geometry"]["feasible"] == ("ENTRY_BUDGET" not in c["arm_blockers"])


@pytest.mark.parametrize("direction", ["BUY", "SELL"])
@pytest.mark.parametrize("terminal,offset,reason", [
    ("MISSED", 4, "NO_CHASE_BOUNDARY"),
    ("INVALIDATED", -2, "STRUCTURAL_INVALIDATION"),
])
def test_missed_entry_record_retains_original_forward_decision(direction, terminal, offset, reason):
    scanner = LiveScanner()
    side = 1 if direction == "BUY" else -1
    def p(x): return 100 + side*x
    c = {"pattern": "V_REVERSAL", "direction": direction, "price": p(0),
         "setup_ready": True, "control_shift": False, "unit": 1,
         "micro_pivot": p(.2), "entry_limit": p(2), "extreme_price": p(0),
         "invalidation_price": p(-1), "score": 80}
    arm = scanner._lifecycle("BANKNIFTY", c, NOW, NOW)
    assert arm["status"] == "ARMED"
    next_c = {**c, "price": p(offset), "setup_ready": False,
              "pressure": {"micro_flow_coverage": 0, "latest_favorable_volume": 0}}
    revision = scanner._lifecycle("BANKNIFTY", next_c, NOW+1, NOW+1, transition=False)
    assert "last_missed_entry" not in revision
    result = scanner._lifecycle("BANKNIFTY", next_c, NOW+2, NOW+2)
    assert result["status"] == terminal
    audit = result["last_missed_entry"]
    assert audit["reason"] == reason
    assert audit["source_at_ms"] == NOW+2
    assert audit["micro_pivot"] == p(.2)
    assert audit["micro_flow_coverage"] == 0
    watch = scanner._lifecycle("BANKNIFTY", {**c, "setup_ready": False}, NOW+3, NOW+3)
    assert watch["status"] == "WATCH"
    assert watch["last_missed_entry"] == audit
    assert len(scanner.notification_events) == 1
