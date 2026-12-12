from dataclasses import replace

from app.scanner.common_futures_evidence import Evidence
from app.scanner.common_futures_pressure import Pressure
from app.scanner.short_covering_long_unwinding.futures_intelligence import (
    apply_common_pressure, pressure_readiness, pressure_view,
)
from app.scanner.short_covering_long_unwinding.live_worker import PositioningScanner


def pressure(direction="BULLISH", status="PERSISTENT", persistence=2):
    return Pressure(Evidence("OBSERVED", 2, 2, volume_delta=50,
                             positioning="SHORT_COVERING"), status, direction, persistence)


def scores(flow=.3):
    return {s: {"score": 40., "groups": {"quote_flow": flow, "price_pressure": .5},
                "coverage": .8 if flow is not None else .6,
                "supporting_groups": 2 if flow is not None and flow >= .25 else 1}
            for s in (1,-1)}


def test_existing_quote_group_cap_and_no_duplicate_support_count():
    s = scores()
    apply_common_pressure(s, pressure(), quote_quality=True)
    assert s[1]["score"] == 50 and s[1]["groups"]["quote_flow"] == .8
    assert s[1]["supporting_groups"] == 2 and s[1]["coverage"] == .8
    assert s[-1]["score"] == 40
    apply_common_pressure(s, pressure(), quote_quality=True)
    assert s[1]["score"] == 50
    s = scores(.95)
    apply_common_pressure(s, pressure(), quote_quality=True)
    assert s[1]["score"] == 40 and s[1]["groups"]["quote_flow"] == .95


def test_missing_group_and_no_unconfirmed_boost():
    s = scores(None)
    apply_common_pressure(s, pressure(), quote_quality=True)
    assert s[1]["score"] == 56 and s[1]["supporting_groups"] == 2
    assert s[1]["coverage"] == .8
    for p, quality in ((None, True), (pressure(status="BUILDING", persistence=1), True),
                       (pressure(), False), (replace(pressure(), spread_expansion=True), True)):
        s = scores()
        apply_common_pressure(s, p, quote_quality=quality)
        assert s == scores()


def test_opposition_blocks_only_new_readiness():
    def q():
        return {"arm_ready":True,"trigger_ready":True,"direct_entry_ready":True,
                "arm_reasons":[],"trigger_reasons":[],"direct_entry_blockers":[]}
    assert pressure_readiness(q(), pressure(), 1) == q()
    blocked = pressure_readiness(q(), pressure(), -1)
    assert not blocked["arm_ready"] and not blocked["trigger_ready"] and not blocked["direct_entry_ready"]
    assert blocked["trigger_reasons"] == ["COMMON_FUTURES_OPPOSITION"]
    assert pressure_readiness(q(), None, -1) == q()


def test_common_oi_is_not_existing_oi_proof():
    view = pressure_view(pressure(), {"classification":None})
    assert view["common_oi_positioning"] == "SHORT_COVERING"
    assert view["confirmed_oi_observation"] is None


def test_reset_and_default_disabled():
    scanner = PositioningScanner()
    assert not scanner.futures_intelligence
    scanner = PositioningScanner(futures_intelligence=True)
    scanner.pressure_lanes["NIFTY"] = object()
    scanner.pressure_latest["NIFTY"] = (1,pressure())
    scanner.reset("g2")
    assert not scanner.pressure_lanes and not scanner.pressure_latest
