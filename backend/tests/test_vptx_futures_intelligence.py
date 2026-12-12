from dataclasses import replace

from app.scanner.common_futures_evidence import Evidence
from app.scanner.common_futures_pressure import Pressure
from app.scanner.vptx_futures_intelligence import ReversalPressure, apply_reversal_pressure
from app.scanner.vptx_live_worker import LiveScanner


def candidate(blockers=("ABSORPTION",)):
    return {"direction": "BUY", "setup_ready": False, "control_shift": False,
            "arm_blockers": list(blockers), "components": {"pattern_geometry": 25,
            "adverse_impulse": 20, "impact_decay": 0, "near_extreme": 15,
            "opposing_flow": 0, "book_pressure": 5}, "score": 65,
            "evidence": ["NO_QUALIFIED_PRE_ARM"]}


def pressure(**kw):
    return Pressure(Evidence("OBSERVED", 2, 2, volume_delta=10), "OBSERVED", **kw)


def test_absorption_can_only_replace_sole_absorption_blocker():
    p = pressure(absorption_proxy="BULLISH", refill_support="BULLISH")
    c = candidate()
    assert apply_reversal_pressure(c, p) and c["setup_ready"]
    assert c["score"] == 85 and c["arm_blockers"] == []
    for blockers in (("ABSORPTION", "PATTERN_GEOMETRY"), ("ENTRY_BUDGET",), ("EXTREME_PROXIMITY",)):
        c = candidate(blockers)
        assert apply_reversal_pressure(c, p) and not c["setup_ready"]
    c = candidate()
    assert apply_reversal_pressure(c, replace(p, evidence=Evidence("OBSERVED",2,2,volume_delta=0)))
    assert not c["setup_ready"]


def test_opposed_persistent_pressure_vetoes_new_admission():
    c = candidate()
    p = replace(pressure(direction="BEARISH", persistence=2), status="PERSISTENT")
    assert not apply_reversal_pressure(c, p)
    assert c["futures_pressure_decision"]["status"] == "OPPOSED"
    assert apply_reversal_pressure(candidate(), replace(p, status="BUILDING"))


def test_common_shift_requires_geometry_and_original_armed_pivot():
    c = candidate()
    p = replace(pressure(direction="BULLISH", persistence=2, control_shift="BULLISH"), status="PERSISTENT")
    assert apply_reversal_pressure(c, p) and c["common_control_shift"]
    assert not c["control_shift"] and not c["setup_ready"]
    anchor = {"micro_pivot": 100., "unit": 2., "pivot_margin": .5}
    assert LiveScanner(futures_intelligence=True)._armed_entry_reason(c, anchor, 100.6, 1) == "COMMON_FUTURES_CONTROL_SHIFT"
    assert LiveScanner(futures_intelligence=True)._armed_entry_reason(c, anchor, 100.4, 1) is None
    assert LiveScanner()._armed_entry_reason(c, anchor, 100.6, 1) is None
    c["components"]["pattern_geometry"] = 0
    apply_reversal_pressure(c, p)
    assert not c["common_control_shift"]


def row(n, **kw):
    return {"timestamp_ns": n*10**9, "received_ns": n*10**9, "key": "NFO:FUT:1",
            "expiry": "2026-12-29", "session": "angel-1", "price": 100.,
            "volume": 1000, "oi": 500, "bid": 99., "ask": 101.,
            "bid_qty": 10., "ask_qty": 10., **kw}


def test_lane_identity_and_causal_spot():
    lane = ReversalPressure()
    assert lane.observe("NIFTY", "g1", row(1), row(2)).evidence.basis is None
    e = lane.observe("NIFTY", "g1", row(2, price=101., volume=1020, oi=490), row(1))
    assert e.evidence.positioning == "SHORT_COVERING" and e.evidence.basis == 1
    assert lane.observe("NIFTY", "g2", row(3, volume=9999)).status == "WARMING"


def test_reset_and_unavailable_default_are_safe():
    scanner = LiveScanner(futures_intelligence=True)
    scanner.futures_pressure["NIFTY"] = ReversalPressure()
    scanner.reset("NIFTY")
    assert "NIFTY" not in scanner.futures_pressure
    c = candidate()
    assert apply_reversal_pressure(c, None) and not c["setup_ready"]
