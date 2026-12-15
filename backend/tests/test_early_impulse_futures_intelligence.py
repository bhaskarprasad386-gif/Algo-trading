from dataclasses import replace

from app.scanner.common_futures_evidence import Evidence
from app.scanner.common_futures_pressure import Pressure
from app.scanner.early_impulse_futures_intelligence import (
    apply_pressure_decision, causal_basis_series, futures_observation,
)
from app.scanner.early_impulse_synchronized_snapshot import TimedQuote
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord


def quote(n, source, price):
    return TimedQuote("test", n, price, exchange_timestamp_ns=source)


def test_asof_basis_unequal_cadence_and_no_future_spot():
    spot = [quote(1, 10, 100), quote(3, 30, 102), quote(6, 60, 104)]
    futures = [quote(2, 20, 101), quote(4, 40, 104), quote(5, 50, 105)]
    assert causal_basis_series(futures, spot) == ([101, 104, 105], [100, 102, 102])


def test_basis_ignores_source_regression_and_accepts_old_causal_spot():
    spot = [quote(1, 100, 100), quote(3, 300, 102)]
    futures = [quote(2, 200, 101), quote(4, 250, 103), quote(5, 100, 90),
               quote(6, 10**15, 104)]
    assert causal_basis_series(futures, spot) == ([101, 104], [100, 102])


def baseline(score=70, direction="BUY", good=True):
    return {"score": score, "direction": direction, "grade": "WATCH",
            "eligible": False, "gates": {"data_valid": True, "entry_not_extended": good},
            "rejection_reasons": ["SCORE_BELOW_TRADE_THRESHOLD"]}


def pressure(direction="BULLISH", status="PERSISTENT", persistence=2):
    return Pressure(Evidence("OBSERVED", 2, 2), status, direction, persistence)


def test_aligned_pressure_participates_in_actual_decision():
    r = apply_pressure_decision(baseline(), pressure())
    assert r["score"] == 76 and r["eligible"] and r["grade"] == "B"
    assert r["futures_pressure_decision"]["baseline_score"] == 70
    assert not apply_pressure_decision(baseline(good=False), pressure())["eligible"]


def test_opposed_pressure_vetoes_and_unconfirmed_does_not_boost():
    r = apply_pressure_decision(baseline(90), pressure("BEARISH"))
    assert not r["eligible"] and r["score"] == 90
    assert "NO_PERSISTENT_FUTURES_OPPOSITION" in r["rejection_reasons"]
    assert apply_pressure_decision(baseline(), pressure(status="BUILDING", persistence=1))["score"] == 70
    assert apply_pressure_decision(baseline(), None)["score"] == 70


def test_record_adapter_uses_only_causal_spot_and_real_identity():
    record = MarketDataRecord(InstrumentKey("NFO", "FUT", "1"), "NIFTYFUT",
                              InstrumentType.FUTURE, 10**9,
                              exchange_timestamp_ns=10**9, provider_session_id="angel-1",
                              ltp=100, volume=1000, oi=500, underlying="NIFTY", expiry="2026-12-29")
    o = futures_observation(record, 20, 1, 2, quote(19, 10**9+1, 99))
    assert o.spot is None and o.oi == 500 and o.identity.generation == "1:2"
    assert futures_observation(record, 20, 1, 2, quote(19, 10**9, 99)).spot == 99
    assert futures_observation(replace(record, provider_session_id=None), 20, 1, 2, None) is None
