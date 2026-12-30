"""Pure adapter contract tests; never generate live scanner signals."""
import pytest

from app.market_data.market_intelligence_observation import (
    MIN_WINDOW_NS, Observation, RollingMarketObservation,
)
from app.market_data.market_intelligence_previous_session import ContractIdentity
from app.market_data.market_intelligence_snapshot import MarketIntelligencePublisher
from app.market_data.market_intelligence_adapters import adapt_all, adapt_for_scanner

START = 1_800_000_000_000_000_000


def _snapshot():
    contract = ContractIdentity("NIFTY", "NFO", "123", "2027-01-28", "FUTURE")
    state = RollingMarketObservation()
    state.observe(Observation(START, 100, oi=100, oi_timestamp_ns=START))
    state.observe(Observation(START+MIN_WINDOW_NS, 102, oi=120,
                              oi_timestamp_ns=START+MIN_WINDOW_NS))
    return MarketIntelligencePublisher(underlying="NIFTY", contract=contract).publish(
        observations=state, now_ns=START+MIN_WINDOW_NS)


def test_three_scanners_receive_independent_read_only_views():
    snapshot = _snapshot()
    views = adapt_all(snapshot, now_ns=snapshot.as_of_ns)
    assert [view.scanner for view in views] == [
        "VPT_X", "EARLY_IMPULSE_PRO", "VOLATILITY_PULSE_PRO"]
    assert views[0].status == "OBSERVATION_READY"
    assert views[1].status == "INCOMPLETE"
    assert "PREVIOUS_SESSION_OI_REFERENCE" in views[1].missing
    assert "BROKER_NATIVE_IV_EXTERNAL_CONFIRMATION" in views[2].missing
    assert all(view.authorization == "OBSERVATION_ONLY_NO_SIGNAL_AUTHORITY"
               for view in views)
    with pytest.raises((AttributeError, TypeError)):
        views[0].status = "EARLY_ENTRY"


def test_stale_and_future_snapshot_fail_closed():
    snapshot = _snapshot()
    stale = adapt_for_scanner(snapshot, "VPT_X",
                              now_ns=snapshot.as_of_ns+6_000_000_000)
    assert stale.status == "INCOMPLETE"
    assert "FRESH_SHARED_SNAPSHOT" in stale.missing
    future = adapt_for_scanner(snapshot, "VPT_X",
                               now_ns=snapshot.as_of_ns-1)
    assert "FRESH_SHARED_SNAPSHOT" in future.missing


def test_unknown_scanner_rejected():
    with pytest.raises(ValueError):
        adapt_for_scanner(_snapshot(), "SYNTHETIC_FUTURE", now_ns=START)


def test_iv_strike_evidence_must_match_expiry_and_freshness():
    from dataclasses import replace
    from app.market_data.market_intelligence_zones import StrikeOILevel
    snapshot = _snapshot()
    mismatch = StrikeOILevel("NIFTY", "2027-02-25", 26000, "CE", "99",
                             100, 110, START, START+MIN_WINDOW_NS)
    view = adapt_for_scanner(replace(snapshot, option_strike_oi=(mismatch,)),
                             "VOLATILITY_PULSE_PRO", now_ns=snapshot.as_of_ns)
    assert "FRESH_MATCHED_STRIKE_OI_EVIDENCE" in view.missing
    matched = replace(mismatch, expiry=snapshot.contract.expiry)
    view = adapt_for_scanner(replace(snapshot, option_strike_oi=(matched,)),
                             "VOLATILITY_PULSE_PRO", now_ns=snapshot.as_of_ns)
    assert "FRESH_MATCHED_STRIKE_OI_EVIDENCE" in view.evidence
    assert "BROKER_NATIVE_IV_EXTERNAL_CONFIRMATION" in view.missing
    stale = replace(matched, current_timestamp_ns=START+1)
    view = adapt_for_scanner(replace(snapshot, option_strike_oi=(stale,)),
                             "VOLATILITY_PULSE_PRO", now_ns=snapshot.as_of_ns)
    assert "FRESH_MATCHED_STRIKE_OI_EVIDENCE" in view.missing
