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
    assert views[0].status == "INCOMPLETE"
    assert "VALID_5M_OBSERVATION" in views[0].missing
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
                             100, 110, START, START+MIN_WINDOW_NS, 10)
    weekly = ContractIdentity("NIFTY", "NFO", "99", "2027-01-07", "OPTION", 26000, "CE")
    snapshot = replace(snapshot, option_contracts=(weekly,))
    view = adapt_for_scanner(replace(snapshot, option_strike_oi=(mismatch,)),
                             "VOLATILITY_PULSE_PRO", now_ns=snapshot.as_of_ns)
    assert "FRESH_MATCHED_STRIKE_OI_EVIDENCE" in view.missing
    matched = replace(mismatch, expiry=weekly.expiry)
    view = adapt_for_scanner(replace(snapshot, option_strike_oi=(matched,)),
                             "VOLATILITY_PULSE_PRO", now_ns=snapshot.as_of_ns)
    assert "FRESH_MATCHED_STRIKE_OI_EVIDENCE" in view.evidence
    assert "BROKER_NATIVE_IV_EXTERNAL_CONFIRMATION" in view.missing
    for invalid in (replace(matched, expiry=snapshot.contract.expiry),
                    replace(matched, token="retired"), replace(matched, delta=99)):
        assert "FRESH_MATCHED_STRIKE_OI_EVIDENCE" in adapt_for_scanner(
            replace(snapshot, option_strike_oi=(invalid,)), "VOLATILITY_PULSE_PRO",
            now_ns=snapshot.as_of_ns).missing
    stale = replace(matched, current_timestamp_ns=START+1)
    view = adapt_for_scanner(replace(snapshot, option_strike_oi=(stale,)),
                             "VOLATILITY_PULSE_PRO", now_ns=snapshot.as_of_ns)
    assert "FRESH_MATCHED_STRIKE_OI_EVIDENCE" in view.missing


def test_three_scanners_receive_same_1m_5m_and_60m_context():
    snapshot = _snapshot()
    for view in adapt_all(snapshot, now_ns=snapshot.as_of_ns):
        assert view.candles_1m is snapshot.candles_1m
        assert view.candles_5m is snapshot.candles_5m
        assert view.rolling_60m is snapshot.observation
        assert view.candles_1m.interval_minutes == 1
        assert view.candles_5m.interval_minutes == 5
        assert view.observation_window_ns == 3_600_000_000_000
        assert view.observation_coverage_ns == MIN_WINDOW_NS
        assert not view.observation_full_60m


def test_projection_mismatch_fails_closed_for_all_three():
    from dataclasses import replace
    snapshot = _snapshot()
    invalid = replace(snapshot, candles_5m=replace(snapshot.candles_5m, interval_minutes=1))
    for view in adapt_all(invalid, now_ns=invalid.as_of_ns):
        assert "INVALID_5M_PROJECTION" in view.missing
        assert view.status == "INCOMPLETE"


def test_sparse_candles_fail_closed_in_each_scanner():
    snapshot = _snapshot()
    for view in adapt_all(snapshot, now_ns=snapshot.as_of_ns):
        assert "CONTINUOUS_1M_CANDLE" in view.missing
        assert "CONTINUOUS_5M_CANDLE" in view.missing
        assert view.status == "INCOMPLETE"


def test_adapters_reject_stale_completed_candles_even_in_forged_ready_snapshot():
    from dataclasses import replace
    snapshot = _snapshot()
    one = snapshot.candles_1m
    five = snapshot.candles_5m
    assert one.completed and five.completed
    # Force quality to CONTINUOUS: the independent time gate must still
    # reject evidence that is older than its timeframe.
    old_one = replace(one.completed[-1], quality="CONTINUOUS",
                      end_ns=snapshot.as_of_ns - 61_000_000_000)
    old_five = replace(five.completed[-1], quality="CONTINUOUS",
                       end_ns=snapshot.as_of_ns - 301_000_000_000)
    invalid = replace(snapshot, status="READY",
                      candles_1m=replace(one, completed=one.completed[:-1] + (old_one,)),
                      candles_5m=replace(five, completed=five.completed[:-1] + (old_five,)))
    for view in adapt_all(invalid, now_ns=invalid.as_of_ns):
        assert "CONTINUOUS_1M_CANDLE" in view.missing
        assert "CONTINUOUS_5M_CANDLE" in view.missing
        assert view.status == "INCOMPLETE"


def test_futures_zone_requires_matching_contract_and_recent_source_time():
    from dataclasses import replace
    from app.market_data.market_intelligence_zones import FuturesZoneEvidence
    snapshot = _snapshot()
    zone = FuturesZoneEvidence(
        "NIFTY", snapshot.contract.token, snapshot.contract.expiry,
        100, 102, START, snapshot.as_of_ns, 20, 2, 2,
        "LONG_BUILDUP_CANDIDATE")
    for invalid in (
        replace(zone, contract_token="different"),
        replace(zone, expiry="2027-02-25"),
        replace(zone, underlying="BANKNIFTY"),
        replace(zone, last_seen_ns=snapshot.as_of_ns - 61_000_000_000),
        replace(zone, last_seen_ns=snapshot.as_of_ns + 1),
    ):
        candidate = replace(snapshot, futures_zones=(invalid,))
        for scanner, requirement in (
            ("VPT_X", "FUTURES_POSITIONING_ZONE"),
            ("EARLY_IMPULSE_PRO", "FUTURES_OI_PRICE_ASSOCIATION"),
        ):
            view = adapt_for_scanner(candidate, scanner, now_ns=candidate.as_of_ns)
            assert requirement in view.missing
            assert requirement not in view.evidence
    candidate = replace(snapshot, futures_zones=(zone,))
    assert "FUTURES_POSITIONING_ZONE" in adapt_for_scanner(
        candidate, "VPT_X", now_ns=candidate.as_of_ns).evidence

