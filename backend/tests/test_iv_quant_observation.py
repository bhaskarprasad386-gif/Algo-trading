"""Synthetic live-observation tests; no market orders, archives, replay or backtest."""
from dataclasses import replace
from datetime import datetime
import json
import math
from zoneinfo import ZoneInfo

import pytest

from app.scanner.iv_skew_flip.alerts.oi_memory import OISessionMemory
from app.scanner.iv_skew_flip.alerts.oi_memory_lane import OIQuoteObservation
from app.scanner.iv_skew_flip.alerts.quant_observation import QuantObservation, book_observation, NS

IST = ZoneInfo("Asia/Kolkata")
DAY = "2026-12-21"
START = int(datetime(2026,12,21,9,15,tzinfo=IST).timestamp())*NS
WINDOW = (DAY, START, START+375*60*NS)


def row(seconds, *, oi=100000, volume=1000, bid=100., ask=102., bid_qty=900., ask_qty=100.,
        ltp=101., token="ce", strike=26000., expiry="2026-12-29"):
    stamp = START+seconds*NS
    return OIQuoteObservation(token, "NIFTY", expiry, strike, "CE", stamp, oi, stamp,
                              bid, ask, bid_qty, ask_qty, ltp, volume, True, True)


def observe(quant, quote, *, memory=None, now=None, gap=False):
    now = quote.source_timestamp_ns if now is None else now
    oi = (memory.observe("NIFTY", [quote], window=WINDOW, now_ns=now)
          if memory is not None else {"status":"OBSERVING", "contracts":[]})
    result = quant.observe("NIFTY", [quote], oi, window=WINDOW, now_ns=now, gap=gap)
    assert result["authorization"] == "OBSERVATION_ONLY"
    json.dumps(result, allow_nan=False)
    return result["contracts"][0]


def test_microprice_and_obi_formula_correct_and_independent_of_iv_mark():
    result = book_observation(100,102,900,100)
    assert result["status"] == "VALID"
    assert result["midpoint"] == 101
    assert result["microprice"] == pytest.approx(101.8)
    assert result["obi"] == pytest.approx(.8)
    symmetric = book_observation(100,102,100,900)
    assert symmetric["microprice"] == pytest.approx(100.2)
    assert symmetric["obi"] == pytest.approx(-.8)
    balanced = book_observation(100,102,1e300,1e300)
    assert balanced["microprice"] == 101
    assert balanced["obi"] == 0


@pytest.mark.parametrize("args", [(None,102,10,10),(102,100,10,10),(100,100,10,10),
                                   (100,102,None,10),(100,102,0,10),(100,102,True,10),
                                   (100,102,math.nan,10),(10,20,10,10)])
def test_invalid_or_wide_depth_never_fabricates_pressure(args):
    result = book_observation(*args)
    assert result["status"] != "VALID"
    assert result["obi"] is None
    assert result["microprice"] is None


def test_pressure_uses_distinct_source_clock_and_time_weighted_depth():
    quant = QuantObservation()
    observe(quant,row(0,bid_qty=900,ask_qty=100))
    observe(quant,row(3,bid_qty=200,ask_qty=800))
    repeated = observe(quant,row(3,bid_qty=200,ask_qty=800))
    assert repeated["microstructure"]["status"] == "REPEATED_QUOTE"
    result = observe(quant,row(5,bid_qty=500,ask_qty=500))["microstructure"]
    five = result["pressure"]["5s"]
    assert five["status"] == "OBSERVED"
    # +0.8 held for 3s, -0.6 held for 2s. Last quote is current,
    # not another 5 seconds of assumed pressure.
    assert five["time_weighted_obi"] == pytest.approx(.24)
    assert five["positive_pressure_fraction"] == pytest.approx(.6)
    assert five["negative_pressure_fraction"] == pytest.approx(.4)
    assert five["distinct_quotes"] == 3
    assert result["pressure"]["15s"]["status"] == "INSUFFICIENT_DISTINCT_DEPTH_COVERAGE"


def test_conflict_stale_and_out_of_order_cannot_manufacture_book_pressure():
    quant = QuantObservation()
    observe(quant,row(0))
    observe(quant,row(3))
    conflict = observe(quant,row(3,bid_qty=200))["microstructure"]
    assert conflict["status"] == "CONFLICTING_TIMESTAMP"
    assert conflict["book"] is None
    newer = observe(quant,row(5))["microstructure"]
    assert newer["pressure"]["5s"]["status"] == "INSUFFICIENT_DISTINCT_DEPTH_COVERAGE"
    old = observe(quant,row(4),now=START+5*NS)["microstructure"]
    assert old["status"] == "OUT_OF_ORDER"
    assert old["book"] is None
    stale = observe(quant,row(5),now=START+11*NS)["microstructure"]
    assert stale["status"] == "STALE_QUOTE"
    assert stale["book"] is None


def test_observed_volume_and_premium_proxy_not_official_inr_turnover():
    quant = QuantObservation()
    observe(quant,row(0,volume=100,ltp=100))
    observe(quant,row(3,volume=110,ltp=100))
    observe(quant,row(6,volume=130,ltp=101))
    result = observe(quant,row(10,volume=140,ltp=102))["microstructure"]["volume_activity_10s"]
    assert result["observed_volume_change"] == 40
    assert result["elapsed_seconds"] == 10
    assert result["observed_volume_rate_per_second"] == 4
    assert result["premium_activity_proxy"] == 4040
    assert result["turnover_inr"] is None
    assert result["volume_units"] == "PROVIDER_UNVERIFIED"


@pytest.mark.parametrize("middle", [None,90])
def test_missing_volume_or_counter_reset_does_not_create_activity(middle):
    quant = QuantObservation()
    observe(quant,row(0,volume=100))
    observe(quant,row(5,volume=middle))
    result = observe(quant,row(10,volume=200))["microstructure"]["volume_activity_10s"]
    assert result["status"] == "INSUFFICIENT_MONOTONE_VOLUME_COVERAGE"
    assert result["turnover_inr"] is None


def test_missing_premium_does_not_zero_fill_turnover_proxy():
    quant = QuantObservation()
    observe(quant,row(0,volume=100))
    observe(quant,row(5,volume=150,ltp=None))
    result = observe(quant,row(10,volume=200))["microstructure"]["volume_activity_10s"]
    assert result["observed_volume_change"] == 100
    assert result["premium_activity_proxy"] is None


def test_unobserved_gap_is_not_zero_volume_or_persistent_pressure():
    quant = QuantObservation()
    observe(quant,row(0,volume=100))
    result = observe(quant,row(10,volume=120))["microstructure"]
    assert result["volume_activity_10s"]["status"] == "INSUFFICIENT_MONOTONE_VOLUME_COVERAGE"
    assert result["pressure"]["5s"]["status"] == "INSUFFICIENT_DISTINCT_DEPTH_COVERAGE"


def test_causal_activity_reference_uses_disjoint_prior_intervals_excludes_candidate():
    quant = QuantObservation()
    value = 1000
    for second in range(0,131,5):
        if second:
            value += (50 if second <= 120 else 250)
        result = observe(quant,row(second,volume=value,ltp=100))
    activity = result["microstructure"]["volume_activity_10s"]
    assert activity["reference_count"] == 12
    assert activity["observed_volume_rate_per_second"] == 50
    assert activity["reference_rate_p90"] == 10
    assert activity["reference_proxy_rate_p90"] == 1000
    assert activity["volume_rate_ratio"] == 5
    assert activity["reference_interval_end_ns"] <= activity["baseline_source_ns"]
    assert activity["reference_status"] == "ABOVE_BOTH_RESEARCH_FLOORS"


def test_illiquid_zero_volume_reference_never_creates_infinite_volume_ratio():
    quant = QuantObservation()
    for second in range(0,131,5):
        volume = 100 if second <= 120 else 100+second-120
        result = observe(quant,row(second,volume=volume))
    activity = result["microstructure"]["volume_activity_10s"]
    assert activity["reference_count"] == 12
    assert activity["volume_rate_ratio"] is None
    assert activity["reference_status"] == "INSUFFICIENT_NONZERO_REFERENCE"


def test_oi_magnitude_reference_requires_both_absolute_relative_and_prior_windows():
    quant, memory = QuantObservation(), OISessionMemory()
    oi = 100000
    for minute in range(36):
        if minute:
            oi += 100 if minute <= 30 else 10000
        item = observe(quant,row(minute*60,oi=oi),memory=memory)
    magnitude = item["oi_magnitude_5m"]
    assert magnitude["reference_count"] == 6
    assert magnitude["direction"] == "BUILDUP"
    assert magnitude["observed_absolute_rate"] == 10000
    assert magnitude["reference_absolute_rate_p90"] == 100
    assert magnitude["observed_relative_rate_pct_per_minute"] > magnitude["reference_relative_rate_p90"]
    assert magnitude["status"] == "ABOVE_BOTH_RESEARCH_FLOORS"
    assert magnitude["reference_interval_end_ns"] <= START+30*60*NS


def test_tiny_buildup_not_qualified_by_prior_real_magnitude_and_gap_resets_research():
    quant, memory = QuantObservation(), OISessionMemory()
    oi = 100000
    for minute in range(36):
        if minute:
            oi += 10000 if minute <= 30 else 1
        item = observe(quant,row(minute*60,oi=oi),memory=memory)
    magnitude = item["oi_magnitude_5m"]
    assert magnitude["observed_absolute_rate"] == 1
    assert magnitude["status"] == "WITHIN_RESEARCH_REFERENCE"
    after_gap = observe(quant,row(36*60,oi=oi+100000),memory=memory,gap=True)
    assert after_gap["oi_magnitude_5m"]["status"] == "INSUFFICIENT_OBSERVED_OI"
    assert after_gap["microstructure"]["pressure"]["30s"]["status"] == "INSUFFICIENT_DISTINCT_DEPTH_COVERAGE"


def test_microstructure_available_without_oi_and_renewed_expiry_warms():
    quant = QuantObservation()
    for second in (0,5,10):
        item = observe(quant,row(second,oi=None))
    assert item["microstructure"]["book"]["status"] == "VALID"
    assert item["microstructure"]["pressure"]["5s"]["status"] == "OBSERVED"
    assert item["oi_magnitude_5m"]["status"] == "OI_UNAVAILABLE"
    new = observe(quant,row(11,oi=None,expiry="2027-01-05"))
    assert new["microstructure"]["pressure"]["5s"]["status"] == "INSUFFICIENT_DISTINCT_DEPTH_COVERAGE"


def test_ce_pe_and_banknifty_are_independent_and_ambiguous_roster_rejected():
    quant = QuantObservation()
    ce = row(0, bid_qty=900,ask_qty=100)
    pe = replace(ce,token="pe",option_type="PE",bid_qty=100,ask_qty=900)
    result = quant.observe("NIFTY",[ce,pe],{},window=WINDOW,now_ns=START)
    assert result["summary"]["CE"]["valid_books"] == 1
    assert result["summary"]["PE"]["valid_books"] == 1
    bank = replace(ce,underlying="BANKNIFTY",strike=60000.)
    bank_result = quant.observe("BANKNIFTY",[bank],{},window=WINDOW,now_ns=START)
    assert bank_result["observed_contracts"] == 1
    bad = quant.observe("NIFTY",[ce,ce],{},window=WINDOW,now_ns=START)
    assert bad["status"] == "INVALID_OR_AMBIGUOUS_ROSTER"


def test_partial_invalid_quote_isolated_without_suppressing_other_valid_leg():
    quant = QuantObservation()
    current = row(0)
    stale = replace(current,token="stale",strike=26050,source_timestamp_ns=START-NS)
    result = quant.observe("NIFTY",[current,stale],{},window=WINDOW,now_ns=START)
    assert result["status"] == "PARTIAL_OBSERVATION"
    assert result["rejected_quotes"] == 1
    assert result["contracts"][0]["microstructure"]["book"]["status"] == "VALID"


def test_atm_straddle_normalizes_completed_spot_range_without_signal_authority():
    from app.scanner.iv_skew_flip.alerts.quant_observation import atm_premium_scale
    from app.scanner.iv_skew_flip.alerts.models import SpotBar
    from types import SimpleNamespace
    now = START+15*60*NS
    ce = SimpleNamespace(token="ce",underlying="NIFTY",expiry="2026-12-29",option_type="CE",
                         strike=26000.,source_timestamp_ns=now,bid=99.,ask=101.)
    pe = SimpleNamespace(**{**vars(ce),"token":"pe","option_type":"PE","bid":49.,"ask":51.})
    bars = [SpotBar(START+i*60*NS,26000.,26020.,25990.,26005.) for i in range(15)]
    inputs = dict(pair=(ce,pe),bars=bars,spot=26005.,spot_timestamp_ns=now,
                  strike_step=50.,expiry=ce.expiry,underlying="NIFTY",window=WINDOW,
                  now_ns=now,fixed_limit_points=55.)
    result = atm_premium_scale(**inputs)
    assert result["status"] == "OBSERVED_PREMIUM_NORMALIZED_RANGE"
    assert result["authorization"] == "OBSERVATION_ONLY"
    assert result["atm_straddle_points"] == 150
    assert result["range_to_straddle_pct"] == 20
    assert result["fixed_range_limit_to_straddle_pct"] == pytest.approx(55/150*100)
    assert not result["vix_subscription_added"]
    missing = atm_premium_scale(**{**inputs,"pair":(ce,None)})
    assert missing["status"] == "MISSING_EXACT_ATM_PAIR"
    assert atm_premium_scale(**{**inputs,"spot":26030.})["status"] == "MISSING_EXACT_ATM_PAIR"
    stale = SimpleNamespace(**{**vars(pe),"source_timestamp_ns":now-6*NS})
    assert atm_premium_scale(**{**inputs,"pair":(ce,stale)})["status"] == "STALE_ATM_PAIR"
    assert atm_premium_scale(**{**inputs,"bars":bars[:-1]})["status"] == "WARMING_COMPLETED_SPOT_RANGE"


def test_unverified_input_cannot_fabricate_order_book_or_day_volume():
    quant = QuantObservation()
    for seconds in range(11):
        result = observe(quant, replace(row(seconds, volume=1000+seconds*10),
                         depth_same_level_verified=False, day_volume_counter_verified=False))
    micro = result["microstructure"]
    assert micro["book"]["status"] == "UNVERIFIED_SAME_LEVEL_DEPTH"
    assert micro["book"]["microprice"] is None
    assert micro["volume_activity_10s"]["status"] == "INSUFFICIENT_MONOTONE_VOLUME_COVERAGE"
