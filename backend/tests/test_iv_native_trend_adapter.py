from types import SimpleNamespace
from unittest.mock import patch
from app.scanner.iv_skew_flip.alerts.native_iv_trend_adapter import paired_trend_from_observations

S = 1_000_000_000

def row(side, iv, i, *, strike=63000, expiry="2027-01-25", token=None):
    return SimpleNamespace(option_type=side, strike=strike, expiry=expiry,
        token=token or side, iv_input="BROKER_NATIVE", iv_source="ANGEL_ONE",
        iv_timestamp_ns=(i*60+1)*S, iv=iv)

def test_native_pair_adapter_causal_research_only():
    ce = [row("CE",v,i) for i,v in enumerate((12,12.05,12.1,12.15))]
    pe = [row("PE",v,i) for i,v in enumerate((11,10.99,10.98,10.97))]
    with patch("app.scanner.iv_skew_flip.alerts.native_iv_trend_adapter.valid_native_iv",
               return_value=True):
        r = paired_trend_from_observations(ce,pe,now_ns=181*S,
                                           session="2026-12-31",expiry="2027-01-25",underlying="NIFTY")
    assert r["status"] == "OBSERVED"
    assert r["authorization"] == "OBSERVATION_ONLY"

def test_native_pair_adapter_rejects_cross_strike():
    ce = [row("CE",12,i) for i in range(4)]
    pe = [row("PE",11,i,strike=63100) for i in range(4)]
    r = paired_trend_from_observations(ce,pe,now_ns=181*S,
                                       session="2026-12-31",expiry="2027-01-25",underlying="NIFTY")
    assert r["status"] == "PAIR_STRIKE_MISMATCH"

def test_native_pair_adapter_rejects_untrusted_iv():
    ce = [row("CE",12,i) for i in range(4)]
    pe = [row("PE",11,i) for i in range(4)]
    ce[-1].iv_input = "DERIVED"
    r = paired_trend_from_observations(ce,pe,now_ns=181*S,
                                       session="2026-12-31",expiry="2027-01-25",underlying="NIFTY")
    assert r["status"] == "INVALID_NATIVE_IV_PROVENANCE"

def test_conflicting_same_capture_fails_closed():
    ce = [row("CE",12,i) for i in range(4)]
    ce.append(row("CE",13,3))
    pe = [row("PE",11,i) for i in range(4)]
    with patch("app.scanner.iv_skew_flip.alerts.native_iv_trend_adapter.valid_native_iv",
               return_value=True):
        r = paired_trend_from_observations(ce,pe,now_ns=181*S,
                                           session="2026-12-31",expiry="2027-01-25",underlying="NIFTY")
    assert r["status"] == "INVALID_NATIVE_IV_PROVENANCE"

def test_native_pair_rejects_cross_underlying_even_same_strike():
    ce=[row("CE",12,i) for i in range(4)]
    pe=[row("PE",11,i) for i in range(4)]
    for item in ce:
        item.underlying="NIFTY"
    for item in pe:
        item.underlying="BANKNIFTY"
    result=paired_trend_from_observations(ce,pe,now_ns=181*S,
        session="2026-12-31",expiry="2027-01-25",underlying="NIFTY")
    assert result["status"]=="PAIR_UNDERLYING_MISMATCH"
    assert result["authorization"]=="OBSERVATION_ONLY"

def test_native_pair_rejects_row_identity_conflicting_with_trusted_context():
    ce=[row("CE",12,i) for i in range(4)]
    pe=[row("PE",11,i) for i in range(4)]
    for item in ce:
        item.underlying="NIFTY"
    result=paired_trend_from_observations(ce,pe,now_ns=181*S,
        session="2026-12-31",expiry="2027-01-25",underlying="BANKNIFTY")
    assert result["status"]=="PAIR_UNDERLYING_MISMATCH"

def test_native_pair_requires_trusted_underlying_context():
    ce=[row("CE",12,i) for i in range(4)]
    pe=[row("PE",11,i) for i in range(4)]
    r=paired_trend_from_observations(ce,pe,now_ns=181*S,
        session="2026-12-31",expiry="2027-01-25")
    assert r["status"]=="PAIR_UNDERLYING_MISSING"

def test_native_pair_rejects_invalid_sampler_context():
    ce=[row("CE",12,i) for i in range(4)]
    pe=[row("PE",11,i) for i in range(4)]
    r=paired_trend_from_observations(ce,pe,now_ns=181*S,
        session="2026-12-31",expiry="2027-01-25",underlying="FINNIFTY")
    assert r["status"]=="PAIR_UNDERLYING_MISSING"

def test_native_pair_rejects_ce_pe_token_collision():
    ce=[row("CE",12,i,token="12345") for i in range(4)]
    pe=[row("PE",11,i,token="12345") for i in range(4)]
    r=paired_trend_from_observations(ce,pe,now_ns=181*S,
        session="2026-12-31",expiry="2027-01-25",underlying="NIFTY")
    assert r=={"authorization":"OBSERVATION_ONLY","status":"PAIR_TOKEN_COLLISION"}

def test_native_pair_accepts_distinct_side_tokens():
    ce=[row("CE",v,i,token="12345") for i,v in enumerate((12,12.05,12.1,12.15))]
    pe=[row("PE",v,i,token="67890") for i,v in enumerate((11,10.99,10.98,10.97))]
    with patch("app.scanner.iv_skew_flip.alerts.native_iv_trend_adapter.valid_native_iv",
               return_value=True):
        r=paired_trend_from_observations(ce,pe,now_ns=181*S,
            session="2026-12-31",expiry="2027-01-25",underlying="NIFTY")
    assert r["status"]=="OBSERVED"
