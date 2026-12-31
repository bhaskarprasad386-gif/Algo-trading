from app.scanner.iv_skew_flip.alerts.india_vix_regime import (
    IndiaVIXRegime, VIXPoint, relative_strike_iv_to_vix)

S=1_000_000_000
def p(t, value=13.0, session="2026-12-31", source="BROKER_INDIA_VIX"):
    return VIXPoint(t*S,value,session,source)

def test_causal_5m_and_60m_observation():
    r=IndiaVIXRegime()
    r.observe(p(1),now_ns=S)
    x=r.observe(p(301,13.5),now_ns=301*S)
    assert x["authorization"]=="OBSERVATION_ONLY"
    assert x["directional_confirmation"] is False
    assert x["windows"]["5m"]["status"]=="OBSERVED"
    assert x["windows"]["60m"]["status"]=="WARMING"

def test_stale_rejected_and_history_reset():
    r=IndiaVIXRegime()
    assert r.observe(p(1),now_ns=200*S)["status"]=="STALE_SOURCE"
    assert r.observe(p(301),now_ns=301*S)["windows"]["5m"]["status"]=="WARMING"

def test_session_shift_and_duplicate_fail_closed():
    r=IndiaVIXRegime()
    r.observe(p(1),now_ns=S)
    assert r.observe(p(1),now_ns=S)["status"]=="NON_MONOTONE_CAPTURE"
    assert r.observe(p(2,session="2027-01-01"),now_ns=2*S)["status"]=="OBSERVED"

def test_bad_provenance_rejected():
    r=IndiaVIXRegime()
    assert r.observe(p(1,source="SYNTHETIC"),now_ns=S)["status"]=="INVALID_SOURCE"

def test_relative_iv_never_authorizes():
    r=relative_strike_iv_to_vix(.8,.1)
    assert abs(r["relative_change_pp"]-.7)<1e-9
    assert r["authorization"]=="OBSERVATION_ONLY"

def test_60m_needs_actual_coverage():
    r=IndiaVIXRegime()
    for minute in range(61):
        result=r.observe(p(1+minute*60,13.0+minute*.01),
                         now_ns=(1+minute*60)*S)
    assert result["windows"]["60m"]["status"]=="OBSERVED"
    assert result["windows"]["60m"]["span_seconds"]==3600

def test_30m_not_observed_after_one_minute():
    r=IndiaVIXRegime()
    r.observe(p(1),now_ns=S)
    result=r.observe(p(61,13.1),now_ns=61*S)
    assert result["windows"]["30m"]["status"]=="WARMING"
