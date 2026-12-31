from app.scanner.iv_skew_flip.alerts.gradual_iv import IVPoint
from app.scanner.iv_skew_flip.alerts.paired_iv import observe_paired_iv

S = 1_000_000_000

def series(values, *, expiry="2027-01-07", session="2026-12-31", shift=0):
    return [IVPoint((i*60+1+shift)*S, iv, "token", expiry, session)
            for i, iv in enumerate(values)]

def test_paired_gradual_divergence_remains_observation_only():
    ce = series([12,12.05,12.10,12.15])
    pe = series([11,10.99,10.98,10.97])
    r = observe_paired_iv(ce,pe,now_ns=181*S)
    assert r["status"] == "OBSERVED"
    assert r["bullish_relative_iv"]
    assert r["authorization"] == "OBSERVATION_ONLY"

def test_expiry_mismatch_fails_closed():
    r = observe_paired_iv(series([12,12.1,12.2,12.3]),
        series([11,11,11,11],expiry="2027-01-25"),now_ns=181*S)
    assert r["status"] == "PAIR_EXPIRY_OR_SESSION_MISMATCH"

def test_capture_skew_fails_closed():
    r = observe_paired_iv(series([12,12.1,12.2,12.3]),
        series([11,11,11,11],shift=70),now_ns=251*S)
    assert r["status"] == "PAIR_CAPTURE_SKEW"

def test_stale_paired_iv_fails_closed():
    r = observe_paired_iv(series([12,12.1,12.2,12.3]),
        series([11,11,11,11]),now_ns=301*S)
    assert r["status"] == "STALE_PAIRED_IV"

def test_repeated_capture_in_one_leg_fails_closed():
    ce = series([12,12.1,12.2,12.3])
    ce[2] = IVPoint(ce[1].capture_ns,12.2,"token","2027-01-07","2026-12-31")
    r = observe_paired_iv(ce,series([11,11,11,11]),now_ns=181*S)
    assert r["status"] == "INCOMPLETE_PAIRED_HISTORY"

def test_misaligned_start_intervals_cannot_claim_divergence():
    ce = [IVPoint(i*S, 12+i/100, "CE", "2027-01-07", "2026-12-31")
          for i in (1,61,121,181,241)]
    pe = [IVPoint(i*S, 11+i/100, "PE", "2027-01-07", "2026-12-31")
          for i in (61,121,181,241)]
    r = observe_paired_iv(ce, pe, now_ns=241*S)
    assert r["status"] == "PAIR_START_CAPTURE_SKEW"
    assert r["authorization"] == "OBSERVATION_ONLY"

def test_aligned_start_intervals_are_comparable():
    r = observe_paired_iv(series([12,12.1,12.2,12.3]),
                          series([11,11.1,11.2,11.3]), now_ns=181*S)
    assert r["status"] == "OBSERVED"
    assert r["pair_start_capture_skew_ns"] == 0
