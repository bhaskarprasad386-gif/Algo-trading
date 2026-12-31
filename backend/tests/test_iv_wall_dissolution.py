from app.scanner.iv_skew_flip.alerts.wall_dissolution import WallPoint, observe_wall_dissolution

S = 1_000_000_000

def p(*, oi=1000, oi_ns=1, quote_ns=2, premium=100, token="a", expiry="2027-01-25",
      option_type="CE"):
    return WallPoint(token,expiry,"2026-12-31",option_type,63000,oi,
                     oi_ns*S,quote_ns*S,premium,62990)

def test_unique_oi_drop_and_premium_rise_is_observation_only():
    r = observe_wall_dissolution(p(),p(oi=900,oi_ns=301,quote_ns=302,premium=110),
                                 now_ns=302*S)
    assert r["status"] == "OBSERVED"
    assert r["weakening_hypothesis"] is True
    assert r["candidate_direction"] == "BULLISH"
    assert r["authorization"] == "OBSERVATION_ONLY"

def test_quote_refresh_cannot_fake_oi_change():
    r = observe_wall_dissolution(p(),p(oi=900,oi_ns=1,quote_ns=302,premium=110),
                                 now_ns=302*S)
    assert r["status"] == "OI_NOT_DISTINCT_OR_ADVANCING"

def test_contract_roll_fails_closed():
    r = observe_wall_dissolution(p(),p(oi=900,oi_ns=301,quote_ns=302,
        premium=110,expiry="2027-02-25"),now_ns=302*S)
    assert r["status"] == "CONTRACT_OR_SESSION_SHIFT"

def test_stale_quote_fails_closed():
    r = observe_wall_dissolution(p(),p(oi=900,oi_ns=301,quote_ns=302,premium=110),
                                 now_ns=400*S)
    assert r["status"] == "STALE_QUOTE"

def test_long_oi_gap_fails_closed():
    r = observe_wall_dissolution(p(),p(oi=900,oi_ns=701,quote_ns=702,premium=110),
                                 now_ns=702*S)
    assert r["status"] == "OI_COVERAGE_GAP"

def test_no_premium_confirmation_no_weakening():
    r = observe_wall_dissolution(p(),p(oi=900,oi_ns=301,quote_ns=302,premium=95),
                                 now_ns=302*S)
    assert r["status"] == "OBSERVED"
    assert not r["weakening_hypothesis"]
