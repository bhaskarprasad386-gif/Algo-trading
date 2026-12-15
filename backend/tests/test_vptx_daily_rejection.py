"""Sampled daily context never manufactures an opening gap or an alert."""
import pytest

from app.scanner.vptx_daily_rejection import DailyRejection, LevelTracker


@pytest.mark.parametrize("side",[1,-1])
def test_breach_early_recovery_and_reclaim(side):
    tracker=LevelTracker()
    def step(p):
        return tracker.observe(100+side*p,100,side,1)
    assert step(2)=="INSIDE"
    assert step(-2)=="BREACH_OBSERVED"
    assert step(-5)=="BREACH_EXTENDING"
    assert step(-3)=="EARLY_REJECTION_CANDIDATE"
    assert step(.5)=="RECLAIM_OBSERVED"
    assert step(.6)=="NEAR_RECLAIM"
    assert step(2)=="INSIDE"
    assert step(-2)=="BREACH_OBSERVED"


def view():
    return {"quality":"PREVIOUS_SESSION_SPOT_CONTEXT","previous_session":"2026-12-08",
            "previous_high":25100,"previous_low":24900,"previous_close":25000,
            "previous_range":200}


def row(stamp,price,session="provider:3:0:1"):
    return {"key":"NIFTY","session":session,"canonical_ns":stamp,"timestamp_ns":stamp,
            "sequence":stamp,"price":price}


def test_attach_outside_does_not_fabricate_sweep_or_gap():
    r=DailyRejection()
    v=view()
    a=r.observe("NIFTY",v,row(1,24890))
    assert a["pdl"]=="OUTSIDE_AT_ATTACH"
    assert a["opening_gap"]=="UNKNOWN_NO_OFFICIAL_OPEN"
    assert r.observe("NIFTY",v,row(2,24895))["pdl"]=="OUTSIDE_UNVERIFIED_BREACH"
    assert r.observe("NIFTY",v,row(3,24901))["pdl"]=="RETURN_FROM_UNVERIFIED_BREACH"


def test_prior_close_cross_is_context_not_verified_gap():
    r=DailyRejection()
    v=view()
    r.observe("NIFTY",v,row(1,25010))
    assert r.observe("NIFTY",v,row(2,24990))["previous_close_buy"]=="BREACH_OBSERVED"
    a=r.observe("NIFTY",v,row(3,25002))
    assert a["previous_close_buy"]=="RECLAIM_OBSERVED"
    assert a["opening_gap"]=="UNKNOWN_NO_OFFICIAL_OPEN"


def test_duplicates_delayed_observations_and_gap_reset():
    r=DailyRejection()
    v=view()
    r.observe("NIFTY",v,row(1,24910),generation="g1")
    a=r.observe("NIFTY",v,row(2,24890),generation="g1")
    assert a["pdl"]=="BREACH_OBSERVED"
    assert r.observe("NIFTY",v,row(2,24890),generation="g1")==a
    assert r.observe("NIFTY",v,row(1,24930),generation="g1")==a
    assert r.observe("NIFTY",v,row(3,24895),generation="g1",continuous=False)["quality"]=="UNAVAILABLE"
    assert r.observe("NIFTY",v,row(4,24895),generation="g1")["pdl"]=="OUTSIDE_AT_ATTACH"
    assert r.observe("NIFTY",v,row(5,24903),generation="g1")["pdl"]=="RETURN_FROM_UNVERIFIED_BREACH"


@pytest.mark.parametrize("fence",["generation","session","date"])
def test_new_identity_epoch_never_reuses_old_breach(fence):
    r=DailyRejection()
    v=view()
    r.observe("NIFTY",v,row(1,24910),generation="g1")
    r.observe("NIFTY",v,row(2,24890),generation="g1")
    args={"generation":"g2" if fence=="generation" else "g1"}
    if fence=="date":
        v["previous_session"]="2026-12-09"
    a=r.observe("NIFTY",v,row(3,24895,"provider:3:0:2" if fence=="session" else "provider:3:0:1"),**args)
    assert a["pdl"]=="OUTSIDE_AT_ATTACH"


def test_symbol_state_independent():
    r=DailyRejection()
    v=view()
    r.observe("NIFTY",v,row(1,24910))
    r.observe("NIFTY",v,row(2,24890))
    r.observe("BANKNIFTY",v,row(1,24890))
    r.reset("BANKNIFTY")
    assert r.observe("NIFTY",v,row(3,24901))["pdl"]=="RECLAIM_OBSERVED"
