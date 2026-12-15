import pytest
from app.backtesting.early_impulse_quality import QualityAudit,NS

def signal(entry=100,direction="BUY"):
    s=1 if direction=="BUY" else -1
    return dict(entry=entry,invalidation=entry-s*5,target_1=entry+s*10,direction=direction)

def test_independent_opportunities_and_first_touch():
    a=QualityAudit(20)
    a.spot(NS,100)
    a.admit(signal(),2*NS)
    a.spot(3*NS,110)
    a.spot(4*NS,120)
    a.spot(5*NS,100)
    a.boundary()
    r=a.report()
    assert r["counts"]["target_first"]==1
    assert r["counts"]["opportunities"]==2
    assert r["counts"]["covered_opportunities"]==1
    assert r["counts"]["missed_opportunities"]==1
    assert r["mean_covered_lead_seconds"]==2
    assert r["opportunity_coverage"]==.5

def test_stop_first_and_late_signal_does_not_cover():
    a=QualityAudit(20)
    a.spot(NS,100)
    a.admit(signal(115),2*NS)
    a.spot(3*NS,109)
    a.spot(4*NS,120)
    r=a.report()
    assert r["counts"]["stop_first"]==1
    assert r["counts"]["missed_opportunities"]==1
    assert r["resolved_first_touch_rate"]==0

def test_boundaries_censor_pending_not_win_or_loss():
    a=QualityAudit(20,10)
    a.spot(NS,100)
    a.admit(signal(),2*NS)
    a.boundary()
    a.spot(3*NS,140)
    a.admit(signal(140),4*NS)
    a.spot(20*NS,150)
    r=a.report()
    assert r["counts"]["path_censored"]==1
    assert r["counts"]["path_horizon_unresolved"]==1
    assert r["counts"]["opportunities"]==0
    assert r["resolved_first_touch_rate"] is None

def test_single_blocker_and_no_coverage_is_not_success():
    a=QualityAudit(20)
    a.evaluate({"confirmation_gates":{"volume":False,"oi":True}})
    a.evaluate({"confirmation_gates":{"volume":False,"oi":False}})
    r=a.report()
    assert r["failed_gate_counts"]=={"volume":2,"oi":1}
    assert r["sole_failed_gate_counts"]=={"volume":1}
    assert r["opportunity_coverage"] is None
    with pytest.raises(ValueError):
        QualityAudit(0)


@pytest.mark.parametrize("lead,bucket",[(5,"lead_under_10s"),(10,"lead_10_to_60s"),
                                         (60,"lead_10_to_60s"),(61,"lead_over_60s")])
def test_covered_lead_buckets_are_exclusive_and_not_live_gates(lead,bucket):
    audit=QualityAudit(20,180)
    audit.spot(NS,100)
    audit.admit(signal(),2*NS)
    audit.spot((2+lead)*NS,120)
    r=audit.report()
    counts=r["counts"]
    assert counts["covered_opportunities"]==1 and counts[bucket]==1
    assert sum(counts[k] for k in ("lead_under_10s","lead_10_to_60s","lead_over_60s"))==1
    assert r["mean_covered_lead_seconds"]==lead
    assert "not true onset" in r["timing_reference"]
