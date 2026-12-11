import json
from hashlib import sha256
from app.scanner.vptx_actual_outcomes import ObserverScanner,replay_outcomes
from app.scanner.vptx_incident_replay import replay
from benchmarks.benchmark_vptx_incremental import make_frames
from tests.test_vptx_live_worker import NOW

def test_spot_gap_blocks_spot_route_evidence_without_futures_age_rejection():
    s=ObserverScanner(False,research_policy="combined_reversal")
    frame=make_frames()[0]
    assert s._spot_quality("NIFTY",frame) is None
    s.recovery.gap_lanes.add(("NIFTY","index"))
    assert s._spot_quality("NIFTY",frame)=="ACCEPTED_SPOT_GAP"
    assert s._spot_quality("BANKNIFTY",frame) is None
    s.recovery.gap_lanes.clear()
    assert s._spot_quality("NIFTY",{})=="SPOT_ARRIVALS_UNAVAILABLE"
    s._spot_stats_before={"NIFTY":dict(s.recovery.stats[("NIFTY","index")])}
    s.recovery.stats[("NIFTY","index")]["identity_fenced"]+=1
    assert s._spot_quality("NIFTY",frame)=="UNVERIFIED_SPOT_ARRIVALS"

def test_synthetic_corpus_never_certifies_market_acceptance(tmp_path):
    raw=b"".join(json.dumps(f).encode()+b"\n" for f in make_frames())
    p=tmp_path/"synthetic.jsonl"
    p.write_bytes(raw)
    r=replay_outcomes(p,sha256(raw).hexdigest(),"synthetic",research_policy="combined_reversal")
    a=r["market_acceptance"]
    assert a["status"]=="NOT_CERTIFIED"
    assert "SYNTHETIC_CORPUS" in a["blockers"]
    assert not a["automatic_promotion"]
    assert sum(x["verified"]+x["uncertain"] for x in a["by_symbol"].values())==r["paired_forward_observations"]

def test_empty_incident_not_accepted():
    r=replay([],"BANKNIFTY",NOW*1000000,(NOW+1000)*1000000,("baseline","combined_reversal"))
    assert r["market_acceptance"]["status"]=="NOT_CERTIFIED"
    assert "NO_INCIDENT_ROWS" in r["market_acceptance"]["blockers"]
    assert "NO_EVALUATIONS" in r["market_acceptance"]["blockers"]
