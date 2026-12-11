import pytest
from app.scanner.vptx_episode_research import EpisodeGate
from app.scanner.vptx_actual_outcomes import replay_outcomes
from app.scanner.vptx_incident_replay import replay
from tests.test_vptx_live_worker import NOW,row
from benchmarks.benchmark_vptx_incremental import make_frames
import json
from hashlib import sha256

def entry(price,side="BUY"):
    sign=1 if side=="BUY" else -1
    return dict(reference_price=price,direction=side,invalidation_price=price-sign*2,
                entry_limit=price+sign*3,pattern="UNIFIED_REVERSAL",route="SINGLE_PATTERN")

@pytest.mark.parametrize("direction",["BUY","SELL"])
@pytest.mark.parametrize("boundary",["stop","1r"])
def test_overlap_and_boundary_event_never_reopens(direction,boundary):
    sign=1 if direction=="BUY" else -1
    other="SELL" if direction=="BUY" else "BUY"
    g=EpisodeGate()
    assert g.observe("NIFTY",1,NOW,100,entry(100,direction))
    assert g.observe("NIFTY",2,NOW+1,100,entry(100,direction)) is None
    assert g.observe("NIFTY",3,NOW+2,100,entry(100,other)) is None
    price=100+sign*(2 if boundary=="1r" else -2)
    assert g.observe("NIFTY",4,NOW+3,price,entry(price,other)) is None
    assert g.observe("NIFTY",5,NOW+4,price,entry(price,other))
    r=g.report()
    assert r["admitted"]==2 and r["suppressed"]==3
    assert r["same_direction_overlap"]==r["opposite_direction_overlap"]==r["boundary_event"]==1
    assert r["closed_"+boundary]==1 and r["open_at_end"]==1

def test_no_clock_expiry_and_symbols_independent():
    g=EpisodeGate()
    g.observe("NIFTY",1,NOW,100,entry(100))
    g.observe("BANKNIFTY",1,NOW,200,entry(200,"SELL"))
    assert g.observe("NIFTY",2,NOW+3600000,100,entry(100)) is None
    assert g.report()["peak_active_symbols"]==2
    g.reset("NIFTY","ACCEPTED_GAP")
    assert "BANKNIFTY" in g.active
    assert g.observe("NIFTY",3,NOW+3600001,100,entry(100))
    assert g.report()["closed_uncertain"]==1

def test_uncertainty_duplicate_and_clock_regression():
    g=EpisodeGate()
    assert g.observe("NIFTY",1,NOW,100,entry(100))
    assert g.observe("NIFTY",1,NOW,103,entry(103)) is None
    assert g.observe("NIFTY",2,NOW-1,100,entry(100)) is None
    assert g.observe("NIFTY",3,NOW+1,100,entry(100),uncertain="ACCEPTED_GAP") is None
    assert not g.active
    assert g.report()["suppressed"]==3

def test_outcome_replay_reports_episode_partition(tmp_path):
    raw=b"".join(json.dumps(f).encode()+b"\n" for f in make_frames())
    path=tmp_path/"episodes.jsonl"
    path.write_bytes(raw)
    r=replay_outcomes(path,sha256(raw).hexdigest(),"synthetic",research_policy="combined_reversal")
    e=r["structural_episode_study"]
    assert set(e["counts"])=={"BASELINE","COMBINED_REVERSAL"}
    assert not e["production_alert_policy_changed"]
    for p,c in e["counts"].items():
        assert c["event_selected"]==r["unified_arbitration"]["counts"][p].get("selected_entries",0)
        assert c["event_selected"]==c["admitted"]+c["suppressed"]

def test_journal_flat_tape_episode_partition():
    rows=[row(NOW+i*500,64400,symbol="BANKNIFTY") for i in range(45)]
    r=replay(rows,"BANKNIFTY",NOW*1000000,(NOW+30000)*1000000,("baseline","combined_reversal"))
    for p in r["policies"].values():
        e=p["structural_episode_study"]
        assert e["counts"]["admitted"]==0
        assert e["counts"]["event_selected"]==0
