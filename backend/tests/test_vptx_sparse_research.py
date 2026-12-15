import pytest
from app.scanner.vptx_sparse_research import sparse_geometry,sparse_candidates
from app.scanner.vptx_adaptive_geometry import calibrate_geometry
from app.scanner.vptx_early_entry import early_candidates
from app.scanner.vptx_live_worker import LiveScanner

def tape(steps,spread=17.2,side=1,start=63900):
    p=start
    rows=[dict(price=p,bid=p-spread/2,ask=p+spread/2,bid_qty=100,ask_qty=100,
               volume_delta=0,buy_volume=0,sell_volume=0,volume_known=True,price_change=0)]
    for step in steps:
        p+=side*step
        rows.append(dict(rows[-1],price=p,bid=p-spread/2,ask=p+spread/2,price_change=side*step))
    return rows

@pytest.mark.parametrize("side",[1,-1])
@pytest.mark.parametrize("local,spread,status,expected",[
    ([28,-28,28,-28,28]+[0]*24,17.2,"BOUNDED_HIGH",4.8),
    ([.2,-.2,.2,-.2,.2]+[0]*24,34.7,"BOUNDED_LOW",1.2)])
def test_snapshot_inspired_sparse_noise_bounds(side,local,spread,status,expected):
    prior=tape([1.2,-1.2]*29+[1.2],spread,side)
    slow=tape(local,spread,side)
    base=calibrate_geometry(slow,slow[-1]["price"])
    out=sparse_geometry(slow,slow[-1]["price"],prior)
    assert out["sparse_research"]["status"]==status
    assert out["unit"]==pytest.approx(expected)
    assert out["typical_spread"]==base["typical_spread"]
    assert out["movement_intervals"]==base["movement_intervals"]==5
    assert out["pivot_margin"]/out["unit"]==pytest.approx(base["pivot_margin"]/base["unit"])

@pytest.mark.parametrize("local,prior,reason",[
    ([1]*29,[1]*59,"LOCAL_EVIDENCE_SUFFICIENT"),
    ([0]*29,[0]*59,"REFERENCE_INSUFFICIENT"),
    ([28]+[0]*28,[1]*10,"REFERENCE_INSUFFICIENT")])
def test_conservative_fallback(local,prior,reason):
    slow=tape(local)
    out=sparse_geometry(slow,slow[-1]["price"],tape(prior))
    assert out.pop("sparse_research")["status"]==reason
    assert out==calibrate_geometry(slow,slow[-1]["price"])

def test_disjoint_reference_excludes_fast_window_and_live_default_unchanged():
    ticks=tape([1.2,-1.2]*30+[28,-28,28,-28,28]+[0]*31)
    prefix=ticks[-97:]
    rows=sparse_candidates(prefix)
    moved=[dict(x) for x in prefix]
    moved[-1]["price"]+=2
    other=sparse_candidates(moved)
    for a,b in zip(rows,other):
        assert a["calibration"]["sparse_research"]==b["calibration"]["sparse_research"]
        assert not a["setup_ready"]  # quiet volume cannot manufacture absorption
        assert not a["order_routing_enabled"]
    assert LiveScanner()._entry_candidates(prefix)==early_candidates(prefix)


def test_sparse_paired_replay_remains_detached(tmp_path):
    import json
    from hashlib import sha256
    from benchmarks.benchmark_vptx_incremental import make_frames
    from app.scanner.vptx_actual_outcomes import replay_outcomes
    raw=b"".join(json.dumps(f).encode()+b"\n" for f in make_frames())
    path=tmp_path/"sparse.jsonl"
    path.write_bytes(raw)
    r=replay_outcomes(path,sha256(raw).hexdigest(),"synthetic",research_policy="sparse_calibration")
    assert r["research_policy"]=="sparse_calibration"
    assert r["paired_forward_observations"]>0
    assert not r["advanced_entry_enabled"]
    assert not r["external_notifications_sent"] and not r["orders_enabled"]
    assert r["market_acceptance"]["status"]=="NOT_CERTIFIED"
