"""Adaptive flow and long swing are isolated, paired research policies."""
import json
from hashlib import sha256

import pytest

from app.scanner.vptx_adaptive_research import adaptive_micro_count, research_candidates
from app.scanner.vptx_early_entry import early_candidates
from app.scanner.vptx_actual_outcomes import replay_outcomes
from app.scanner.vptx_live_worker import LiveScanner
from benchmarks.benchmark_vptx_incremental import make_frames


def interval(price, buy=0, sell=0, total=None):
    return {"price":price, "bid":price-.05, "ask":price+.05,
            "bid_qty":100, "ask_qty":100, "buy_volume":buy, "sell_volume":sell,
            "volume_delta":buy+sell if total is None else total, "volume_known":True}


@pytest.mark.parametrize("side", [1,-1])
def test_adaptive_window_uses_contiguous_real_volume(side):
    def t(b,s,total=None):
        return interval(25000, b if side==1 else s, s if side==1 else b, total)
    ticks = [t(40,0)]*3 + [t(0,0,10)]*3 + [t(10,0)]
    assert adaptive_micro_count(ticks)==7
    # Quote-only latest tick cannot inherit an older trade.
    assert adaptive_micro_count(ticks[:-1]+[t(0,0)])==4
    # Qualified short flow is not expanded to search for a better direction.
    assert adaptive_micro_count([t(40,0)]*3+[t(0,10)]*4)==4


def test_wider_swing_leaves_other_detectors_exact_and_defaults_unchanged():
    ticks = [interval(25000+i*.2, 10, 0) for i in range(150)]
    base = early_candidates(ticks)
    assert LiveScanner()._entry_candidates(ticks)==base
    alt = research_candidates(ticks,"multiscale_swing")
    assert [c for c in alt if c["pattern"]!="SWING_EXHAUSTION"] == [
        c for c in base if c["pattern"]!="SWING_EXHAUSTION"]
    assert research_candidates(ticks[:90],"multiscale_swing")==early_candidates(ticks[:90])
    with pytest.raises(ValueError):
        research_candidates(ticks,"unknown")


@pytest.mark.parametrize("policy", ["adaptive_flow","multiscale_swing"])
def test_paired_research_replay_is_detached_and_accounts_for_entries(tmp_path, policy):
    raw=b"".join(json.dumps(f).encode()+b"\n" for f in make_frames())
    path=tmp_path/"tape.jsonl"
    path.write_bytes(raw)
    r=replay_outcomes(path,sha256(raw).hexdigest(),"synthetic",research_policy=policy)
    assert r["research_policy"]==policy
    assert r["advanced_entry_enabled"] is False
    assert r["paired_forward_observations"]>0
    assert r["orders_enabled"] is r["external_notifications_sent"] is False
    assert r["production_accuracy_certified"] is False
    assert set(r["entry_comparison_on_verified_frames"])=={
        "same_observation","baseline_only","variant_only"}
    assert "lead" not in r
    assert all(c["policy"] in {"BASELINE",policy.upper()} for c in r["cohorts"])
