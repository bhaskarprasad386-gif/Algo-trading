"""Optional direct live policy: pure qualification and actual lifecycle wiring."""
import pytest
from app.scanner import vptx_live_advanced as advanced
from app.scanner import vptx_live_worker as worker
from tests.test_vptx_live_worker import NOW, frame, row


def raw(direction="BUY"):
    side=1 if direction=="BUY" else -1
    return {"pattern":"V_REVERSAL","direction":direction,"price":100,
        "unit":1.0,"pivot_margin":.25,"extreme_price":100-side,
        "micro_pivot":100-side*.5,"entry_limit":100+side*2,
        "invalidation_price":100-side*2,"setup_ready":False,
        "control_shift":True,"score":70,"calibration":{"invalidation_buffer":1.0},
        "pattern_geometry_shadow":{"direct_entry_ready":True,
            "pivot":100-side*.5,"invalidation":100-side*2,"entry_limit":100+side*2}}


def qualify(monkeypatch,direction,*,expansion=True,daily=None,continuation=False):
    a=advanced.AdvancedEntry()
    a.candle.memory[direction]={"expansion_seen":expansion}
    monkeypatch.setattr(advanced,"features",lambda *args:{direction:{
        "continuation":continuation,"terminal_flow_coverage":.8,
        "terminal_flow_favorable":True,"quote_pressure_agreement":True}})
    c=raw(direction)
    a.annotate([c],[],[],daily)
    return c


@pytest.mark.parametrize("direction",["BUY","SELL"])
def test_optional_live_entry_without_prior_arm_and_no_repeated_notification(monkeypatch,direction):
    c=qualify(monkeypatch,direction)
    assert c["advanced_entry_reason"]=="EXPANSION_LIQUIDITY"
    for enabled in (False,True):
        s=worker.LiveScanner(advanced_entry=enabled)
        item=s._lifecycle("NIFTY",c,NOW,NOW)
        assert item["status"]==("TRIGGERED" if enabled else "WATCH")
        if enabled:
            assert item["armed_at_ms"] is None
            assert item["entry_at_ms"]==NOW
            assert item["micro_pivot"]==c["advanced_anchor"]["micro_pivot"]
            assert s.notification_sequence==1
            s._lifecycle("NIFTY",c,NOW+1,NOW+1)
            assert s.notification_sequence==1


def test_historical_rejection_alternative_and_adverse_extension_veto(monkeypatch):
    daily={"quality":"PREVIOUS_SESSION_SPOT_CONTEXT",
        "rejection":{"quality":"SAMPLED_SPOT_CONTEXT","pdl":"RECLAIM_OBSERVED"}}
    assert qualify(monkeypatch,"BUY",expansion=False,daily=daily)["advanced_entry_reason"]=="HISTORICAL_REJECTION_LIQUIDITY"
    daily["rejection"]["pdl"]="BREACH_EXTENDING"
    assert "advanced_anchor" not in qualify(monkeypatch,"BUY",daily=daily)
    assert "advanced_anchor" not in qualify(monkeypatch,"BUY",continuation=True)
    assert "advanced_anchor" not in qualify(monkeypatch,"BUY",expansion=False)


def test_direct_lifecycle_does_not_emit_on_revision_or_missing_quote(monkeypatch):
    c=qualify(monkeypatch,"BUY")
    for options in ({"transition":False},{"entry_evidence":False}):
        s=worker.LiveScanner(advanced_entry=True)
        assert s._lifecycle("NIFTY",c,NOW,NOW,**options)["status"]=="WATCH"
        assert s.notification_sequence==0


def test_forward_worker_calls_optional_policy_not_bootstrap_or_revision(monkeypatch):
    # Inject a deterministic policy to isolate the actual worker boundary;
    # qualification itself is tested separately above.
    c=qualify(monkeypatch,"BUY")
    monkeypatch.setattr(worker,"early_candidates",lambda ticks:[raw()])
    calls=[]
    def annotate(self,candidates,*args):
        calls.append(1)
        candidates[0].update(c)
    monkeypatch.setattr(advanced.AdvancedEntry,"annotate",annotate)
    s=worker.LiveScanner(advanced_entry=True)
    f=frame(NOW)
    f["tapes"]["NIFTY"]["future"]=[row(NOW+i*500,25000,volume=1000+i*20) for i in range(30)]
    s.step(f,NOW+15000)
    assert calls==[] and s.notification_sequence==0
    f["tapes"]["NIFTY"]["future"].append(row(NOW+15000,25000,volume=1600))
    f["published_at_ms"] = NOW+15000
    s.step(f,NOW+15000)
    assert calls and s.notification_sequence>=1
    before=len(calls)
    s.step(f,NOW+15001)
    assert len(calls)==before
    s.reset("NIFTY")
    assert "NIFTY" not in s.advanced_context and "NIFTY" not in s.advanced_daily


def test_bootstrap_only_observed_current_session_candles_and_session_reset():
    a=advanced.AdvancedEntry()
    day=1796874300000  # Dec 10 2026, 09:15 IST
    previous=[(100+i,day-86400000+i*60000) for i in range(30)]
    current=[(100+i*.1,day+i*60000) for i in range(30)]
    a.bootstrap(previous+current)
    view=a.snapshot()
    assert view["bootstrap_observations"]==30
    assert view["band_baseline_samples"]==10
    assert view["minimum_completed_candles"]==29
    assert view["status"]=="READY"
    # A source-date boundary clears only optional candle evidence.
    a.observe(200,day+86400000)
    assert a.snapshot()["status"]=="WARMING_UP"
    assert a.snapshot()["band_baseline_samples"]==0
    assert a.snapshot()["episode_directions"]==[]
    assert a.snapshot()["bootstrap_observations"]==0


def test_advanced_blockers_do_not_compute_liquidity_before_geometry_and_memory(monkeypatch):
    a=advanced.AdvancedEntry()
    def unexpected(*args):
        pytest.fail("unnecessary liquidity computation")
    monkeypatch.setattr(advanced,"features",unexpected)
    c=raw()
    other=raw("SELL")
    other["pattern_geometry_shadow"]["direct_entry_ready"]=False
    a.annotate([c,other],[],[])
    assert c["advanced_entry_blocker"]=="CANDLE_WARMUP"
    assert other["advanced_entry_blocker"]=="PATTERN_GEOMETRY_NOT_READY"
    a.bootstrap([(100+i*.1,NOW+i*60000) for i in range(30)])
    a.candle.memory.clear()
    a.annotate([c],[],[])
    assert c["advanced_entry_blocker"]=="RSI_VOLATILITY_EPISODE_ABSENT"
    assert "advanced_anchor" not in c


def test_worker_bootstrap_reports_bounded_seed_without_notifications(monkeypatch):
    monkeypatch.setattr(worker,"early_candidates",lambda ticks:[raw()])
    s=worker.LiveScanner(advanced_entry=True)
    f=frame(NOW)
    f["tapes"]["NIFTY"]["future"]=[row(NOW+i*60000,25000+i*.1,volume=1000+i*20) for i in range(30)]
    out=s.step(f,NOW+30*60000)
    item=next(x for x in out["symbols"] if x["underlying"]=="NIFTY")
    assert item["advanced_context"]["bootstrap_observations"]==30
    assert item["advanced_context"]["status"]=="READY"
    assert item["candidates"][0]["advanced_entry_blocker"]=="BOOTSTRAP_NON_ACTIONABLE"
    assert s.notification_sequence==0


def test_candle_context_survives_short_quiet_gap_and_resets_on_long_gap():
    from app.scanner.vptx_candle_context import CandleContext
    ctx = CandleContext()
    for i in range(30):
        out = ctx.observe(25000 + i * 0.5, (i + 1) * 60_000)
    assert out["ready"] is True

    # 2-minute gap (bucket + 2) should preserve warmup.
    short_gap = ctx.observe(25015.0, 32 * 60_000)
    assert short_gap["ready"] is True

    # >5-minute gap (bucket + 6) should reset warmup.
    long_gap = ctx.observe(25015.0, 38 * 60_000)
    assert long_gap["ready"] is False

