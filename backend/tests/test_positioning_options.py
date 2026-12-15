"""Optional IV context acceptance; no actual broker or external network."""
from copy import deepcopy
from types import SimpleNamespace
from threading import Lock

import pytest

from app.scanner.short_covering_long_unwinding.option_context import (
    OptionContext, OptionChain, Series, apply_option_confirmation, SERIES_CAPACITY, CONTEXT_CAPACITY)
from app.scanner.short_covering_long_unwinding.option_projection import (
    OptionProjectionPublisher, OPTION_SOURCE, STREAMS, compact_chain, OPTION_MAX_BYTES)
from app.scanner.short_covering_long_unwinding.live_worker import PositioningScanner, Runtime
from app.scanner.vptx_live_mailbox import read_snapshot, write_snapshot, MAX_FEED_BYTES
from tests.test_positioning_live import BASE, frame, append, index, row


def option_chain(symbol,tick,*,atm=None,expiry=None,iv_source="ANGEL_ONE"):
    _,kind,count=STREAMS[symbol]
    step=50 if symbol=="NIFTY" else 100
    atm=atm if atm is not None else 26000 if symbol=="NIFTY" else 60000
    expiry=expiry or ("2026-12-08" if symbol=="NIFTY" else "2026-12-29")
    radius=(count//2-1)//2
    ts=BASE+tick*1_000_000_000
    contracts=[]
    samples=[]
    for i in range(-radius,radius+1):
        strike=atm+i*step
        for side in ("CE","PE"):
            token=f"{symbol}:{expiry}:{strike}:{side}"
            contracts.append({"token":token,"strike":strike,"side":side})
            positive=side=="CE"
            samples.append({"token":token,"source_timestamp_ns":ts,"oi_timestamp_ns":ts,
                            "iv_timestamp_ns":ts,"oi":1000+(20 if positive else -10)*tick,
                            "iv":15.+(.1 if positive else -.05)*tick,
                            "iv_source":iv_source,"mark":100.+(2 if positive else -1)*tick,
                            "ltp":100.+(2 if positive else -1)*tick,"volume":1000+100*tick})
    return {"status":"CAPTURED","expiry":expiry,"expiry_type":kind,"atm":atm,"strike_step":step,
            "contracts":contracts,"samples":samples}


def option_frame(tick=0,generation="instance:1"):
    return {"version":1,"source":OPTION_SOURCE,"generation":generation,
            "published_at_ns":BASE+tick*1_000_000_000,
            "chains":{s:option_chain(s,tick) for s in STREAMS}}


def test_both_exact_chain_scopes_and_separate_source_changes():
    c=OptionContext()
    assert c.ingest(option_frame(0),"instance:1")
    assert c.chains["NIFTY"].status=="WARMING_UP"
    assert c.ingest(option_frame(1),"instance:1")
    for symbol,pairs in (("NIFTY",13),("BANKNIFTY",11)):
        chain=c.chains[symbol]
        context=chain.asof(BASE+9_000_000_000,"2026-12-07")
        assert chain.status=="CALCULATED"
        assert context["expected_pairs"]==context["premium_pairs"]==context["iv_pairs"]==context["oi_pairs"]==pairs
        assert context["ce_oi_delta"]==20*pairs
        assert context["pe_oi_delta"]==-10*pairs
        assert context["ce_oi_velocity"]==20*pairs and context["pe_oi_velocity"]==-10*pairs
        assert context["ce_volume_delta"]==100*pairs
        assert context["bullish_support"]>0 and context["bearish_support"]==0
        assert abs(context["ce_centroid_shift"])<1e-6
    assert c.chains["NIFTY"].asof(BASE+1,"2026-12-07")["premium_pairs"]==0


def test_no_freshness_or_wall_age_gate_and_unchanged_metric_identity_dedup():
    c=OptionContext()
    f=option_frame(0)
    c.ingest(f,"instance:1")
    late=option_frame(1)
    late["published_at_ns"]+=7*3600*10**9
    c.ingest(late,"instance:1")
    chain=c.chains["NIFTY"]
    evidence=chain.asof(BASE+7*3600*10**9,"2026-12-07")
    assert evidence["premium_pairs"]==13 and evidence["ce_oi_delta"]==260
    calls=chain.calculations
    repeat=deepcopy(late)
    repeat["published_at_ns"]+=10**9
    assert not c.ingest(repeat,"instance:1") and chain.calculations==calls
    assert chain.asof(BASE+8*3600*10**9,"2026-12-07")==evidence


def test_oi_anchor_survives_repeated_oi_prints_and_late_observation():
    series=Series(compress=True)
    for i in range(900):
        series.insert(BASE+i*10**9,1000)
    series.insert(BASE+900*10**9,1100)
    for i in range(901,1800):
        series.insert(BASE+i*10**9,1100)
    series.insert(BASE+500*10**9,1000)
    evidence=series.change()
    assert evidence["delta"]==100 and evidence["velocity"]==pytest.approx(100/900)
    assert len(series.rows)<=SERIES_CAPACITY
    assert evidence["source_ns"]==BASE+900*10**9


def test_native_iv_only_and_volume_reset_not_imputed():
    c=OptionContext();c.ingest(option_frame(0),"instance:1")
    f=option_frame(1)
    for r in f["chains"]["NIFTY"]["samples"]:
        r["iv_source"]="MODEL"
        r["volume"]=1
    c.ingest(f,"instance:1")
    evidence=c.chains["NIFTY"].asof(BASE+10**10,"2026-12-07")
    assert evidence["premium_pairs"]==13
    assert evidence["iv_pairs"]==0 and evidence["iv_tilt"] is None
    assert evidence["volume_pairs"]==0 and evidence["ce_volume_delta"] is None


def test_atm_rotation_retains_only_match_and_expiry_rotation_resets():
    c=OptionContext();c.ingest(option_frame(0),"instance:1");c.ingest(option_frame(1),"instance:1")
    f=option_frame(2)
    f["chains"]["NIFTY"]=option_chain("NIFTY",2,atm=26050)
    c.ingest(f,"instance:1")
    chain=c.chains["NIFTY"]
    evidence=chain.asof(BASE+10**10,"2026-12-07")
    assert evidence["premium_pairs"]==12 and evidence["expected_pairs"]==13
    assert len(chain.contracts)<=26
    f=option_frame(3)
    f["chains"]["NIFTY"]=option_chain("NIFTY",3,expiry="2026-12-15")
    c.ingest(f,"instance:1")
    evidence=chain.asof(BASE+10**10,"2026-12-07")
    assert evidence["premium_pairs"]==0 and evidence["ce_oi_delta"] is None
    assert c.chains["BANKNIFTY"].status=="CALCULATED"


@pytest.mark.parametrize("mutation",[
    lambda c:c["contracts"].pop(),
    lambda c:c["contracts"][0].update(side="PE"),
    lambda c:c.update(expiry_type="MONTHLY"),
    lambda c:c["samples"][0].update(token="foreign"),
    lambda c:c["contracts"][0].update(side=[]),
])
def test_bad_nifty_roster_quarantines_only_nifty(mutation):
    c=OptionContext()
    f=option_frame(0);mutation(f["chains"]["NIFTY"])
    c.ingest(f,"instance:1")
    assert c.chains["NIFTY"].status=="INVALID_ROSTER"
    assert c.chains["BANKNIFTY"].status=="WARMING_UP"


def test_generation_and_session_fence_old_options():
    c=OptionContext();c.ingest(option_frame(0),"instance:1");c.ingest(option_frame(1),"instance:1")
    assert c.chains["NIFTY"].asof(BASE+10**10,"2026-12-08") is None
    assert c.ingest(option_frame(2),"instance:2")
    assert c.input_status=="INVALID_PROJECTION"
    assert c.chains["NIFTY"].asof(BASE+10**10,"2026-12-07") is None


def test_busy_provenance_disables_boost_without_discarding_last_known_context():
    c=OptionContext();c.ingest(option_frame(0),"instance:1");c.ingest(option_frame(1),"instance:1")
    f=option_frame(2);f["chains"]["NIFTY"]={"status":"BUSY"}
    c.ingest(f,"instance:1")
    assert c.chains["NIFTY"].status=="BUSY_IDENTITY_UNVERIFIED"
    assert c.chains["NIFTY"].contexts
    assert c.chains["NIFTY"].asof(BASE+10**10,"2026-12-07") is None
    assert c.chains["BANKNIFTY"].status=="CALCULATED"


def test_options_are_bounded_confirmation_not_independent_signal():
    scores={1:{"score":20.,"supporting_groups":3,"coverage":.8},-1:{"score":49.,"supporting_groups":2,"coverage":.8}}
    apply_option_confirmation(scores,{"bullish_support":1.,"bearish_support":1.})
    assert scores[1]["score"]==20.
    assert scores[-1]["score"]==57.
    assert scores[-1]["coverage"]==.8 and scores[-1]["supporting_groups"]==2


def test_option_only_reprojection_never_emits_alert_and_futures_remain_independent():
    scanner=PositioningScanner();f=frame()
    baseline=index(scanner.step(f,option_frame=option_frame(0)))
    out=index(scanner.step(f,changed=False,option_frame=option_frame(1)))
    assert out["recent_alerts"]==baseline["recent_alerts"]==[]
    assert out["options_context"]["premium_pairs"]==13
    calls=out["evaluations"]
    out=index(scanner.step(f,changed=False,option_frame=option_frame(1)))
    assert out["evaluations"]==calls
    # Missing option frame cannot block any new accepted futures calculation.
    append(f,row(48,26042,oi=1010))
    result=index(scanner.step(f,option_frame=None))
    assert result["status"]=="CALCULATED" and result["features"]["price"]==26042
    assert result["options_context"] is None


def test_future_options_not_used_before_source_frontier():
    scanner=PositioningScanner();f=frame()
    scanner.step(f,option_frame=option_frame(0))
    new=option_frame(1)
    for chain in new["chains"].values():
        for r in chain["samples"]:
            for k in ("source_timestamp_ns","oi_timestamp_ns","iv_timestamp_ns"):
                r[k]=BASE+60*10**9
    out=index(scanner.step(f,changed=False,option_frame=new))
    assert out["options_context"]["premium_pairs"]==0
    append(f,row(601,26044))
    out=index(scanner.step(f,option_frame=new))
    assert out["options_context"]["premium_pairs"]==13


def test_context_bound_and_token_bound_under_many_frames():
    c=OptionContext()
    for i in range(35):
        f=option_frame(i)
        # Keep prices and vols finite and positive.
        c.ingest(f,"instance:1")
    for chain in c.chains.values():
        assert len(chain.contexts)<=CONTEXT_CAPACITY
        assert len(chain.contracts)<=STREAMS[chain.symbol][2]
        assert all(len(contract.iv.rows)<=SERIES_CAPACITY for contract in chain.contracts.values())


def test_publisher_compacts_only_existing_native_samples_and_generation(tmp_path):
    def realistic(symbol):
        chain=option_chain(symbol,0)
        contracts=tuple(SimpleNamespace(token=r["token"],strike=r["strike"],option_type=r["side"]) for r in chain["contracts"])
        universe=SimpleNamespace(underlying=symbol,expiry_type=chain["expiry_type"],expiry=chain["expiry"],
                                 atm_strike=chain["atm"],strike_step=chain["strike_step"],contracts=contracts)
        samples=[]
        for sample,contract in zip(chain["samples"],contracts):
            samples.append(SimpleNamespace(**sample,underlying=symbol,expiry=chain["expiry"],
                                           strike=contract.strike,option_type=contract.option_type))
        return {"status":"CAPTURED","universe":universe,"attachment":1,"samples":tuple(samples)}
    views={STREAMS[s][0]:realistic(s) for s in STREAMS}
    runtime=SimpleNamespace(positioning_projection_refs=lambda gen: views if gen=="1" else {})
    dest=tmp_path/"options.json"
    p=OptionProjectionPublisher(lambda:runtime,lambda:"instance:1",dest)
    assert p.publish_once()
    f=read_snapshot(dest,max_bytes=OPTION_MAX_BYTES)
    assert f["source"]==OPTION_SOURCE and f["generation"]=="instance:1"
    assert len(f["chains"]["NIFTY"]["contracts"])==26
    assert len(f["chains"]["BANKNIFTY"]["contracts"])==22
    assert all("symbol" not in r for r in f["chains"]["NIFTY"]["samples"])
    p.stop()
    assert not p.publish_once()


def test_runtime_optional_file_corruption_does_not_fail_futures(tmp_path):
    feed=tmp_path/"feed.json";option=tmp_path/"options.json";result=tmp_path/"result.json"
    f=frame();write_snapshot(feed,f,max_bytes=MAX_FEED_BYTES)
    option.write_text("{bad")
    runtime=Runtime(feed,result,option)
    assert runtime.cycle()
    out=read_snapshot(result)
    assert index(out)["status"]=="CALCULATED"
    assert out["performance"]["input_faults"]==0
    assert out["performance"]["option_read_faults"]==1
    write_snapshot(option,option_frame(0),max_bytes=OPTION_MAX_BYTES)
    assert runtime.cycle()
    assert index(read_snapshot(result))["options_status"]=="WARMING_UP"


def test_explicitly_missing_samples_do_not_inflate_current_coverage():
    c=OptionContext();c.ingest(option_frame(0),"instance:1");c.ingest(option_frame(1),"instance:1")
    f=option_frame(2);f["chains"]["NIFTY"]["samples"]=[]
    c.ingest(f,"instance:1")
    assert c.chains["NIFTY"].status=="WAITING_FOR_OBSERVATIONS"
    assert c.chains["NIFTY"].asof(BASE+10**10,"2026-12-07") is None
    assert len(c.chains["NIFTY"].contracts)==26
    f=option_frame(3);f["chains"]["NIFTY"]["samples"]=f["chains"]["NIFTY"]["samples"][:6]
    c.ingest(f,"instance:1")
    assert c.chains["NIFTY"].asof(BASE+10**10,"2026-12-07")["premium_pairs"]==3


def test_runtime_busy_exports_unavailable_not_old_confirmation(tmp_path):
    runtime=SimpleNamespace(positioning_projection_refs=lambda gen:None)
    dest=tmp_path/"options.json"
    p=OptionProjectionPublisher(lambda:runtime,lambda:"instance:1",dest)
    assert p.publish_once()
    assert all(x["status"]=="BUSY" for x in read_snapshot(dest)["chains"].values())


def test_actual_adapter_nonblocking_identity_and_sampler_read():
    from app.scanner.iv_skew_flip.shared_runner_feed import IVSharedRunnerOptionFeedAdapter
    from app.scanner.iv_skew_flip.sampler import IVOneSecondSampler
    universe=SimpleNamespace(expiry="2026-12-08")
    adapter=IVSharedRunnerOptionFeedAdapter.__new__(IVSharedRunnerOptionFeedAdapter)
    adapter._lock=Lock()
    adapter._started=True
    adapter._runner_generation=1
    adapter._attachment_generation=2
    adapter._universe=universe
    sampler=IVOneSecondSampler.__new__(IVOneSecondSampler)
    sampler._lock=Lock()
    sampler._retained_iv_expiry=universe.expiry
    sampler.quote_source=adapter
    sample=object()
    sampler._latest={"token":sample}
    assert adapter.positioning_attachment_snapshot()==(True,1,2,universe)
    assert sampler.positioning_sample_refs(universe)==(sample,)
    assert sampler.positioning_sample_refs(SimpleNamespace(expiry=universe.expiry))==()
    with adapter._lock:
        assert adapter.positioning_attachment_snapshot() is None
    with sampler._lock:
        assert sampler.positioning_sample_refs(universe) is None


def test_actual_runtime_generation_and_rollover_fence():
    from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime
    runtime=IVSkewFlipRuntime.__new__(IVSkewFlipRuntime)
    runtime._lock=Lock();runtime._started=True;runtime._stopping=False
    universe=SimpleNamespace(expiry="2026-12-08")
    first=(True,1,2,universe)
    feed=SimpleNamespace(positioning_attachment_snapshot=lambda:first)
    sampler=SimpleNamespace(positioning_sample_refs=lambda u:("sample",))
    runtime._option_feeds={"NIFTY_WEEKLY":feed};runtime._samplers={"NIFTY_WEEKLY":sampler}
    assert runtime.positioning_projection_refs("1")["NIFTY_WEEKLY"]["samples"]==("sample",)
    assert runtime.positioning_projection_refs("2")["NIFTY_WEEKLY"]["status"]=="DETACHED"
    answers=iter((first,(True,1,3,SimpleNamespace(expiry="2026-12-15"))))
    feed.positioning_attachment_snapshot=lambda:next(answers)
    assert runtime.positioning_projection_refs("1")["NIFTY_WEEKLY"]["status"]=="DETACHED"
    with runtime._lock:
        assert runtime.positioning_projection_refs("1") is None


def test_oi_acceleration_uses_distinct_anchors_not_repeated_prints():
    s=Series(compress=True)
    for seconds,value in ((0,100),(1,100),(2,110),(3,110),(4,130),(5,130)):
        s.insert(BASE+seconds*10**9,value)
    assert s.acceleration()==pytest.approx(2.5)
    c=OptionContext()
    for tick in range(3):c.ingest(option_frame(tick),"instance:1")
    e=c.chains["NIFTY"].asof(BASE+10**10,"2026-12-07")
    assert e["ce_oi_acceleration"]==e["pe_oi_acceleration"]==0
