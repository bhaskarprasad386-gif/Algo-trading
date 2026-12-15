"""Offline paired runner benchmark; not a VPS or live-market certificate."""
import argparse
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime
from hashlib import sha256
import json
from multiprocessing import get_context
from statistics import median
from time import perf_counter_ns,process_time_ns
from zoneinfo import ZoneInfo
import resource

NS=10**9
BASE=int(datetime(2026,12,11,10,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*NS)
SYMBOLS=("NIFTY","BANKNIFTY")

def context():
    def levels(center):
        return dict(previous_high=center+500,previous_low=center-500,
                    weekly_high=center+1000,weekly_low=center-1000)
    return dict(contract="impulse-prior-structure-v1",source="NSE_AUTHORIZED_EOD",
        for_session="2026-12-11",previous_session="2026-12-10",
        weekly_first_session="2026-11-30",weekly_last_session="2026-12-04",
        weekly_observations=5,indices={"NIFTY":levels(25000),"BANKNIFTY":levels(64000)})

def percentile(values,p):
    return sorted(values)[max(0,(len(values)*p+99)//100-1)]/1000

def workload(confirmation_only,frames):
    from app.market_data.contracts import InstrumentKey,InstrumentType,MarketDataRecord
    from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner,MAX_HISTORY
    from app.scanner.early_impulse_confirmation import is_confirmed
    from app.scanner.early_impulse_alerts import alert_text
    clocks=[1,BASE+12*NS]
    ids={(s,k):InstrumentKey("NFO" if k=="future" else "NSE",
                              "NFO" if k=="future" else "NSE",s+"-"+k)
         for s in SYMBOLS for k in ("spot","future")}
    runners={}
    for s in SYMBOLS:
        other=SYMBOLS[1-SYMBOLS.index(s)]
        r=EarlyImpulseLiveRunner(elapsed_time_windows=True,latest_available=True,
            impulse_lifecycle=True,futures_intelligence=True,confirmation_only=confirmation_only,
            monotonic_clock=lambda:clocks[0],wall_clock=lambda:clocks[1])
        if confirmation_only:r.set_confirmation_structure(context())
        r.configure_roles({ids[s,"spot"].value:"spot",ids[s,"future"].value:"future",
                           ids[other,"spot"].value:"cross"})
        r.set_option_underlying(s)
        r.on_session("LIVE",1,True,True);r.set_consumer_generation(1);r.enable()
        runners[s]=r
    latency=[]
    counts={s:Counter() for s in SYMBOLS}
    digests={s:sha256() for s in SYMBOLS}
    generation=1
    cpu_start=process_time_ns()
    started=perf_counter_ns()
    try:
        for n in range(frames):
            if n and n%64==0:
                generation+=1
                for r in runners.values():r.set_consumer_generation(generation)
            phase=n%64
            side=1 if generation%2 else -1
            # Repeatable rising/falling phases with volume bursts and a reset at
            # generation boundaries. No fabricated broker or actual execution.
            move=side*(phase if phase<32 else 64-phase)
            volume=1000+10*phase+2**min(phase,20)
            for s in SYMBOLS:
                center=25000 if s=="NIFTY" else 64000
                scale=1.5 if s=="NIFTY" else 3.
                for k in ("spot","future"):
                    clocks[0]+=100_000_000
                    source=BASE+clocks[0]
                    clocks[1]=source+12*NS
                    price=center+scale*move+(50+side*.5*phase if k=="future" else 0)
                    rec=MarketDataRecord(ids[s,k],s+"-"+k,
                        InstrumentType.FUTURE if k=="future" else InstrumentType.INDEX,
                        source,exchange_timestamp_ns=source,received_at_monotonic_ns=clocks[0],
                        received_at_wall_ns=clocks[1],provider_session_id="g"+str(generation),
                        provider_sequence_number=n+1,underlying=s,
                        expiry="2026-12-29" if k=="future" else None,
                        ltp=price,volume=volume,oi=500+phase,bid=price-.05,ask=price+.05,
                        bid_qty=120 if side>0 else 30,ask_qty=30 if side>0 else 120)
                    for u,r in runners.items():
                        if k=="future" and u!=s:continue
                        start=perf_counter_ns()
                        result=r.on_tick(rec,1,True,clocks[0],generation,publish=False)
                        entry=r.commit_candidate(result) if result is not None else False
                        latency.append(perf_counter_ns()-start)
                        counts[u]["callbacks"]+=1
                        if result is None:continue
                        counts[u]["evaluations"]+=1
                        counts[u]["admitted"]+=int(entry)
                        if confirmation_only:
                            assert result["score"] is None and "components" not in result
                            assert not result["eligible"] or is_confirmed(result)
                        if entry:
                            message=alert_text(result)
                            if confirmation_only:assert "Score" not in message and "Grade" not in message
                        fields=("decision_policy","direction","eligible","publication_ready",
                                "entry","invalidation","target_1","confirmation_gates","score")
                        digests[u].update(json.dumps([n,s,k,entry,{key:result.get(key) for key in fields}],
                            sort_keys=True,allow_nan=False).encode())
        for s,r in runners.items():
            state=r.snapshot()
            assert state["order_routing_enabled"] is False
            assert state["consumer_generation"]==generation
            assert counts[s]["evaluations"]>0
            assert all(v<=MAX_HISTORY for v in state["history_sizes"].values())
        return dict(policy="confirmation" if confirmation_only else "legacy",
            counts={s:dict(c) for s,c in counts.items()},generation=generation,
            decision_digest={s:d.hexdigest() for s,d in digests.items()},
            callback_us={f"p{p}":percentile(latency,p) for p in (50,95,99,100)},
            wall_ms=(perf_counter_ns()-started)/1e6,cpu_ms=(process_time_ns()-cpu_start)/1e6,
            peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            history_bounded=True,orders_enabled=False,external_notifications_sent=False)
    finally:
        for r in runners.values():r.close_feature_worker()

def run(frames=512,repeats=3):
    if not 128<=frames<=2048 or not 2<=repeats<=5:raise ValueError("bounded benchmark size")
    samples={"legacy":[],"confirmation":[]}
    # Fresh process per run prevents inherited RSS high-water and runner state.
    for i in range(repeats):
        for mode in ((False,True) if i%2==0 else (True,False)):
            with ProcessPoolExecutor(max_workers=1,mp_context=get_context("spawn")) as pool:
                result=pool.submit(workload,mode,frames).result(timeout=120)
            samples[result["policy"]].append(result)
    for rows in samples.values():
        assert all(r["decision_digest"]==rows[0]["decision_digest"] for r in rows)
    for left,right in zip(samples["legacy"],samples["confirmation"]):
        for s in SYMBOLS:
            assert left["counts"][s]["callbacks"]==right["counts"][s]["callbacks"]
    medians={k:dict(cpu_ms=median(r["cpu_ms"] for r in v),
                    wall_ms=median(r["wall_ms"] for r in v),
                    peak_rss_kib=median(r["peak_rss_kib"] for r in v),
                    p99_callback_us=median(r["callback_us"]["p99"] for r in v))
             for k,v in samples.items()}
    return dict(frames=frames,repeats=repeats,samples=samples,medians=medians,
                synthetic_only=True,production_certified=False,live_feed_tested=False,
                orders_enabled=False,external_notifications_sent=False,
                limitation="runner callbacks only; no actual hub queue, broker, systemd or network latency")

if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--frames",type=int,default=512)
    parser.add_argument("--repeats",type=int,default=3)
    args=parser.parse_args()
    print(json.dumps(run(args.frames,args.repeats),indent=2,allow_nan=False))
