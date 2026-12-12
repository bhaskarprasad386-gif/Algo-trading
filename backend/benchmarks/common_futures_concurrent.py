"""Offline concurrent synthetic acceptance of three enabled calculation paths.

Spawn three independent processes for a repeatable combined workload.
No broker, Telegram, live database, real systemd limits or production access.
Impulse uses actual runner, not its production hub/owner registration.
VPT-X and positioning use actual scanner step, not service file publication.
"""
import argparse
from hashlib import sha256
from collections import deque
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context
from datetime import datetime
from zoneinfo import ZoneInfo
from time import perf_counter, process_time
import json
import resource

SYMBOLS=("NIFTY","BANKNIFTY")
KINDS=("index","future")
BASE=int(datetime(2026,12,7,10,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1e9)
NS=10**9


def row(symbol,kind,n,session="s1"):
    stamp=BASE+n*100_000_000
    price=(26000. if symbol=="NIFTY" else 60000.)+(30 if kind=="future" else 0)
    # Alternating compact directional episodes, OI prints, missing data and
    # volume counter reset. Every valid price remains calculable.
    phase=n%80
    price+=.1*(phase if phase<40 else 80-phase)
    return dict(key=f"{symbol}:{kind}",session=session,
                timestamp_ns=stamp,canonical_ns=stamp,received_ns=stamp,
                sequence=n+1,price=price,volume=10000+(n%200)*10,
                oi=1000+n//20,bid=price-.05,ask=price+.05,
                bid_qty=None if n%53==0 else (200 if phase<40 else 50),
                ask_qty=50 if phase<40 else 200,
                expiry="2026-12-29" if kind=="future" else None)


def frames(cycles,burst):
    from app.scanner.vptx_live_mailbox import SOURCE
    lanes={(s,k):deque(maxlen=512) for s in SYMBOLS for k in KINDS}
    n=0
    for cycle in range(cycles+1):
        generation="g1" if cycle<cycles//2+1 else "g2"
        if cycle==cycles//2+1:
            for q in lanes.values():q.clear()
        count=48 if cycle==0 else burst
        for j in range(n,n+count):
            for (s,k),q in lanes.items():
                q.append({**row(s,k,j,generation),"ordinal":q[-1]["ordinal"]+1 if q else 1})
        n+=count
        yield dict(version=1,source=SOURCE,generation=generation,enabled=True,
            published_at_ms=(BASE+(n-1)*100_000_000)//1_000_000,
            journal_path=None,tapes={s:{k:[{a:b for a,b in x.items() if a!="ordinal"}
                for x in list(lanes[s,k])[-180:]] for k in KINDS} for s in SYMBOLS},
            arrivals={s:{k:list(lanes[s,k]) for k in KINDS} for s in SYMBOLS})


def mailbox_workload(name,cycles,burst):
    if name=="vptx":
        from app.scanner.vptx_live_worker import LiveScanner
        scanner=LiveScanner(futures_intelligence=True)
        step=lambda f:scanner.step(f,f["published_at_ms"])
    else:
        from app.scanner.short_covering_long_unwinding.live_worker import PositioningScanner
        scanner=PositioningScanner(futures_intelligence=True)
        step=scanner.step
    counts=0
    for frame in frames(cycles,burst):
        output=step(frame)
        assert output["futures_intelligence_enabled"] is True
        assert output["scanner_only"] is True
        assert output["order_routing_enabled"] is output["owns_broker_websocket"] is False
        assert {x["underlying"] for x in output["symbols"]}==set(SYMBOLS)
        if name=="vptx":
            assert output["runtime_health"]["input_status"]=="OK", output["runtime_health"]
            assert all(x["status"] in ("LIVE","WARMING_UP") for x in output["symbols"])
        else:
            assert output["input_status"]=="TRACKING", output["input_status"]
            assert all(x["status"]=="CALCULATED" for x in output["symbols"])
        counts+=1
    assert output["generation"]=="g2"
    # Explicit disable transition must not retain actionable live state.
    disabled=step({**frame,"enabled":False})
    assert disabled["order_routing_enabled"] is False
    assert all(x["status"] not in ("LIVE","CALCULATED") for x in disabled["symbols"])
    return {"frames":counts,"final_generation":"g2","disabled_state_verified":True,
            "notification_ring":len(output["notification_stream"]["events"])}


def impulse_workload(cycles,burst,*,feature_isolation=False):
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
    from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner, MAX_HISTORY
    clocks=[NS,BASE]
    ids={(s,k):InstrumentKey("NFO" if k=="future" else "NSE",
                              "NFO" if k=="future" else "NSE",s+"-"+k)
         for s in SYMBOLS for k in KINDS}
    runners={}
    for s in SYMBOLS:
        other=SYMBOLS[1-SYMBOLS.index(s)]
        r=EarlyImpulseLiveRunner(elapsed_time_windows=True,latest_available=True,
            impulse_lifecycle=True,futures_intelligence=True,feature_isolation=feature_isolation,
            monotonic_clock=lambda:clocks[0],wall_clock=lambda:clocks[1])
        r.configure_roles({ids[s,"index"].value:"spot",ids[s,"future"].value:"future",
                           ids[other,"index"].value:"cross"})
        r.set_option_underlying(s)
        r.on_session("LIVE",1,True,True);r.set_consumer_generation(1);r.enable()
        runners[s]=r
    try:
        evaluated={s:0 for s in SYMBOLS}
        digests={s:sha256() for s in SYMBOLS}
        generation=1
        count=48+cycles*burst
        for n in range(count):
            if n==48+(cycles//2)*burst:
                generation=2
                for r in runners.values():r.set_consumer_generation(generation)
            for s in SYMBOLS:
                for k in KINDS:
                    x=row(s,k,n,"g"+str(generation))
                    clocks[0]+=1_000_000
                    clocks[1]=x["timestamp_ns"]
                    rec=MarketDataRecord(ids[s,k],s+"-"+k,
                        InstrumentType.FUTURE if k=="future" else InstrumentType.INDEX,
                        x["canonical_ns"],exchange_timestamp_ns=x["timestamp_ns"],
                        received_at_monotonic_ns=clocks[0],received_at_wall_ns=clocks[1],
                        provider_session_id=x["session"],provider_sequence_number=n+1,
                        underlying=s,expiry=x["expiry"],ltp=x["price"],volume=x["volume"],
                        oi=x["oi"],bid=x["bid"],ask=x["ask"],bid_qty=x["bid_qty"],ask_qty=x["ask_qty"])
                    for u,r in runners.items():
                        if k=="future" and u!=s:continue
                        result=r.on_tick(rec,1,True,clocks[0],generation,publish=False)
                        if result is not None:
                            assert "futures_pressure_decision" in result
                            evaluated[u]+=1
                            entry=r.commit_candidate(result)
                            warning=not entry and r.commit_warning(result)
                            decision={k:result.get(k) for k in ("score","direction","grade","eligible","entry","invalidation","target_1","publication_ready","futures_pressure_decision")}
                            digests[u].update(json.dumps([n,s,k,decision,entry,warning],sort_keys=True,allow_nan=False).encode())
        ipc={}
        for s,r in runners.items():
            snap=r.snapshot()
            assert snap["futures_intelligence_enabled"] is True
            assert snap["order_routing_enabled"] is False
            assert evaluated[s]>0
            assert snap["consumer_generation"]==2
            assert all(n<=MAX_HISTORY for n in snap["history_sizes"].values())
            assert snap["futures_basis_computations"]>0
            if feature_isolation:
                stats=snap["feature_process"]
                assert stats["enabled"] and stats["completed"]==evaluated[s] and stats["failures"]==0,stats
                assert sum(stats["completed_rpc_latency_histogram_ms"]["counts"])==evaluated[s]
                ipc[s]=stats
        return {"evaluations":evaluated,"generation":generation,"history_bounded":True,
                "decision_digest":{s:h.hexdigest() for s,h in digests.items()},"feature_isolation":feature_isolation,"ipc":ipc}

    finally:
        for r in runners.values():r.close_feature_worker()


def workload(name,cycles,burst,feature_isolation=False):
    start,cpu=perf_counter(),process_time()
    result=impulse_workload(cycles,burst,feature_isolation=feature_isolation) if name=="impulse" else mailbox_workload(name,cycles,burst)
    return {"scanner":name,**result,"wall_ms":round((perf_counter()-start)*1000,3),
            "cpu_ms":round((process_time()-cpu)*1000,3),
            "peak_rss_kib":resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}


def run(cycles=8,burst=16,*,feature_isolation=False):
    if not 4<=cycles<=64 or not 4<=burst<=64:raise ValueError("bounded workload")
    start=perf_counter()
    with ProcessPoolExecutor(max_workers=3,mp_context=get_context("spawn")) as pool:
        futures=[pool.submit(workload,name,cycles,burst,feature_isolation) for name in ("impulse","vptx","positioning")]
        results=[f.result(timeout=180) for f in futures]
    return {"synthetic":True,"concurrent_workload_processes":3,"feature_isolation":feature_isolation,"cycles":cycles,"burst":burst,
            "wall_ms":round((perf_counter()-start)*1000,3),"results":results,
            "production_certified":False,"live_feed_tested":False,"systemd_limits_tested":False,
            "orders_enabled":False,"external_notifications_sent":False}


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cycles",type=int,default=8)
    parser.add_argument("--burst",type=int,default=16)
    parser.add_argument("--compare-feature-process",action="store_true")
    args=parser.parse_args()
    baseline=run(args.cycles,args.burst)
    report=baseline
    if args.compare_feature_process:
        enabled=run(args.cycles,args.burst,feature_isolation=True)
        old,new=baseline["results"][0],enabled["results"][0]
        assert old["evaluations"]==new["evaluations"] and old["decision_digest"]==new["decision_digest"],"IPC decision parity failed"
        report={"comparison":"LOCAL_VS_FEATURE_SUBPROCESS","decision_parity":True,
                "baseline":baseline,"enabled":enabled,"production_certified":False}
    print(json.dumps(report,indent=2,allow_nan=False))
