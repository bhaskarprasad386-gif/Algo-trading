#!/usr/bin/env python3
"""Detached combined-engine same-process reference parity and cost evidence."""
import argparse
import json
import random
import tracemalloc
from statistics import median
from time import perf_counter_ns, process_time_ns
from app.scanner.vptx_combined_research import combined_candidates
from app.scanner.vptx_spot_led_research import annotate
from app.scanner.vptx_actual_outcomes import ObserverScanner
from benchmarks.benchmark_vptx_incremental import make_frames, NOW

def corpus(count):
    rng=random.Random(944)
    cases=[]
    for j in range(count):
        base=25000 if j%2==0 else 64000
        direction=1 if j%4<2 else -1
        length=(37,101,102,150,179)[j%5]
        price=base
        ticks=[]
        for i in range(length):
            # Trend, mixed flow, zero volume, noisy spread, and reversal.
            price+=direction*(rng.choice((-.5,-.2,0,.1,.4)) if i<length-7 else rng.choice((0,.2,.5)))
            spread=(.1,.5,2,25)[j%4]
            volume=rng.choice((0,0,10,20,50))
            buy=volume if rng.randrange(3)==0 else 0
            sell=volume if not buy and rng.randrange(2)==0 else 0
            ticks.append(dict(price=price,bid=price-spread/2,ask=price+spread/2,
                bid_qty=rng.choice((50,100,200)),ask_qty=rng.choice((50,100,200)),
                buy_volume=buy,sell_volume=sell,volume_delta=volume,volume_known=i%17!=0))
        f=[];s=[]
        for i,t in enumerate(ticks):
            stamp=(NOW+i*1000)*1000000
            f.append(dict(key="future",session="provider:3:2:1",timestamp_ns=stamp,
                received_ns=stamp,price=t["price"]))
            s.append(dict(key="spot",session="provider:3:0:1",timestamp_ns=stamp,
                received_ns=stamp,price=t["price"]-50+direction*(i%5)*.2))
        cases.append((ticks,f,s))
    return cases

def evaluate(case,selective):
    ticks,f,s=case
    return annotate(combined_candidates(ticks,selective=selective),ticks,f,s)

def scanner_output(selective):
    scanner=ObserverScanner(False,research_policy="combined_reversal")
    scanner._entry_candidates=lambda ticks:combined_candidates(ticks,selective=selective)
    out=[]
    for frame in make_frames():
        out.append(scanner.frame(frame))
    return out,scanner.states

def benchmark(count,rounds):
    cases=corpus(count)
    for case in cases:
        assert evaluate(case,False)==evaluate(case,True),"candidate semantic divergence"
    assert scanner_output(False)==scanner_output(True),"lifecycle semantic divergence"
    wall={"full":[],"selective":[]};cpu={"full":[],"selective":[]}
    for i in range(rounds):
        for name in (("full","selective") if i%2==0 else ("selective","full")):
            start=perf_counter_ns();begin=process_time_ns()
            for case in cases:
                evaluate(case,name=="selective")
            wall[name].append((perf_counter_ns()-start)/1e6)
            cpu[name].append((process_time_ns()-begin)/1e6)
    peaks={}
    for name in wall:
        tracemalloc.start()
        try:
            for case in cases:
                evaluate(case,name=="selective")
            peaks[name]=tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
    return dict(synthetic=True,cases=count,rounds=rounds,candidate_parity=True,lifecycle_parity=True,
                median_wall_ms={k:round(median(v),3) for k,v in wall.items()},
                median_cpu_ms={k:round(median(v),3) for k,v in cpu.items()},
                traced_python_peak_bytes=peaks,
                cpu_speedup=round(median(cpu["full"])/median(cpu["selective"]),3),
                long_context_materialized_candidates={"full":12,"selective":6},
                scope="detached candidate and spot annotation; separate lifecycle parity only",
                production_certified=False)

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--cases",type=int,default=240)
    p.add_argument("--rounds",type=int,default=3)
    a=p.parse_args()
    if not 10<=a.cases<=1000 or not 1<=a.rounds<=10: p.error("bounded benchmark limits")
    print(json.dumps(benchmark(a.cases,a.rounds),indent=2))
