#!/usr/bin/env python3
"""Reproducible 4-lane synthetic burst; parity is required before timing."""
import argparse
import json
from statistics import median
from time import perf_counter, process_time

from app.scanner.vptx_live_mailbox import SOURCE
from app.scanner.vptx_live_worker import LiveScanner, SYMBOLS
from app.scanner.vptx_replay import semantic_result

NOW = 1796619600000


def record(symbol, kind, i):
    price = (25000 if symbol == "NIFTY" else 60000) + (30 if kind == "future" else 0)
    price += (.05 if i%2 else -.05)*(i%13)
    stamp = (NOW+i*10)*1_000_000
    return {"key":f"SIM:{kind}:{symbol}", "session":f"provider:{kind}:1",
            "timestamp_ns":stamp,"canonical_ns":stamp,"received_ns":stamp,
            "price":price,"bid":price-.05,"ask":price+.05,
            "bid_qty":100,"ask_qty":80,"volume":10000+i*20,
            "oi":1000,"expiry": "synthetic"}


def make_frames():
    def frame(start,end, ordinal_start, ring_start):
        f={"version":1,"source":SOURCE,"generation":"synthetic:1","enabled":True,
           "published_at_ms":NOW+end*10,"tapes":{},"arrivals":{}}
        for symbol in SYMBOLS:
            f["tapes"][symbol]={}
            f["arrivals"][symbol]={}
            for kind in ("index","future"):
                rows=[record(symbol,kind,i) for i in range(start,end+1)]
                f["tapes"][symbol][kind]=rows
                f["arrivals"][symbol][kind]=[
                    {**record(symbol,kind,i),"ordinal":ordinal_start+i-ring_start}
                    for i in range(ring_start,end+1)]
        return f
    return frame(0,179,180,179),frame(512,691,181,180)


def benchmark(rounds, advanced_entry=False, futures_intelligence=False):
    warm,burst=make_frames()
    times={"incremental":[],"eager_projection":[],"reference":[]}
    cpu={"incremental":[],"eager_projection":[],"reference":[]}
    edges={}
    for _ in range(rounds):
        outputs=[]
        for name in times:
            scanner=LiveScanner(reference=name=="reference", eager_projection=name=="eager_projection", advanced_entry=advanced_entry, **({"futures_intelligence":True} if futures_intelligence else {}))
            scanner.step(warm,warm["published_at_ms"])
            before=sum(pair[0].classifications for pair in scanner.seen.values())
            start,begin=perf_counter(),process_time()
            out=scanner.step(burst,burst["published_at_ms"])
            times[name].append((perf_counter()-start)*1000)
            cpu[name].append((process_time()-begin)*1000)
            edges[name]=sum(pair[0].classifications for pair in scanner.seen.values())-before
            for item in out["symbols"]:
                for lane in item["arrival_recovery"].values():
                    assert lane["delivered"]==512 and lane["missed"]==0
            outputs.append(semantic_result(out))
        assert outputs[0]==outputs[1]==outputs[2], "semantic divergence"
    return {"synthetic":True,"advanced_entry":advanced_entry,"futures_intelligence":futures_intelligence,"rounds":rounds,"burst_arrivals":2048,"semantic_parity":True,
            "missed_arrivals":0,"new_interval_classifications":edges,
            "median_wall_ms":{k:round(median(v),3) for k,v in times.items()},
            "median_cpu_ms":{k:round(median(v),3) for k,v in cpu.items()},
            "speedup":round(median(times["reference"])/median(times["incremental"]),3),
            "projection_speedup":round(median(cpu["eager_projection"])/median(cpu["incremental"]),3)}


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--rounds",type=int,default=3)
    p.add_argument("--advanced-entry",action="store_true")
    p.add_argument("--futures-intelligence",action="store_true")
    args=p.parse_args()
    if not 1<=args.rounds<=20: p.error("rounds must be 1–20")
    print(json.dumps(benchmark(args.rounds,args.advanced_entry,args.futures_intelligence),indent=2))
