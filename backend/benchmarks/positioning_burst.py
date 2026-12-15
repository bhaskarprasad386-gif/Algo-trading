"""Synthetic bounded arrival/CPU benchmark. Run from backend with PYTHONPATH=."""
from collections import deque
from datetime import datetime
import json
import statistics
import resource
import argparse
from pathlib import Path
from tempfile import TemporaryDirectory
import time
from zoneinfo import ZoneInfo

from app.scanner.short_covering_long_unwinding.live_worker import Runtime
from app.scanner.short_covering_long_unwinding.option_projection import STREAMS, OPTION_SOURCE, OPTION_MAX_BYTES
from app.scanner.vptx_live_mailbox import write_snapshot, read_snapshot, MAX_FEED_BYTES

STAMP=int(datetime(2026,12,7,10,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1e9)
SYMBOLS=("NIFTY","BANKNIFTY")
KINDS=("index","future")


def row(symbol,kind,i):
    p=(26000 if symbol=="NIFTY" else 60000)+(30 if kind=="future" else 0)+i*.1
    return {"key":f"{symbol}:{kind}","session":"s1","canonical_ns":STAMP+i*1000000,
            "timestamp_ns":STAMP+i*1000000,"received_ns":STAMP+i*1000000+1,
            "sequence":i,"price":p,"oi":100000+i//100,"volume":100000+i*10,
            "bid":p-.05,"ask":p+.05,"bid_qty":200,"ask_qty":100,"expiry":"2026-12-29" if kind=="future" else None}


def option_frame(i, revision):
    frame={"version":1,"source":OPTION_SOURCE,"generation":"bench:1",
           "published_at_ns":STAMP+i*10**6,"chains":{}}
    for symbol,(_,expiry_type,count) in STREAMS.items():
        atm,step=(26000,50) if symbol=="NIFTY" else (60000,100)
        radius=(count//2-1)//2
        expiry="2026-12-08" if symbol=="NIFTY" else "2026-12-29"
        chain={"status":"CAPTURED","expiry":expiry,"expiry_type":expiry_type,
               "atm":atm,"strike_step":step,"contracts":[],"samples":[]}
        for offset in range(-radius,radius+1):
            strike=atm+offset*step
            for side in ("CE","PE"):
                token=f"{symbol}:{strike}:{side}"
                sign=1 if side=="CE" else -1
                stamp=STAMP+i*10**6
                chain["contracts"].append({"token":token,"strike":strike,"side":side})
                chain["samples"].append({"token":token,"source_timestamp_ns":stamp,
                    "oi_timestamp_ns":stamp,"iv_timestamp_ns":stamp,"oi":10000+sign*20*revision,
                    "iv_source":"ANGEL_ONE","iv":15+sign*.02*revision,
                    "mark":100+sign*revision,"ltp":100+sign*revision,"volume":10000+revision*100})
        frame["chains"][symbol]=chain
    return frame


def main(with_options=False, soak_cycles=0, futures_intelligence=False):
    lanes={(s,k):deque(maxlen=512) for s in SYMBOLS for k in KINDS}
    def extend(start,n):
        for (s,k),q in lanes.items():
            for i in range(start,start+n):
                q.append({**row(s,k,i),"ordinal":i+1})
    def frame():
        f={"version":1,"source":"SHARED_INDEX_RUNNER","generation":"bench:1","enabled":True,
           "published_at_ms":time.time_ns()//1000000,"journal_path":None,"tapes":{},"arrivals":{}}
        for s in SYMBOLS:
            f["tapes"][s]={k:[{a:b for a,b in r.items() if a!="ordinal"} for r in list(lanes[(s,k)])[-180:]] for k in KINDS}
            f["arrivals"][s]={k:list(lanes[(s,k)]) for k in KINDS}
        return f
    with TemporaryDirectory() as tmp:
        path=Path(tmp)
        input_file,output=path/"feed.json",path/"result.json"
        option_file=path/"options.json"
        runtime=Runtime(input_file,output,option_file, **({"futures_intelligence":True} if futures_intelligence else {}))
        if with_options:
            write_snapshot(option_file,option_frame(0,0),max_bytes=OPTION_MAX_BYTES)
        extend(0,48)
        write_snapshot(input_file,frame(),max_bytes=MAX_FEED_BYTES)
        assert runtime.cycle()
        start=48
        for revision,n in enumerate((10,50,180,512),1):
            extend(start,n);start+=n
            write_snapshot(input_file,frame(),max_bytes=MAX_FEED_BYTES)
            if with_options:
                write_snapshot(option_file,option_frame(start-1,revision),max_bytes=OPTION_MAX_BYTES)
            cpu=time.process_time()
            assert runtime.cycle()
            ms=(time.process_time()-cpu)*1000
            result=read_snapshot(output)
            assert all(x["status"]=="CALCULATED" for x in result["symbols"])
            if futures_intelligence:
                assert all("common_futures_pressure" in x["features"] for x in result["symbols"])
            assert all(x["lanes"][k]["observations"]==start for x in result["symbols"] for k in KINDS)
            assert all(x["arrival_recovery"][k]["missed"]==0 for x in result["symbols"] for k in KINDS)
            assert all(x["session_context"]["observations"]==start for x in result["symbols"])
            assert all(x["session_context"]["observed_volume"]==(start-1)*10 for x in result["symbols"])
            assert all(x["session_context"]["profile_bins"]<=257 for x in result["symbols"])
            if with_options:
                assert all(x["options_context"]["premium_pairs"]==STREAMS[x["underlying"]][2]//2 for x in result["symbols"])
            print(json.dumps({"options":with_options,"futures_intelligence":futures_intelligence,"observations":n*4,"cpu_ms":round(ms,2),"frame_bytes":input_file.stat().st_size,
                              "option_bytes":option_file.stat().st_size if with_options else 0,"result_bytes":output.stat().st_size,"all_arrivals_accounted":True,"session_volume_accounted":True}))
        if soak_cycles:
            durations=[]
            max_result=0
            for iteration in range(soak_cycles):
                extend(start,64);start+=64
                write_snapshot(input_file,frame(),max_bytes=MAX_FEED_BYTES)
                if with_options:
                    write_snapshot(option_file,option_frame(start-1,iteration+5),max_bytes=OPTION_MAX_BYTES)
                cpu=time.process_time()
                assert runtime.cycle()
                durations.append((time.process_time()-cpu)*1000)
                result=read_snapshot(output)
                assert all(x["status"]=="CALCULATED" for x in result["symbols"])
                if futures_intelligence:
                    assert all("common_futures_pressure" in x["features"] for x in result["symbols"])
                assert all(x["lanes"][k]["observations"]==start and x["lanes"][k]["retained"]<=180
                           for x in result["symbols"] for k in KINDS)
                assert all(x["arrival_recovery"][k]["missed"]==0 for x in result["symbols"] for k in KINDS)
                assert all(x["session_context"]["observations"]==start and
                           x["session_context"]["profile_bins"]<=257 for x in result["symbols"])
                max_result=max(max_result,output.stat().st_size)
            print(json.dumps({"options":with_options,"futures_intelligence":futures_intelligence,"soak_cycles":soak_cycles,
                              "soak_observations":soak_cycles*256,"median_cpu_ms":round(statistics.median(durations),2),
                              "p95_cpu_ms":round(sorted(durations)[(len(durations)*95-1)//100],2),
                              "max_cpu_ms":round(max(durations),2),"max_result_bytes":max_result,
                              "process_peak_rss_kib":resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                              "all_arrivals_accounted":True}))
        baseline=[r["evaluations"] for r in result["symbols"]]
        cpu=time.process_time()
        for _ in range(20): assert runtime.cycle()
        idle_ms=(time.process_time()-cpu)*1000/20
        result=read_snapshot(output)
        assert [r["evaluations"] for r in result["symbols"]]==baseline
        print(json.dumps({"options":with_options,"futures_intelligence":futures_intelligence,"idle_cpu_ms":round(idle_ms,3),"extra_evaluations":0,"reused_frames":result["performance"]["reused_frames"]}))


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--soak-cycles",type=int,default=0)
    parser.add_argument("--futures-intelligence",action="store_true")
    args=parser.parse_args()
    if not 0<=args.soak_cycles<=1000:parser.error("soak cycles must be 0..1000")
    main(soak_cycles=args.soak_cycles,futures_intelligence=args.futures_intelligence)
    main(with_options=True,soak_cycles=args.soak_cycles,futures_intelligence=args.futures_intelligence)
