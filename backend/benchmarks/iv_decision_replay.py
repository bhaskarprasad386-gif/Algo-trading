"""Synthetic full-roster offline evaluator benchmark, NOT live VPS evidence.

PYTHONPATH=backend python backend/benchmarks/iv_decision_replay.py --frames 120
"""
import argparse
from dataclasses import asdict
from datetime import datetime
import json
from zoneinfo import ZoneInfo

from app.scanner.iv_skew_flip.alerts.models import OptionObservation
from app.scanner.iv_skew_flip.alerts.replay import replay_frames

NS=10**9
START=int(datetime(2026,12,11,9,15,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*NS

def frames(cycles):
    for i in range(cycles):
        stamp=START+i*NS
        for symbol,base,step,half,expiry in (
            ("NIFTY",25900,50,6,"2026-12-15"),
            ("BANKNIFTY",64600,100,5,"2026-12-29")):
            rows=[]
            for offset in range(-half,half+1):
                for side in ("CE","PE"):
                    strike=base+offset*step
                    rows.append(asdict(OptionObservation(f"{symbol}-{strike}-{side}",
                        symbol,expiry,strike,side,stamp,stamp,stamp,base,
                        12.0,"BROKER_NATIVE",99,101,100,1000,stamp,1000+i*10,
                        "ANGEL_ONE",stamp)))
            yield {"underlying":symbol,"expiry":expiry,"now_ns":stamp,"status":"LIVE",
                   "spot":{"price":base,"timestamp_ns":stamp},"live_samples":rows}

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--frames",type=int,default=1200,help="cycles per index")
    args=parser.parse_args()
    if not 1<=args.frames<=3600:
        parser.error("frames must be between 1 and 3600")
    report=replay_frames(frames(args.frames))
    print(json.dumps({"evidence":"SYNTHETIC_FULL_ROSTER_NO_SIGNAL",
          "cycles_per_index":args.frames,"contracts_per_cycle":48,
          "performance":report["performance"],
          "live_accuracy_certified":False},sort_keys=True,allow_nan=False))

if __name__=="__main__":
    main()
