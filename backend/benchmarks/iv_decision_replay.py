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

def frames(cycles, *, pressure=False, reversal=False):
    for i in range(cycles):
        stamp=START+i*NS
        for symbol,base,step,half,expiry in (
            ("NIFTY",25900,50,6,"2026-12-15"),
            ("BANKNIFTY",64600,100,5,"2026-12-29")):
            spot=base-1 if reversal and i>=960 else base
            rows=[]
            for offset in range(-half,half+1):
                for side in ("CE","PE"):
                    strike=base+offset*step
                    triggered = pressure and i >= (900 if side == "CE" else 960)
                    rows.append(asdict(OptionObservation(f"{symbol}-{strike}-{side}",
                        symbol,expiry,strike,side,stamp,stamp,stamp,spot,
                        12.4 if triggered else 12.0,"BROKER_NATIVE",
                        104 if triggered else 99,106 if triggered else 101,
                        105 if triggered else 100,900 if triggered else 1000,
                        stamp,1000+i*10+(100 if triggered else 0),
                        "ANGEL_ONE",stamp)))
            yield {"underlying":symbol,"expiry":expiry,"now_ns":stamp,"status":"LIVE",
                   "spot":{"price":spot,"timestamp_ns":stamp},"live_samples":rows}

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--frames",type=int,default=1200,help="cycles per index")
    args=parser.parse_args()
    if not 1<=args.frames<=3600:
        parser.error("frames must be between 1 and 3600")
    reports={}
    for label,pressure,reversal in (("steady",False,False),
            ("opposing_pressure_without_break",True,False),
            ("pressure_with_boundary_break",True,True)):
        report=replay_frames(frames(args.frames,pressure=pressure,reversal=reversal))
        expected=0 if not pressure else 2*(int(args.frames>900)+int(reversal and args.frames>960))
        if report["private_outbox_rows"] != expected:
            raise AssertionError(f"{label}: expected {expected} outbox rows, got {report['private_outbox_rows']}")
        counts={symbol:dict(row["accepted"]) for symbol,row in report["indices"].items()}
        for symbol,row in counts.items():
            expected_counts={}
            if pressure and args.frames>900:
                expected_counts["IV_VOLUME_MOMENTUM:BULLISH"]=1
            if reversal and args.frames>960:
                expected_counts["IV_VOLUME_MOMENTUM:BEARISH"]=1
            if row!=expected_counts:
                raise AssertionError(f"{label} {symbol}: {row} != {expected_counts}")
        if pressure and not reversal and args.frames>960:
            for symbol,stats in report["indices"].items():
                if not stats["store_rejections"].get("OPPOSITE_PRESSURE_PRIOR_SETUP_ACTIVE"):
                    raise AssertionError(f"{symbol}: missing opposite-pressure rejection")
        # Verify the first eligible frame is not delayed by a new
        # time-based directional gate. This is synthetic frame delay,
        # not broker transport or Telegram delivery latency.
        reaction=[]
        for event in report["events"]:
            expected_offset=900 if event["direction"]=="BULLISH" else 960
            elapsed=(event["observed_at_ns"]-(START+expected_offset*NS))/NS
            if elapsed!=0:
                raise AssertionError(f"{label}: synthetic publication delayed by {elapsed}s")
            reaction.append({"underlying":event["underlying"],"direction":event["direction"],
                             "eligible_frame_delay_seconds":elapsed})
        reports[label]={"performance":report["performance"],"reaction":reaction,
            "accepted":counts,"private_outbox_rows":report["private_outbox_rows"]}
    print(json.dumps({"evidence":"SYNTHETIC_FULL_ROSTER",
          "cycles_per_index_per_scenario":args.frames,"contracts_per_cycle":48,
          "scenarios":reports,"live_accuracy_certified":False},sort_keys=True,allow_nan=False))

if __name__=="__main__":
    main()
