"""Read detached, manually provided evidence only; never access a live service."""
import argparse
import importlib.util
import json
from pathlib import Path

from app.backtesting.iv_replay_release import pinned_json, review, MAX_RECORD
from app.backtesting.iv_full_day import detached_root, safe_path


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--detached-research-host-only",action="store_true",required=True)
    p.add_argument("--evidence-root",required=True)
    for name in ("qualification","before","after","benchmark"):
        p.add_argument("--"+name,required=True)
        p.add_argument("--"+name+"-sha256",required=True)
    p.add_argument("--replay-sha",required=True)
    p.add_argument("--deployed-sha",required=True)
    p.add_argument("--benchmark-head-sha",required=True)
    args=p.parse_args()
    root=Path(__file__).resolve().parents[2]
    spec=importlib.util.spec_from_file_location("offline_market_probe",root/"deploy/market-hours-integrity-probe.py")
    probe=importlib.util.module_from_spec(spec); spec.loader.exec_module(probe)
    pins={name:getattr(args,name+"_sha256") for name in ("qualification","before","after","benchmark")}
    try:
        evidence=detached_root(args.evidence_root)
        docs={name:pinned_json(safe_path(evidence,getattr(args,name)),pin,limit=MAX_RECORD if name=="qualification" else 32_000_000)
              for name,pin in pins.items()}
        result=review(**docs,probe=probe,replay_sha=args.replay_sha,deployed_sha=args.deployed_sha,
                      benchmark_head_sha=args.benchmark_head_sha)
    except (OSError,ValueError,TypeError,KeyError,AttributeError) as exc:
        print(json.dumps({"status":"BLOCKED","production_certified":False,"reason":str(exc)}))
        return 2
    print(json.dumps({**result,"input_sha256":pins},sort_keys=True))
    return 0


if __name__=="__main__":
    raise SystemExit(main())
