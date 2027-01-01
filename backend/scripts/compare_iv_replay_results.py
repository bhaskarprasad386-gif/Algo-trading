"""Manual detached IV comparison; execute only on a separate research host."""
import argparse
import json
from pathlib import Path

from app.backtesting.iv_replay_comparison import (
    child,compare,detached_root,load_completed,read_pinned,review_policy,_strict_json,
)


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--detached-research-host-only",action="store_true",required=True)
    p.add_argument("--evidence-root",required=True)
    for role in ("baseline","candidate"):
        p.add_argument("--"+role+"-result",required=True,help="single detached result directory name")
        p.add_argument("--"+role+"-manifest-sha256",required=True)
        p.add_argument("--"+role+"-state",required=True,help="single copied COMPLETE state.json filename")
        p.add_argument("--"+role+"-state-sha256",required=True)
    p.add_argument("--match-tolerance-seconds",required=True,type=int)
    p.add_argument("--policy-file",help="optional detached explicit research comparison policy JSON")
    p.add_argument("--policy-sha256")
    args=p.parse_args(argv)
    try:
        root=detached_root(args.evidence_root)
        if any(root.is_relative_to(Path(x)) for x in
               ("/var/lib","/srv/iv-replay","/proc","/sys","/dev","/etc")):
            raise ValueError("copy evidence into a separate research host directory")
        if bool(args.policy_file)!=bool(args.policy_sha256):
            raise ValueError("policy file and SHA256 must be supplied together")
        if not 0<=args.match_tolerance_seconds<=600:
            raise ValueError("match tolerance must be between 0 and 600 seconds")
        docs={}
        for role in ("baseline","candidate"):
            docs[role]=load_completed(
                child(root,getattr(args,role+"_result"),directory=True),
                child(root,getattr(args,role+"_state")),
                manifest_pin=getattr(args,role+"_manifest_sha256"),
                state_pin=getattr(args,role+"_state_sha256"))
        result=compare(**docs,tolerance_seconds=args.match_tolerance_seconds)
        exit_code=0
        if args.policy_file:
            policy=_strict_json(read_pinned(child(root,args.policy_file),args.policy_sha256,64*1024))
            result["policy_review"]=review_policy(result,policy)
            result["policy_sha256"]=args.policy_sha256
            result["threshold_policy_status"]=result["policy_review"]["status"]
            if result["threshold_policy_status"]!="WITHIN_EXPLICIT_RESEARCH_LIMITS":
                exit_code=3
        print(json.dumps(result,sort_keys=True,allow_nan=False))
        return exit_code
    except (OSError,ValueError,TypeError,KeyError,AttributeError,OverflowError) as exc:
        print(json.dumps({"contract":"iv-detached-revision-comparison-v1","status":"BLOCKED",
                          "reason":str(exc),"production_certified":False,
                          "authorizes_replay_orders_or_deployment":False},sort_keys=True))
        return 2


if __name__=="__main__":
    raise SystemExit(main())
