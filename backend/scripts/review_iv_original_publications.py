"""Read-only original vs replay alert review on a separate research host."""
import argparse
import json
import sqlite3

from app.backtesting.iv_original_publication_review import CONTRACT, review


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--detached-research-host-only",required=True,action="store_true")
    parser.add_argument("--evidence-root",required=True)
    for field in ("alert-db","alert-db-sha256","replay-result","replay-state","manifest-sha256","state-sha256"):
        parser.add_argument("--"+field,required=True)
    parser.add_argument("--match-tolerance-seconds",type=int,required=True)
    args=parser.parse_args(argv)
    try:
        result=review(args.evidence_root,alert_db=args.alert_db,alert_db_sha256=args.alert_db_sha256,
                      replay_result=args.replay_result,replay_state=args.replay_state,manifest_sha256=args.manifest_sha256,
                      state_sha256=args.state_sha256,tolerance_seconds=args.match_tolerance_seconds)
    except (OSError,ValueError,TypeError,KeyError,AttributeError,OverflowError,RecursionError,sqlite3.Error) as exc:
        print(json.dumps({"contract":CONTRACT,"status":"BLOCKED","reason":str(exc),"full_runtime_parity":False,
                          "replay_executed":False,"authorizes_replay_orders_or_deployment":False},sort_keys=True))
        return 2
    print(json.dumps(result,sort_keys=True,allow_nan=False))
    return 0


if __name__=="__main__":
    raise SystemExit(main())
