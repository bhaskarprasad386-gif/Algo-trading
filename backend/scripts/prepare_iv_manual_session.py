"""Generate a manual isolated worker preflight plan; never run a backtest."""
import argparse
import json
import sqlite3

from app.backtesting.iv_manual_session_plan import CONTRACT, prepare


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--detached-research-host-only",required=True,action="store_true")
    for arg in ("evidence-root","manifest","manifest-sha256","session","expected-code-sha"):
        p.add_argument("--"+arg,required=True)
    p.add_argument("--index",choices=("NIFTY","BANKNIFTY","BOTH"),required=True)
    source=p.add_mutually_exclusive_group(required=True)
    source.add_argument("--set-id")
    source.add_argument("--tape")
    p.add_argument("--qualification")
    p.add_argument("--qualification-sha256")
    p.add_argument("--allow-partial",action="store_true")
    p.add_argument("--require-native-receipts",action="store_true")
    p.add_argument("--move-bps",type=float)
    p.add_argument("--job-label",default="")
    args=p.parse_args(argv)
    try:
        r=prepare(args.evidence_root,manifest_name=args.manifest,manifest_sha256=args.manifest_sha256,
                  session_date=args.session,index=args.index,expected_code_sha=args.expected_code_sha,
                  set_id=args.set_id,tape=args.tape,qualification=args.qualification,
                  qualification_sha256=args.qualification_sha256,allow_partial=args.allow_partial,
                  require_native_receipts=args.require_native_receipts,move_bps=args.move_bps,job_label=args.job_label)
    except (OSError,ValueError,TypeError,KeyError,AttributeError,OverflowError,RecursionError,sqlite3.Error) as exc:
        print(json.dumps({"contract":CONTRACT,"status":"BLOCKED","reason":str(exc),
                          "replay_executed":False,"authorizes_replay_orders_or_deployment":False},sort_keys=True))
        return 2
    print(json.dumps(r,sort_keys=True,allow_nan=False))
    return 0 if r["status"]=="READY_FOR_MANUAL_WORKER_PREFLIGHT" else 3


if __name__=="__main__":
    raise SystemExit(main())
