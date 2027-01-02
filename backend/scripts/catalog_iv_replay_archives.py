"""Manual archive inventory on a separate detached research host; never replay."""
import argparse
import json
import sqlite3

from app.backtesting.iv_archive_readiness import CONTRACT, catalog


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--detached-research-host-only",action="store_true",required=True)
    p.add_argument("--evidence-root",required=True)
    p.add_argument("--manifest",required=True)
    p.add_argument("--manifest-sha256",required=True)
    p.add_argument("--deep-coverage",action="store_true")
    args=p.parse_args(argv)
    try:
        result=catalog(args.evidence_root,args.manifest,args.manifest_sha256,deep_coverage=args.deep_coverage)
    except (OSError,ValueError,TypeError,KeyError,AttributeError,OverflowError,sqlite3.Error,RecursionError) as exc:
        print(json.dumps({"contract":CONTRACT,"status":"BLOCKED","reason":str(exc),
                          "selected_replay_date":None,"replay_executed":False,
                          "authorizes_replay_orders_or_deployment":False},sort_keys=True))
        return 2
    print(json.dumps(result,sort_keys=True,allow_nan=False))
    return 0


if __name__=="__main__":
    raise SystemExit(main())
