"""Explicit synthetic-only reader benchmark for a development/research host.

No real archive, app startup, broker, notification, or production writes.
Never launch this standalone development benchmark on a live trading VPS.
"""
import argparse
import json
from pathlib import Path
import tempfile

from app.backtesting import iv_full_day as full
from app.backtesting.iv_replay_benchmark import benchmark

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--synthetic-research-host-only",action="store_true",required=True)
    p.add_argument("--cadence-seconds",type=int,choices=(1,2,5,10,30,60),required=True)
    p.add_argument("--scratch",type=Path,required=True)
    args=p.parse_args()
    root=full.detached_root(str(args.scratch))
    if root.is_relative_to(Path("/srv/iv-replay")) or root.is_relative_to(Path("/var/lib")):
        p.error("use a development/research scratch directory, not service storage")
    with tempfile.TemporaryDirectory(prefix="iv-synthetic-reader-",dir=root) as temp:
        print(json.dumps(benchmark(args.cadence_seconds,Path(temp)),sort_keys=True))


if __name__=="__main__":
    main()
