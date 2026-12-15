#!/usr/bin/env python3
"""Run positioning research on detached, closed SQLite journal copies only."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
from contextlib import ExitStack

from app.scanner.short_covering_long_unwinding.offline_replay import run


def detached_output(path):
    path=path.resolve()
    if any(path.is_relative_to(Path(root)) for root in ("/run","/opt/Algo-Trading","/var/lib/algo-trading")) or path.exists():
        raise ValueError("output must be a new detached file")
    return path


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offline-copy",action="store_true",required=True,
                        help="confirm all source files are detached, consistent SQLite copies")
    parser.add_argument("journals",nargs="+",type=Path)
    parser.add_argument("--output",type=Path,help="optional new JSON artifact; never replaces a file")
    parser.add_argument("--trace-output",type=Path,help="optional new JSONL audit of signals and outcomes")
    parser.add_argument("--max-rows",type=int,default=100_000)
    parser.add_argument("--warmup",type=int,default=48)
    parser.add_argument("--move-bps",type=float,default=5.)
    parser.add_argument("--cost-points",type=float,help="explicit round-trip model friction excluding observed spread")
    parser.add_argument("--holdout-from",help="ISO day separating development from chronological holdout")
    parser.add_argument("--compare-futures-intelligence",action="store_true")
    parser.add_argument("--daily-context",type=Path,help="detached prior-session snapshot, max 4096 bytes; research only")
    args=parser.parse_args(argv)
    try:
        daily_snapshot=None
        if args.daily_context is not None:
            from app.scanner.vptx_daily_context import MAX_CACHE_BYTES, day, validate
            source=args.daily_context.resolve()
            if any(source.is_relative_to(Path(root)) for root in ("/run","/opt/Algo-Trading","/var/lib/algo-trading","/var/lib/algo-vptx-eod")) or not source.is_file():
                raise ValueError("daily context must be a detached regular file")
            with source.open("rb") as stream:
                raw=stream.read(MAX_CACHE_BYTES+1)
            if len(raw)>MAX_CACHE_BYTES:
                raise ValueError("oversized daily context")
            daily_snapshot=json.loads(raw)
            daily_snapshot=validate(daily_snapshot,day(daily_snapshot["for_session"]))
        out=detached_output(args.output) if args.output else None
        trace_out=detached_output(args.trace_output) if args.trace_output else None
        if out is not None and out==trace_out:
            raise ValueError("report and trace must be different files")
        with ExitStack() as stack:
            record=None
            if trace_out:
                stream=stack.enter_context(tempfile.NamedTemporaryFile(mode="wb",dir=trace_out.parent))
                digest=sha256()
                def record(obj):
                    encoded=json.dumps(obj,separators=(",",":"),allow_nan=False).encode()+b"\n"
                    stream.write(encoded)
                    digest.update(encoded)
            report=run(args.journals,max_rows=args.max_rows,warmup=args.warmup,move_bps=args.move_bps,
                       cost=args.cost_points,holdout_from=args.holdout_from,trace=record,
                       compare_futures_intelligence=args.compare_futures_intelligence,daily_snapshot=daily_snapshot)
            if daily_snapshot is not None:
                report['daily_context_study']['snapshot_sha256']=sha256(raw).hexdigest()
            if trace_out:
                stream.flush()
                os.fsync(stream.fileno())
                report["trace"]={"file":trace_out.name,"sha256":digest.hexdigest(),"bytes":stream.tell()}
            data=json.dumps(report,indent=2,allow_nan=False)+"\n"
            # Publish only after the complete replay and input recheck succeed.
            # A hard link prevents replacing an existing user artifact.
            if trace_out:os.link(stream.name,trace_out)
            if out:
                with tempfile.NamedTemporaryFile(mode="w",dir=out.parent) as report_file:
                    report_file.write(data)
                    report_file.flush()
                    os.fsync(report_file.fileno())
                    os.link(report_file.name,out)
                print(f"Positioning research report: {out}")
            else:print(data,end="")
        return 0
    except (OSError,sqlite3.Error,ValueError,KeyError,TypeError,OverflowError,RecursionError) as exc:
        print(f"Positioning replay failed: {exc}",file=sys.stderr)
        return 1


if __name__=="__main__":
    raise SystemExit(main())
