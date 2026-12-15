"""Off-market bounded recorded qualification, using explicit operator segments.

Read SQLite committed rows, replay temporary standalone copies, return only
research metrics. Never infer active ATM roster, owner boundaries or acceptance.
"""
from contextlib import closing
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import urlopen
import argparse
import hashlib
import json
import shutil
import sqlite3

from .early_impulse_recorded_sample import _copy_range, MAX_RANGE, MAX_ROWS, IST
from .early_impulse_acceptance import replay_manifest
from .early_impulse_structure import validate_structure

MAX_SEGMENTS=8
MAX_COPY_BYTES=512*1024**2
MIN_FREE_BYTES=4*1024**3

def qualify(spec, *, source_root, work):
    if (type(spec) is not dict or spec.get("dataset_kind")!="recorded"
            or spec.get("compare_confirmation_only") is not True
            or type(spec.get("segments")) is not list
            or not 4<=len(spec["segments"])<=MAX_SEGMENTS):
        raise ValueError("explicit recorded paired qualification segments required")
    source_root=Path(source_root).resolve(strict=True)
    work=Path(work).resolve(strict=True)
    if not source_root.is_dir() or not work.is_dir() or source_root==work:
        raise ValueError("separate source and temporary work directories required")
    groups=set()
    plans=[]
    today=datetime.now(IST).date().isoformat()
    for segment in spec["segments"]:
        if type(segment) is not dict or segment.get("owner_boundary_verified") is not True:
            raise ValueError("operator verified owner/ATM boundary required")
        u,part=segment.get("underlying"),segment.get("partition")
        if u not in ("NIFTY","BANKNIFTY") or part not in ("development","holdout"):
            raise ValueError("invalid recorded partition")
        groups.add((part,u))
        structure=validate_structure(segment.get("structure_context"))
        if structure["for_session"]>=today:
            raise ValueError("only completed prior trading sessions")
        lo,hi=segment.get("start_sequence"),segment.get("end_sequence")
        if type(lo) is not int or type(hi) is not int or not 0<lo<=hi or hi-lo+1>MAX_RANGE:
            raise ValueError("invalid bounded sequence range")
        name=segment.get("journal")
        if type(name) is not str or Path(name).name!=name:
            raise ValueError("source shard basename required")
        src=(source_root/name).resolve(strict=True)
        if src.parent!=source_root or not src.is_file():
            raise ValueError("source shard outside root")
        if not segment.get("option_pair") or not segment.get("research_option_roster"):
            raise ValueError("explicit ATM pair and research roster required")
        plans.append((segment,src,lo,hi))
    if len(groups)!=4:
        raise ValueError("both indices and both partitions required")
    # Reuse one copied range when both indices use it. Every input is exact;
    # no truncation, filtering, sequence renumbering or partial success.
    copies={}
    total=0
    segments=[]
    with TemporaryDirectory(prefix="impulse-qualification-",dir=work) as tmp:
        directory=Path(tmp)
        for segment,src,lo,hi in plans:
            key=(src,lo,hi)
            if key not in copies:
                if shutil.disk_usage(directory).free<MIN_FREE_BYTES+MAX_COPY_BYTES-total:
                    raise ValueError("insufficient disk headroom for qualification")
                dest=directory/f"range-{len(copies)}.sqlite"
                with closing(sqlite3.connect(src.as_uri()+"?mode=ro",uri=True,timeout=2)) as conn:
                    conn.execute("PRAGMA query_only=ON")
                    conn.execute("BEGIN")
                    # Full bounded range includes all instruments and gaps.
                    summary,_=_copy_range(conn,dest,lo,hi,0)
                    conn.rollback()
                total+=dest.stat().st_size
                if total>MAX_COPY_BYTES:
                    raise ValueError("temporary copy budget exceeded")
                with dest.open("rb") as handle:
                    digest=hashlib.file_digest(handle,"sha256").hexdigest()
                copies[key]=(dest.name,digest,summary["sequence_rows"])
            name,digest,n=copies[key]
            clean={k:v for k,v in segment.items() if k!="owner_boundary_verified"}
            clean.update(journal=name,sha256=digest)
            segments.append(clean)
        report=replay_manifest({**spec,"segments":segments},directory=directory)
        return {"status":"RECORDED_RESEARCH_REPORT_NOT_DEPLOYMENT_APPROVAL",
                "copy_count":len(copies),"temporary_bytes":total,
                "confirmation_comparison":report["confirmation_comparison"],
                "unified_research":[{"id":s["id"],"underlying":s["underlying"],
                    "partition":s["partition"],"evidence":s["candidate_replay"]["unified_research"]}
                    for s in report["segments"]],
                "live_accuracy_verified":False,"automatic_activation_allowed":False}

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest",required=True,type=Path)
    parser.add_argument("--source-root",required=True,type=Path)
    parser.add_argument("--work",required=True,type=Path)
    args=parser.parse_args()
    if args.manifest.stat().st_size>256*1024:
        raise SystemExit("MANIFEST_TOO_LARGE")
    # Existing local health endpoint only. No broker calls or runtime changes.
    with urlopen("http://127.0.0.1:8000/api/v1/market-data/live-health",timeout=5) as response:
        if json.load(response).get("market_session")!="CLOSED":
            raise SystemExit("MARKET_NOT_CONFIRMED_CLOSED")
    spec=json.loads(args.manifest.read_text(encoding="utf-8"))
    print(json.dumps(qualify(spec,source_root=args.source_root,work=args.work),
                     sort_keys=True,allow_nan=False))

if __name__=="__main__":
    main()
