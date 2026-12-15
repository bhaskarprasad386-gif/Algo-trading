"""Detached journal reader for positioning research only.

Never instantiate the live journal or its writer. Input files must be closed,
consistent SQLite copies, with no WAL sidecars. Global journal admission
sequence, not exchange timestamp, determines replay order.
"""
from contextlib import ExitStack, closing
from hashlib import sha256
from datetime import date
from heapq import merge
import json
from pathlib import Path
import sqlite3

from app.scanner.vptx_arrival_recovery import JOURNAL_SOURCE, _compact_payload
from .live_engine import SYMBOLS, epoch

MAX_SHARDS = 16
MAX_ROWS = 1_000_000
MAX_PAYLOAD = 128 * 1024
MAX_FILES_BYTES = 8 * 1024**3


def detached_paths(paths):
    paths = [Path(p).resolve(strict=True) for p in paths]
    if not 1 <= len(paths) <= MAX_SHARDS or len(set(paths)) != len(paths):
        raise ValueError("provide 1–16 distinct detached journal copies")
    total = 0
    for path in paths:
        if not path.is_file() or path.stat().st_nlink!=1 or any(Path(str(path)+suffix).exists() for suffix in ("-wal", "-shm", "-journal")):
            raise ValueError("journal copy must be closed, independently copied and have no SQLite sidecars")
        if any(path.is_relative_to(Path(root)) for root in ("/run", "/opt/Algo-Trading", "/var/lib/algo-trading")):
            raise ValueError("copy journal outside production runtime directories first")
        total += path.stat().st_size
    if total > MAX_FILES_BYTES:
        raise ValueError("detached corpus exceeds 8 GiB")
    return paths


def file_identity(path):
    digest = sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024*1024), b""):
            digest.update(chunk)
    return {"file":path.name,"bytes":path.stat().st_size,"sha256":digest.hexdigest()}


def ordered_rows(paths, max_rows, report):
    """Streaming k-way merge with strict global sequence and payload integrity.

    Stops at the configured limit, explicitly recording truncation. Missing
    sequence values or conflicting/copy-duplicate sequences fail the study;
    missing sequence numbers are diagnostic because allocations may have gaps.
    """
    if type(max_rows) is not int or not 1 <= max_rows <= MAX_ROWS:
        raise ValueError("max_rows outside 1–1000000")
    with ExitStack() as stack:
        iterators = []
        for path in paths:
            db = stack.enter_context(closing(sqlite3.connect(path.as_uri()+"?mode=ro&immutable=1",uri=True)))
            db.execute("PRAGMA query_only=ON")
            db.execute("PRAGMA cache_size=-1024")
            # Limit row bytes before passing raw payload to Python.
            cursor = db.execute("""SELECT sequence, instrument, timestamp_ns,
                    CASE WHEN length(payload_json)<=? THEN payload_json END,payload_hash
                    FROM data_catalog WHERE source=? AND timeframe='tick'
                    ORDER BY sequence LIMIT ?""", (MAX_PAYLOAD,JOURNAL_SOURCE,max_rows+1))
            iterators.append(iter(cursor))
        previous = 0
        for seq, instrument, stamp, raw, digest in merge(*iterators,key=lambda x: x[0] if type(x[0]) is int else -1):
            if type(seq) is not int or seq <= previous or type(stamp) is not int or not 0 < stamp < 10**19:
                raise ValueError("journal sequence or timestamp corrupt/ambiguous")
            if report["rows"] >= max_rows:
                report["truncated"] = True
                break
            if previous:
                report["sequence_gaps"] += seq-previous-1
            else:
                report["first_sequence"] = seq
            previous = seq
            report["last_sequence"] = seq
            report["rows"] += 1
            if not isinstance(raw,str) or len(raw.encode())>MAX_PAYLOAD or sha256(raw.encode()).hexdigest() != digest:
                raise ValueError("journal payload hash mismatch or oversized payload")
            payload = json.loads(raw)
            if not isinstance(payload,dict):
                raise ValueError("invalid journal payload")
            symbol,kind = payload.get("underlying"),payload.get("instrument_type")
            symbol = symbol.upper() if isinstance(symbol,str) else None
            if symbol not in SYMBOLS or kind not in ("index","future"):
                report["outside_scope"] += 1
                continue
            parts = [payload.get(k) for k in ("exchange","segment","token")]
            if (not all(isinstance(p,str) and p.strip() for p in parts) or
                    ":".join(p.strip() for p in parts) != instrument or
                    type(payload.get("timestamp_ns")) is not int or payload["timestamp_ns"] != stamp):
                raise ValueError("journal instrument/source identity mismatch")
            row = _compact_payload(instrument,stamp,payload)
            if ((row["session"] is not None and (not isinstance(row["session"],str) or not row["session"])) or
                    any(row[k] is not None and (type(row[k]) is not int or row[k]<=0)
                        for k in ("received_ns","sequence","timestamp_ns")) or
                    (row["received_ns"] is None and row["sequence"] is None) or
                    (row["sequence"] is not None and row["session"] is None) or
                    (kind=="index" and row["expiry"] is not None) or
                    (kind=="future" and (not isinstance(row["expiry"],str) or
                        date.fromisoformat(row["expiry"]).isoformat()!=row["expiry"])) or
                    epoch(row)[-1] is None):
                raise ValueError("missing trustworthy normalized source identity")
            yield seq,symbol,kind,row
