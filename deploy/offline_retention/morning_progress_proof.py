"""Read-only consumer progress proof. Never authorizes deletion on its own."""
import re
import sqlite3
from pathlib import Path

PREFIX = "shared_index_observations"

def verify_progress(base: Path, high: int):
    """Return structured fail-closed evidence without mutating SQLite."""
    try:
        if type(high) is not int or high <= 0:
            raise ValueError("INVALID_HIGH_WATERMARK")
        ledger = base / (PREFIX + "_arrival_sequence.sqlite3")
        checkpoints = base / (PREFIX + ".sqlite3.consumer-checkpoints.sqlite3")
        for path in (ledger, checkpoints):
            if not path.is_file() or path.is_symlink():
                raise ValueError("MISSING_OR_UNSAFE_CONTROL")
            if any(Path(str(path) + s).exists() for s in ("-wal", "-shm", "-journal")):
                raise ValueError("CONTROL_SIDECAR_PRESENT")
        with sqlite3.connect(ledger.as_uri() + "?mode=ro&immutable=1", uri=True) as db:
            db.execute("pragma query_only=on")
            tables = {row[0] for row in db.execute("select name from sqlite_master where type='table'")}
            if "shared_replay_roster_state" not in tables:
                raise ValueError("ROSTER_UNKNOWN")
            roster = db.execute("select version,healthy from shared_replay_roster_state where singleton=1").fetchone()
            if not roster or roster[1] != 1 or not roster[0]:
                raise ValueError("ROSTER_UNHEALTHY")
            stream_row = db.execute("select stream_id from arrival_stream_identity where singleton=1").fetchone()
            if not stream_row or not isinstance(stream_row[0], str) or not re.fullmatch("[0-9a-f]{32}", stream_row[0]):
                raise ValueError("STREAM_UNKNOWN")
            tail_row = db.execute("select last_sequence from arrival_sequence where source='shared-index-runner' and timeframe='tick'").fetchone()
            if not tail_row or type(tail_row[0]) is not int or tail_row[0] <= high:
                raise ValueError("LEDGER_NOT_AHEAD")
            tail = tail_row[0]
        with sqlite3.connect(checkpoints.as_uri() + "?mode=ro&immutable=1", uri=True) as db:
            db.execute("pragma query_only=on")
            rows = db.execute("select consumer_name,sequence from shared_index_consumer_checkpoints").fetchall()
            if len(rows) < 2 or len({name for name, _ in rows}) != len(rows):
                raise ValueError("CONSUMER_SET_INVALID")
            if any(not isinstance(name, str) or not name or type(seq) is not int or not high <= seq <= tail for name, seq in rows):
                raise ValueError("CONSUMER_BEHIND")
        return {"ok": True, "roster_version": str(roster[0]), "stream": stream_row[0],
                "tail": tail, "consumers": len(rows)}
    except (OSError, sqlite3.Error, ValueError) as exc:
        return {"ok": False, "reason": str(exc)}
