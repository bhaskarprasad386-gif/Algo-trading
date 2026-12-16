"""Read-only retention assessment. Never grants permission to unlink a shard."""
from contextlib import closing
from pathlib import Path
import sqlite3
from .shared_replay_roster import read_roster, ARCHIVES

def assess_retention(ledger, catalog, stream):
    path=Path(ledger).resolve(strict=True)
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=2)) as db:
        db.execute("BEGIN")
        roster=read_roster(db,stream)
        if roster is None or not roster[0]:
            raise ValueError("healthy replay roster required")
        exists=db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(ARCHIVES,)).fetchone()
        copies=db.execute(f"SELECT shard_name,seal_sha256,artifact_sha256 FROM {ARCHIVES}").fetchall() if exists else []
    with closing(catalog.connect()) as db:
        db.execute("BEGIN")
        result=[]
        for name in sorted(roster[1]):
            matched=False
            for shard,seal,digest in copies:
                if shard!=name:
                    continue
                artifact=name+".archive.sqlite3"
                row=db.execute("SELECT 1 FROM artifacts a JOIN artifacts s ON a.day=s.day WHERE a.name=? AND a.digest=? AND a.verified=1 AND s.name=? AND s.digest=? AND s.verified=1",(artifact,digest,artifact+".seal.json",seal)).fetchone()
                if row:
                    matched=True
                    break
            result.append({"shard":name,"catalog_copy_verified":matched,"deletion_allowed":False,"reason":"ROSTER_RETIREMENT_PROTOCOL_REQUIRED"})
    return result
