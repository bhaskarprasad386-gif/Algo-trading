"""Read-only roster migration planning. No retirement or deletion authority."""
from contextlib import closing
from pathlib import Path
import sqlite3
from .shared_replay_roster import read_roster, ARCHIVES, MAX_SHARDS
from .drive_archive_transfer import _guard

def plan(ledger, catalog, stream):
    _guard()
    with closing(sqlite3.connect(Path(ledger).resolve(strict=True).as_uri()+"?mode=ro",uri=True,timeout=2)) as db:
        db.execute("BEGIN")
        roster=read_roster(db,stream)
        if roster is None or not roster[0]:
            raise ValueError("healthy roster required")
        exists=db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(ARCHIVES,)).fetchone()
        receipts=db.execute(f"SELECT shard_name,seal_sha256,artifact_sha256,logical_sha256,records,max_sequence FROM {ARCHIVES}").fetchall() if exists else []
    by_name={}
    for receipt in receipts:
        by_name.setdefault(receipt[0],[]).append(receipt)
    results=[]
    with closing(catalog.connect()) as db:
        db.execute("BEGIN")
        for name,identity in sorted(roster[1].items()):
            candidates=[]
            artifact=name+".archive.sqlite3"
            for _,seal,digest,logical,records,maximum in by_name.get(name,[]):
                rows=db.execute("""SELECT a.day,a.name,a.digest,a.size FROM artifacts a JOIN artifacts s ON a.day=s.day
                    WHERE a.verified=1 AND s.verified=1 AND s.name=? AND s.digest=?
                    AND ((a.name=? AND a.digest=?) OR a.name=?)""",
                    (artifact+".seal.json",seal,artifact,digest,artifact+".gz")).fetchall()
                for day,filename,checksum,size in rows:
                    candidates.append({"day":day,"name":filename,"sha256":checksum,"size":size,
                        "seal_sha256":seal,"original_sha256":digest,"logical_sha256":logical,
                        "records":records,"max_sequence":maximum,
                        "requires_decompression":filename.endswith(".gz")})
            results.append({"shard":name,"identity":identity,"candidates":candidates,
                            "deletion_allowed":False})
    return {"roster_count":len(results),"roster_capacity":MAX_SHARDS,
            "capacity_warning":len(results)*5>=MAX_SHARDS*4,
            "shards":results,"deletion_allowed":False}
