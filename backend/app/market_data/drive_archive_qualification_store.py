"""Persist independently qualified readbacks, never authorize deletion."""
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from .drive_archive_qualification import qualify
from .drive_archive_retirement_plan import plan

def qualify_and_record(ledger, catalog, remote, stream, shard, database, scratch, *, max_bytes):
    catalog.bind_remote(remote)
    matches=[row for row in plan(ledger,catalog,stream)["shards"] if row["shard"]==shard]
    if len(matches)!=1 or len(matches[0]["candidates"])!=1:
        raise ValueError("unique retirement candidate required")
    row=matches[0]
    candidate=row["candidates"][0]
    result=qualify(catalog,remote,stream,shard,row["identity"],candidate,scratch,max_bytes=max_bytes)
    if result["state"]!="CLOUD_READBACK_QUALIFIED":
        raise ValueError("readback not qualified")
    # Reject changed evidence during the potentially lengthy network operation.
    current=[r for r in plan(ledger,catalog,stream)["shards"] if r["shard"]==shard]
    if current!=matches:
        raise ValueError("roster evidence changed during qualification")
    payload=json.dumps({"identity":row["identity"],"candidate":candidate},sort_keys=True,separators=(",",":"))
    with closing(sqlite3.connect(database,timeout=5)) as db, db:
        db.execute("PRAGMA synchronous=FULL")
        db.execute("CREATE TABLE IF NOT EXISTS qualified_readbacks(stream TEXT, shard TEXT, remote TEXT, evidence TEXT NOT NULL, checked_at TEXT NOT NULL, PRIMARY KEY(stream,shard,remote))")
        db.execute("BEGIN IMMEDIATE")
        root=remote.rstrip("/")
        old=db.execute("SELECT evidence FROM qualified_readbacks WHERE stream=? AND shard=? AND remote=?",(stream,shard,root)).fetchone()
        if old and old[0]!=payload:
            raise ValueError("conflicting qualified evidence")
        db.execute("INSERT INTO qualified_readbacks VALUES(?,?,?,?,?) ON CONFLICT(stream,shard,remote) DO UPDATE SET checked_at=excluded.checked_at",(stream,shard,root,payload,datetime.now(timezone.utc).isoformat()))
    return result
