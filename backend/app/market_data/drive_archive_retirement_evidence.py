"""Candidate retirement evidence, isolated from the live replay ledger.

This is not a retirement authorization. No roster mutation or file deletion.
"""
import re
import sqlite3
from contextlib import closing

def record_candidate(database, *, stream, shard, identity, artifact_sha256, seal_sha256, receipt_sha256):
    if not re.fullmatch(r"[0-9a-f]{32}",stream):
        raise ValueError("invalid stream")
    if not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]{0,254}",shard):
        raise ValueError("invalid shard")
    if len(identity)!=3 or any(type(x) is not int or x<0 for x in identity) or identity[1]==0:
        raise ValueError("invalid identity")
    for digest in (artifact_sha256,seal_sha256,receipt_sha256):
        if not re.fullmatch(r"[0-9a-f]{64}",digest):
            raise ValueError("invalid digest")
    values=(stream,shard,*identity,artifact_sha256,seal_sha256,receipt_sha256)
    with closing(sqlite3.connect(database,timeout=5)) as db, db:
        db.execute("PRAGMA synchronous=FULL")
        db.execute("""CREATE TABLE IF NOT EXISTS retirement_candidates(
            stream TEXT NOT NULL, shard TEXT NOT NULL, device INTEGER NOT NULL,
            inode INTEGER NOT NULL, proof_floor INTEGER NOT NULL,
            artifact_sha256 TEXT NOT NULL, seal_sha256 TEXT NOT NULL,
            receipt_sha256 TEXT NOT NULL, PRIMARY KEY(stream,shard))""")
        db.execute("BEGIN IMMEDIATE")
        old=db.execute("SELECT * FROM retirement_candidates WHERE stream=? AND shard=?",(stream,shard)).fetchone()
        if old is not None and old!=values:
            raise ValueError("conflicting retirement evidence")
        db.execute("INSERT OR IGNORE INTO retirement_candidates VALUES(?,?,?,?,?,?,?,?)",values)
    return {"state":"CANDIDATE_ONLY","deletion_allowed":False}
