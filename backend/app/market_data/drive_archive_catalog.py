"""Explicit sealed-artifact queue and date-indexed verified retrieval.

Local catalog is durable metadata, not permission to retire recorder shards.
"""
from contextlib import closing
from datetime import date, datetime
from pathlib import Path
import re
import sqlite3
from zoneinfo import ZoneInfo
from .drive_archive_transfer import upload_verified, fetch_verified, _digest, _guard

class ArchiveCatalog:
    def __init__(self, database):
        self.database = database
        with closing(self.connect()) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS artifacts(
                day TEXT NOT NULL, name TEXT NOT NULL, digest TEXT NOT NULL,
                size INTEGER NOT NULL, source TEXT NOT NULL,
                verified INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(day,name))""")

    def connect(self):
        db = sqlite3.connect(self.database, timeout=5)
        db.execute("PRAGMA synchronous=FULL")
        return db

    def enqueue(self, day, name, source, digest, size):
        if date.fromisoformat(day).isoformat() != day or date.fromisoformat(day) >= datetime.now(ZoneInfo("Asia/Kolkata")).date():
            raise ValueError("only completed previous dates")
        if not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]{0,199}", name):
            raise ValueError("invalid artifact name")
        if not re.fullmatch(r"[0-9a-f]{64}", digest) or type(size) is not int or size <= 0:
            raise ValueError("invalid seal")
        path = Path(source)
        if path.is_symlink() or not path.is_file() or path.stat().st_size != size or _digest(path) != digest:
            raise ValueError("artifact does not match supplied seal")
        values = (day,name,digest,size,str(path.absolute()))
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT day,name,digest,size,source FROM artifacts WHERE day=? AND name=?", (day,name)).fetchone()
            if row is not None and row != values:
                raise ValueError("conflicting archive identity")
            db.execute("INSERT OR IGNORE INTO artifacts(day,name,digest,size,source) VALUES(?,?,?,?,?)", values)

    def sync(self, remote, scratch, limit=8):
        _guard()
        if type(limit) is not int or not 1 <= limit <= 32:
            raise ValueError("invalid batch limit")
        with closing(self.connect()) as db:
            rows = db.execute("SELECT day,name,digest,size,source FROM artifacts WHERE verified=0 ORDER BY day,name LIMIT ?", (limit,)).fetchall()
        for day,name,digest,size,source in rows:
            upload_verified(remote, source, digest, size, scratch)
            with closing(self.connect()) as db, db:
                db.execute("UPDATE artifacts SET verified=1 WHERE day=? AND name=? AND digest=?", (day,name,digest))
        return len(rows)

    def fetch(self, remote, day, name, destination):
        _guard()
        with closing(self.connect()) as db:
            row = db.execute("SELECT digest,size FROM artifacts WHERE day=? AND name=? AND verified=1", (day,name)).fetchone()
        if row is None:
            raise FileNotFoundError("verified artifact not indexed")
        return fetch_verified(remote, row[0], destination, row[1])
