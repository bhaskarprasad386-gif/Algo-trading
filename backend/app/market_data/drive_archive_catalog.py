"""Explicit sealed-artifact queue and date-indexed verified retrieval.

Local catalog is durable metadata, not permission to retire recorder shards.
"""
from contextlib import closing
from datetime import date, datetime
from pathlib import Path
import re
import json
import hashlib
import tempfile
import shutil
import sqlite3
import subprocess
from zoneinfo import ZoneInfo
from .drive_archive_transfer import upload_verified, fetch_verified, _digest, _guard, _remote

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

    def bind_remote(self, remote):
        """Prevent verified catalog rows being silently reused with another root."""
        _remote(remote,"0"*64)
        remote=remote.rstrip("/")
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("CREATE TABLE IF NOT EXISTS archive_remote(singleton INTEGER PRIMARY KEY CHECK(singleton=1), root TEXT NOT NULL)")
            row=db.execute("SELECT root FROM archive_remote WHERE singleton=1").fetchone()
            if row is None:
                if db.execute("SELECT 1 FROM artifacts WHERE verified=1 LIMIT 1").fetchone():
                    raise ValueError("legacy verified catalog requires explicit migration")
                db.execute("INSERT INTO archive_remote VALUES(1,?)",(remote,))
            elif row[0]!=remote:
                raise ValueError("archive remote root mismatch")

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
        self.bind_remote(remote)
        if type(limit) is not int or not 1 <= limit <= 32:
            raise ValueError("invalid batch limit")
        with closing(self.connect()) as db:
            rows = db.execute("SELECT day,name,digest,size,source FROM artifacts WHERE verified=0 ORDER BY day,name LIMIT ?", (limit,)).fetchall()
        failures = []
        for day,name,digest,size,source in rows:
            try:
                upload_verified(remote, source, digest, size, scratch)
            except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
                failures.append(exc)
                continue
            with closing(self.connect()) as db, db:
                db.execute("UPDATE artifacts SET verified=1 WHERE day=? AND name=? AND digest=?", (day,name,digest))
        if failures:
            raise failures[0]
        return len(rows)

    def fetch(self, remote, day, name, destination):
        _guard()
        self.bind_remote(remote)
        with closing(self.connect()) as db:
            row = db.execute("SELECT digest,size FROM artifacts WHERE day=? AND name=? AND verified=1", (day,name)).fetchone()
        if row is None:
            raise FileNotFoundError("verified artifact not indexed")
        return fetch_verified(remote, row[0], destination, row[1])

    def export_manifest(self, remote, scratch):
        """Publish a content-addressed catalog snapshot; return recovery receipt."""
        _guard()
        self.bind_remote(remote)
        with closing(self.connect()) as db:
            rows = db.execute("SELECT day,name,digest,size FROM artifacts WHERE verified=1 ORDER BY day,name LIMIT 100001").fetchall()
        if len(rows) > 100000:
            raise ValueError("manifest capacity exceeded")
        payload = json.dumps({"version":1,"artifacts":rows}, separators=(",",":")).encode()
        digest = hashlib.sha256(payload).hexdigest()
        with tempfile.TemporaryDirectory(dir=scratch) as directory:
            path = Path(directory)/"manifest.json"
            path.write_bytes(payload)
            upload_verified(remote,path,digest,len(payload),scratch)
        return {"sha256":digest,"size":len(payload),"records":len(rows)}

    def fetch_range(self, remote, start, end, destination, *, max_bytes):
        """Bounded selective retrieval; completed files survive a later failure."""
        _guard()
        self.bind_remote(remote)
        if date.fromisoformat(start) > date.fromisoformat(end):
            raise ValueError("invalid range")
        if type(max_bytes) is not int or max_bytes <= 0:
            raise ValueError("invalid disk budget")
        root = Path(destination)
        with closing(self.connect()) as db:
            rows = db.execute("SELECT day,name,digest,size FROM artifacts WHERE verified=1 AND day BETWEEN ? AND ? ORDER BY day,name LIMIT 10001",(start,end)).fetchall()
        if len(rows)>10000 or sum(row[3] for row in rows)>max_bytes:
            raise ValueError("range exceeds retrieval budget")
        if shutil.disk_usage(root).free < sum(row[3] for row in rows)+128*1024*1024:
            raise OSError("insufficient scratch space")
        results=[]
        for day,name,digest,size in rows:
            folder=root/day
            folder.mkdir(exist_ok=True)
            if folder.is_symlink():
                raise ValueError("unsafe destination")
            target=folder/name
            if target.exists() or target.is_symlink():
                if target.is_symlink() or not target.is_file() or target.stat().st_size!=size or _digest(target)!=digest:
                    raise ValueError("existing destination mismatch")
            else:
                fetch_verified(remote,digest,target,size)
            results.append(target)
        return results

    def recover_manifest(self, remote, digest, size, scratch):
        """Recover verified index from an independently retained manifest receipt.

        Does not grant deletion rights or assert current remote object availability.
        Each subsequent fetch independently verifies the artifact.
        """
        _guard()
        self.bind_remote(remote)
        if type(size) is not int or not 0 < size <= 32*1024*1024:
            raise ValueError("manifest size outside recovery budget")
        with tempfile.TemporaryDirectory(dir=scratch) as directory:
            path = Path(directory)/"manifest.json"
            fetch_verified(remote,digest,path,size)
            manifest=json.loads(path.read_bytes())
        if not isinstance(manifest,dict) or manifest.get("version")!=1:
            raise ValueError("unsupported manifest")
        rows=manifest.get("artifacts")
        if not isinstance(rows,list) or len(rows)>100000:
            raise ValueError("invalid manifest inventory")
        seen=set()
        for row in rows:
            if not isinstance(row,list) or len(row)!=4:
                raise ValueError("invalid manifest row")
            day,name,checksum,length=row
            if not all(isinstance(x,str) for x in (day,name,checksum)):
                raise ValueError("invalid manifest identity")
            if date.fromisoformat(day).isoformat()!=day or date.fromisoformat(day)>=datetime.now(ZoneInfo("Asia/Kolkata")).date():
                raise ValueError("invalid archive date")
            if not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]{0,199}",name) or not re.fullmatch(r"[0-9a-f]{64}",checksum) or type(length) is not int or not 0<length<=2**63-1:
                raise ValueError("invalid artifact metadata")
            if (day,name) in seen:
                raise ValueError("duplicate manifest identity")
            seen.add((day,name))
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            for day,name,checksum,length in rows:
                existing=db.execute("SELECT digest,size,verified FROM artifacts WHERE day=? AND name=?",(day,name)).fetchone()
                if existing is not None and existing[:2]!=(checksum,length):
                    raise ValueError("manifest conflicts with local catalog")
                if existing is None:
                    db.execute("INSERT INTO artifacts(day,name,digest,size,source,verified) VALUES(?,?,?,?,?,1)",(day,name,checksum,length,""))
                # Do not promote pending local uploads using imported metadata.
        return len(rows)
