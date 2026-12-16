"""Discover already sealed daily replay copies; never touch live journal files."""
from datetime import date, datetime
from pathlib import Path
import re
from zoneinfo import ZoneInfo
from .shared_replay_archive import verify_archive
from .drive_archive_transfer import _guard, _digest

def enroll_completed(catalog, directory, *, limit=8):
    _guard()
    if type(limit) is not int or not 1 <= limit <= 32:
        raise ValueError("invalid enrollment limit")
    root=Path(directory).resolve(strict=True)
    today=datetime.now(ZoneInfo("Asia/Kolkata")).date()
    count=0
    for artifact in sorted(root.glob("*.archive.sqlite3")):
        match=re.fullmatch(r"(.+)_([0-9]{4})_([0-9]{2})_([0-9]{2})\.sqlite3\.archive\.sqlite3",artifact.name)
        if not match:
            continue
        day=date(*map(int,match.groups()[1:]))
        if day>=today:
            continue
        seal_path=artifact.with_suffix(artifact.suffix+".seal.json")
        if not seal_path.is_file():
            continue
        with catalog.connect() as db:
            existing=db.execute("SELECT count(*) FROM artifacts WHERE day=? AND name IN (?,?)",(day.isoformat(),artifact.name,seal_path.name)).fetchone()[0]
        if existing==2:
            continue
        seal=verify_archive(artifact)
        if seal.get("source")!=artifact.name.removesuffix(".archive.sqlite3"):
            raise ValueError("seal source identity mismatch")
        if seal.get("roster_verified") is not True:
            raise ValueError("archive lacks verified roster evidence")
        catalog.enqueue(day.isoformat(),artifact.name,artifact,seal["sha256"],seal["size"])
        catalog.enqueue(day.isoformat(),seal_path.name,seal_path,_digest(seal_path),seal_path.stat().st_size)
        count+=1
        if count>=limit:
            break
    return count
