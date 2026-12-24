"""Optional compressed archive pipeline; original recorder remains untouched."""
from contextlib import closing
from pathlib import Path
from datetime import date, datetime
from zoneinfo import ZoneInfo
import os
import re
import shutil
from .drive_archive_compression import transform
from .drive_archive_transfer import _guard, _digest
from .shared_replay_archive import verify_archive

def enroll_compressed(catalog, sealed_directory, staging, *, limit=1):
    _guard()
    if type(limit) is not int or not 1<=limit<=4:
        raise ValueError("invalid batch limit")
    root=Path(staging).resolve(strict=True)
    count=0
    for artifact in sorted(Path(sealed_directory).glob("*.archive.sqlite3")):
        match=re.fullmatch(r".+_([0-9]{4})_([0-9]{2})_([0-9]{2})\.sqlite3\.archive\.sqlite3",artifact.name)
        if not match:
            continue
        day=date(*map(int,match.groups()))
        if day>=datetime.now(ZoneInfo("Asia/Kolkata")).date():
            continue
        seal_path=artifact.with_suffix(artifact.suffix+".seal.json")
        if not seal_path.is_file():
            continue
        name=artifact.name+".gz"
        with closing(catalog.connect()) as db:
            rows=db.execute("SELECT name FROM artifacts WHERE day=? AND name IN (?,?)",(day.isoformat(),name,seal_path.name)).fetchall()
        if len(rows)==2:
            continue
        seal=verify_archive(artifact)
        if seal.get("roster_verified") is not True or seal.get("source")!=artifact.name.removesuffix(".archive.sqlite3"):
            raise ValueError("invalid roster evidence")
        target=root/name
        if target.exists():
            import tempfile
            try:
                with tempfile.TemporaryDirectory(dir=root) as tmp:
                    transform(target,Path(tmp)/"check",expected_sha256=seal["sha256"],expected_size=seal["size"],max_output_bytes=seal["size"],decompress=True)
            except Exception:
                target.unlink(missing_ok=True)
                transform(artifact,target,expected_sha256=seal["sha256"],expected_size=seal["size"],max_output_bytes=seal["size"]+max(65536,seal["size"]//100))
        else:
            transform(artifact,target,expected_sha256=seal["sha256"],expected_size=seal["size"],max_output_bytes=seal["size"]+max(65536,seal["size"]//100))
        catalog.enqueue(day.isoformat(),name,target,_digest(target),target.stat().st_size)
        catalog.enqueue(day.isoformat(),seal_path.name,seal_path,_digest(seal_path),seal_path.stat().st_size)
        count+=1
        if count>=limit:
            break
    return count

def restore_compressed(catalog, remote, day, name, destination, scratch, *, max_bytes):
    import tempfile
    import json
    from .shared_replay_archive import verify_archive
    _guard()
    if not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]{0,180}\.archive\.sqlite3",name):
        raise ValueError("invalid archive name")
    with tempfile.TemporaryDirectory(dir=scratch) as tmp:
        root=Path(tmp)
        seal_path=root/(name+".seal.json")
        catalog.fetch(remote,day,seal_path.name,seal_path)
        if seal_path.stat().st_size>1024*1024:
            raise ValueError("oversize seal")
        seal=json.loads(seal_path.read_bytes())
        if seal["size"]>max_bytes or seal["source"]!=name.removesuffix(".archive.sqlite3"):
            raise ValueError("restore budget or identity mismatch")
        compressed=root/(name+".gz")
        catalog.fetch(remote,day,compressed.name,compressed)
        artifact=root/name
        info=transform(compressed,artifact,expected_sha256=seal["sha256"],expected_size=seal["size"],max_output_bytes=max_bytes,decompress=True)
        verify_archive(artifact)
        # Publish verified artifact atomically into caller-owned destination without double-decompression.
        dest_path=Path(destination)
        dest_path.parent.mkdir(parents=True,exist_ok=True)
        stage_dest=dest_path.with_name(f".{dest_path.name}.{os.getpid()}.tmp")
        try:
            shutil.copyfile(artifact,stage_dest)
            os.replace(stage_dest,dest_path)
        finally:
            stage_dest.unlink(missing_ok=True)
        return info
