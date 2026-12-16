"""Bounded off-market archive generation using the canonical offline lease."""
from datetime import date, datetime
from pathlib import Path
import re
import shutil
from zoneinfo import ZoneInfo
from .drive_archive_transfer import _guard
from .shared_replay_archive import archive_shard

def generate_daily(journal, directory, *, limit=1, seconds=300):
    _guard()
    if type(limit) is not int or not 1 <= limit <= 4:
        raise ValueError("invalid daily archive limit")
    base=Path(journal).absolute()
    root=Path(directory).resolve(strict=True)
    if root==base.parent.resolve():
        raise ValueError("archive directory must be separate")
    today=datetime.now(ZoneInfo("Asia/Kolkata")).date()
    pattern=re.compile(re.escape(base.stem)+r"_([0-9]{4})_([0-9]{2})_([0-9]{2})"+re.escape(base.suffix or ".sqlite3"))
    count=0
    for source in sorted(base.parent.glob(base.stem+"_????_??_??"+(base.suffix or ".sqlite3"))):
        match=pattern.fullmatch(source.name)
        if not match or date(*map(int,match.groups()))>=today:
            continue
        if source.is_symlink() or not source.is_file():
            raise ValueError("unsafe journal shard")
        artifact=root/(source.name+".archive.sqlite3")
        seal=artifact.with_suffix(artifact.suffix+".seal.json")
        if artifact.is_file() and seal.is_file():
            continue
        if shutil.disk_usage(root).free < source.stat().st_size*2+128*1024*1024:
            raise OSError("insufficient archive staging space")
        _guard()
        archive_shard(base,source.name,root,seconds=seconds)
        count+=1
        if count>=limit:
            break
    return count
