"""Separate, non-deleting process. Runs only after the owner releases a handle."""
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import sys
import shutil
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parent))
import retire as r


def prepare(name):
    r.window()
    paths = r.inventory()
    p = r.BASE / name
    r.require(p in paths[1:], "not a previous day")
    stamp = r.closed_identity(p)
    with r.ro(paths[0]) as newer:
        r.require(newer.execute("select 1 from data_catalog where source='shared-index-runner' and timeframe='tick' limit 1").fetchone(), "empty latest")
    r.require(shutil.disk_usage(r.STATE).free > stamp[2] + 3*1024**3, "insufficient scratch")
    with tempfile.TemporaryDirectory(dir=r.STATE) as work:
        copy = Path(work) / "closed.sqlite3"
        shutil.copyfile(p, copy)
        r.require(r.closed_identity(p) == stamp and copy.stat().st_size == stamp[2], "changed during copy")
        with r.ro(copy, True) as src:
            r.require(not src.execute("SELECT 1 FROM sqlite_master WHERE name IN "
                      "('shared_replay_receipt_meta','shared_replay_receipts','shared_replay_receipt_insert')").fetchone(),
                      "receipt history protected")
            r.require(src.execute("PRAGMA integrity_check(1)").fetchone() == ("ok",), "integrity")
            rows, high, valid = src.execute("""SELECT count(*),max(sequence),sum(CASE WHEN
                source='shared-index-runner' AND timeframe='tick' AND typeof(sequence)='integer'
                AND sequence>0 THEN 1 ELSE 0 END) FROM data_catalog""").fetchone()
            r.require(rows and rows == valid, "empty or mixed shard")
        stream, consumers = r.controls(high)
        r.require(r.closed_identity(p) == stamp, "changed during audit")
        with copy.open("rb") as src:
            sha = hashlib.file_digest(src, "sha256").hexdigest()
        with p.open("rb") as src:
            r.require(hashlib.file_digest(src, "sha256").hexdigest() == sha, "local copy mismatch")
        key = f"{r.REMOTE}/{stream}/{name}/{sha}-{os.urandom(12).hex()}.gz"
        r.verify_remote(copy, key, stamp[2], sha)
    r.require(r.controls(high) == (stream, consumers), "control change")
    r.require(r.inventory()[0] == paths[0] and r.closed_identity(p) == stamp, "changed during readback")
    return dict(name=name, identity=stamp, sha256=sha, rows=rows, high=high,
                stream=stream, consumers=consumers, key=key, verified=True,
                verified_at=dt.datetime.now(r.IST).isoformat())


if __name__ == "__main__":
    print(json.dumps(prepare(sys.argv[1])))
