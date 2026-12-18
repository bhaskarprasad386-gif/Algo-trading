"""Separate, non-deleting process. Runs only after the owner releases a handle."""
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import sys
import shutil

sys.path.insert(0, str(Path(__file__).resolve().parent))
import retire as r


def prepare(name, morning=False, daily=False):
    if morning:
        now = dt.datetime.now(r.IST)
        r.require((daily or now.weekday()<5) and (6,45)<=(now.hour,now.minute)<(8,14),"outside preparation")
    else:
        r.window()
    paths = r.inventory()
    p = r.BASE / name
    r.require(p in paths[1:], "not a previous day")
    stamp = r.closed_identity(p)
    with r.ro(paths[0]) as newer:
        r.require(newer.execute("select 1 from data_catalog where source='shared-index-runner' and timeframe='tick' limit 1").fetchone(), "empty latest")
    # No full-size staging copy: the catalog already released the shard.
    # It must stay closed and byte-identical throughout integrity and readback.
    r.require(shutil.disk_usage(r.STATE).free > 512*1024**2, "insufficient scratch for evidence")
    with r.ro(p, True) as src:
        src.execute("PRAGMA cache_size=-8192")
        r.require(not src.execute("SELECT 1 FROM sqlite_master WHERE name IN "
                  "('shared_replay_receipt_meta','shared_replay_receipts','shared_replay_receipt_insert')").fetchone(),
                  "receipt history protected")
        r.require(src.execute("PRAGMA integrity_check(1)").fetchone() == ("ok",), "integrity")
        rows, high, valid = src.execute("""SELECT count(*),max(sequence),sum(CASE WHEN
            source='shared-index-runner' AND timeframe='tick' AND typeof(sequence)='integer'
            AND sequence>0 THEN 1 ELSE 0 END) FROM data_catalog""").fetchone()
        r.require(rows and rows == valid, "empty or mixed shard")
    current = None
    if daily:
        r.require(morning and paths[0].name == now.strftime("shared_index_observations_%Y_%m_%d.sqlite3"),
                  "missing current shard")
        current = list(r.file_id(paths[0])[:2])
        with r.ro(paths[0]) as newer:
            r.require(newer.execute("select 1 from data_catalog where source='shared-index-runner' "
                                    "and timeframe='tick' and sequence>? limit 1",(high,)).fetchone(),
                      "current journal not ahead")
    stream, consumers = r.controls(high)
    if daily:
        r.require(consumers == ("iv-skew-flip-banknifty_monthly","iv-skew-flip-nifty_weekly"),
                  "unexpected consumers")
    r.require(r.closed_identity(p) == stamp, "changed during audit")
    key = None
    if morning and os.path.lexists(r.STATE / "evidence.sqlite3"):
        # Reuse only a byte-identical closed main file. A checkpoint that
        # merged a WAL changes the stamp and requires a fresh closed copy.
        from morning_physical_evidence import verify_physical_evidence
        evidence = verify_physical_evidence(p, r.STATE / "evidence.sqlite3", expected_rows=rows)
        if evidence["ok"]:
            r.require(evidence["stamp"] == {"": list(stamp)} and
                      set(evidence["verified"]) == {"main"}, "not a closed main archive")
            key = evidence["manifest"]
            sha = evidence["verified"]["main"]["sha256"]
        else:
            r.require(evidence["reason"] == "NO_EXACT_PHYSICAL_RECEIPT",
                      "physical archive verification failed: " + evidence["reason"])
    if key is None:
        with p.open("rb") as src:
            sha = hashlib.file_digest(src, "sha256").hexdigest()
        r.require(r.closed_identity(p) == stamp, "changed during hashing")
        key = f"{r.REMOTE}/{stream}/{name}/{sha}-{os.urandom(12).hex()}.gz"
        if daily:
            os.environ["ALGO_DAILY_DRIVE_IPV4"] = "1"
        r.verify_remote(p, key, stamp[2], sha)
    r.require(r.controls(high) == (stream, consumers), "control change")
    r.require(r.inventory()[0] == paths[0] and r.closed_identity(p) == stamp, "changed during readback")
    return dict(name=name, today=current, identity=stamp, sha256=sha, rows=rows, high=high,
                stream=stream, consumers=consumers, key=key, verified=True,
                verified_at=dt.datetime.now(r.IST).isoformat())


if __name__ == "__main__":
    print(json.dumps(prepare(sys.argv[1], sys.argv[2:] in (["--morning"],["--daily"]), sys.argv[2:]==["--daily"])))
