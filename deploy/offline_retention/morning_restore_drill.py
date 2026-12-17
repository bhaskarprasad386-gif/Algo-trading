"""Restore a pinned physical snapshot away from live data. Default: verify and discard."""
import argparse
from contextlib import closing
import datetime as dt
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import subprocess
import tempfile
import time

spec = importlib.util.spec_from_file_location("physical", Path(__file__).with_name("morning_physical_evidence.py"))
physical = importlib.util.module_from_spec(spec)
spec.loader.exec_module(physical)
ROOT = Path("/var/lib/algo-drive-restore")
RESERVE = 2 * 1024**3
LIMIT = 16 * 1024**3
KEY = re.compile(re.escape(physical.PREFIX) +
                 r"([12])/(shared_index_observations_(\d{4}_\d{2}_\d{2})\.sqlite3)/([a-f0-9]{32})/manifest\.json")


def require(value, reason):
    if not value:
        raise ValueError(reason)


def plan(key, digest, fetch):
    match = KEY.fullmatch(key)
    require(match and re.fullmatch("[0-9a-f]{64}", digest), "INVALID_ARCHIVE_REFERENCE")
    version, name, day, run = match.groups()
    dt.datetime.strptime(day, "%Y_%m_%d")
    raw = fetch(key, 60)
    require(isinstance(raw, bytes) and len(raw) <= physical.MAX_MANIFEST and
            hashlib.sha256(raw).hexdigest() == digest, "MANIFEST_DIGEST_MISMATCH")
    data = json.loads(raw.decode("utf-8"), object_pairs_hook=physical._json_pairs)
    require(isinstance(data, dict) and data.get("format") == "sqlite-physical-v" + version,
            "INVALID_FORMAT")
    require(type(data.get("records")) is int and data["records"] > 0, "INVALID_RECORD_COUNT")
    files = data.get("files")
    require(isinstance(files, dict) and set(files) in ({name}, {name, name+"-wal"}), "INVALID_INVENTORY")
    suffixes = ["", "-wal"] if len(files) == 2 else [""]
    result = physical.adapt(Path(name), data, suffixes)
    require(result["ok"], result.get("reason", "INVALID_MANIFEST"))
    receipt = result["receipt"]
    for suffix, entry in receipt["components"].items():
        expected = key.rsplit("/", 1)[0] + "/" + name + suffix + "." + receipt["compression"]
        require(entry["remote"] == expected and entry["bytes"] <= LIMIT, "INVALID_COMPONENT")
    return name, run, data["records"], receipt


def check_db(path, records, deadline, *, standalone):
    uri = path.as_uri() + ("?mode=ro&immutable=1" if standalone else "?mode=rw")
    with closing(sqlite3.connect(uri, uri=True, timeout=1)) as db:
        db.set_progress_handler(lambda: int(time.monotonic() >= deadline), 10000)
        db.execute("pragma trusted_schema=off")
        db.execute("pragma cache_size=-8192")
        db.execute("pragma mmap_size=0")
        db.execute("pragma query_only=on")
        require(db.execute("select type from sqlite_master where name='data_catalog'").fetchone()
                == ("table",), "MISSING_CATALOG")
        if standalone:
            require(db.execute("pragma integrity_check(1)").fetchone() == ("ok",), "SQLITE_INTEGRITY_FAILED")
        actual = db.execute("""select count(*) from data_catalog
            where source='shared-index-runner' and timeframe='tick'""").fetchone()[0]
        require(actual == records, "RESTORED_RECORD_COUNT_MISMATCH")
        if not standalone and Path(str(path)+"-wal").exists():
            db.execute("pragma query_only=off")
            require(db.execute("pragma wal_checkpoint(truncate)").fetchone() == (0,0,0),
                    "CHECKPOINT_FAILED")


def restore(key, digest, *, keep=False, root=ROOT, fetch=physical._read_manifest,
            reader=physical.readback_component, timeout=3600):
    deadline = time.monotonic() + timeout
    name, run, records, receipt = plan(key, digest, fetch)
    root.mkdir(mode=0o700, exist_ok=True)
    info = root.lstat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid()
            and not info.st_mode & 0o077 and root.resolve() == root.absolute(), "UNSAFE_STAGING_ROOT")
    parts = receipt["components"]
    need = sum(x["bytes"] for x in parts.values()) + parts.get("-wal", {}).get("bytes", 0)
    require(shutil.disk_usage(root).free >= need + RESERVE, "INSUFFICIENT_RESTORE_SPACE")
    target = root / (name + "." + run + ".restored.sqlite3")
    if keep:
        require(not os.path.lexists(target), "RESTORE_ALREADY_EXISTS")
    with tempfile.TemporaryDirectory(dir=root, prefix=".drill-") as folder:
        dbpath = Path(folder).absolute() / name
        for suffix in receipt["source_components"]:
            part = parts[suffix]
            remaining = deadline - time.monotonic()
            require(remaining > 0, "RESTORE_TIMEOUT")
            with Path(str(dbpath)+suffix).open("xb") as out:
                result = reader(part["remote"], part["bytes"], part["sha256"],
                                compression=receipt["compression"], timeout=remaining, sink=out)
                require(result.get("ok") is True and result.get("bytes") == part["bytes"]
                        and result.get("sha256") == part["sha256"], "READBACK_FAILED_" + (suffix or "main"))
                out.flush()
                os.fsync(out.fileno())
            require(shutil.disk_usage(root).free >= RESERVE, "RESTORE_RESERVE_EXHAUSTED")
        check_db(dbpath, records, deadline, standalone=False)
        require(not any(os.path.lexists(str(dbpath)+s) for s in ("-wal","-journal","-shm")),
                "STANDALONE_RESTORE_INCOMPLETE")
        check_db(dbpath, records, deadline, standalone=True)
        require(time.monotonic() < deadline, "RESTORE_TIMEOUT")
        if keep:
            dbpath.chmod(0o400)
            with dbpath.open("rb") as source:
                os.fsync(source.fileno())
            os.link(dbpath, target)
            fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    return {"status": "RESTORE_VERIFIED", "database": name, "records": records,
            "components": len(parts), "path": str(target) if keep else None, "deletion_authorized": False}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest")
    parser.add_argument("sha256", help="independently pinned SHA-256 of the manifest")
    parser.add_argument("--keep", action="store_true", help="retain verified standalone copy in private restore directory")
    args = parser.parse_args()
    try:
        print(json.dumps(restore(args.manifest, args.sha256, keep=args.keep), sort_keys=True))
    except (OSError, ValueError, sqlite3.Error, subprocess.TimeoutExpired) as exc:
        raise SystemExit("RESTORE_BLOCKED " + str(exc)) from None
