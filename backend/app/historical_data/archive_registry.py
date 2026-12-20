"""Read-only cross-format inventory. Discovery never grants replay eligibility."""
from collections import defaultdict
from datetime import date, timedelta
import json
import re
import time

from app.backtesting.drive_parquet import _transfer
from app.backtesting.journal_schedule import schedule_hint

ROOT = "gdrive:AlgoTrading-Historical"
DB = r"shared_index_observations_(\d{4}_\d{2}_\d{2})\.sqlite3"
SHA = r"[a-f0-9]{64}"


def calendar(start, end):
    first, last = map(date.fromisoformat, (start, end))
    n = (last - first).days + 1
    if first.isoformat() != start or last.isoformat() != end or not 1 <= n <= 366:
        raise ValueError("expected 1 to 366 ISO calendar days")
    for i in range(n):
        d = first + timedelta(days=i)
        yield d.isoformat(), schedule_hint(d)


def inventory(files, start, end):
    sessions = {d: dict(schedule=kind, objects=[], coverage="UNKNOWN")
                for d, kind in calendar(start, end)}
    unknown, paths = [], set()
    groups = defaultdict(set)
    for f in files:
        path, size = f["Path"], f["Size"]
        if (not path or path in paths or type(size) is not int or size < 0
                or any(p in ("", ".", "..") for p in path.split("/"))):
            raise ValueError("invalid or duplicate Drive entry")
        paths.add(path)
        kind, *tail = path.split("/")
        physical = re.fullmatch(r"physical-snapshots-v[12]/" + DB +
                                r"/([a-f0-9]{32})/([^/]+)", path)
        old = re.fullmatch(r"(?:online-snapshots-v1|closed-journals-v1/[a-f0-9]{32})/" +
                           DB + rf"/({SHA})-[a-f0-9]+(?:\.sqlite3)?\.gz", path)
        research = re.fullmatch(rf"journal-parquet-v1/(\d{{4}}-\d{{2}}-\d{{2}})/({SHA})/({SHA})\.(parquet|manifest.json)", path)
        ticks = re.fullmatch(r"VPTX-(\d{8})-\d+/ticks\.gz\.\d+", path)
        if physical or old:
            day, snapshot = (physical or old).groups()[:2]
            day = day.replace("_", "-")
        elif research:
            day, snapshot = research.groups()[:2]
        elif ticks:
            day, snapshot = ticks[1], kind
            kind = "VPTX"
        else:
            # A day-of-month in VPTX-OPT is insufficient to assign a date.
            unknown.append(path)
            continue
        day = date.fromisoformat(day).isoformat()
        if day not in sessions:
            continue
        obj = dict(path=path, size=size, format=kind, snapshot=snapshot,
                   sha256=(f.get("Hashes") or {}).get("sha256"), verified=False)
        sessions[day]["objects"].append(obj)
        if physical or research:
            groups[path.rsplit("/", 1)[0]].add(tail[-1])
    for item in sessions.values():
        for obj in item["objects"]:
            path = obj["path"]
            folder, name = path.rsplit("/", 1)
            if obj["format"].startswith("physical-"):
                db = path.split("/")[1]
                ext = ".gz" if obj["format"].endswith("1") else ".zst"
                obj["paired"] = {"manifest.json", db + ext} <= groups[folder]
            elif obj["format"] == "journal-parquet-v1":
                stem = name.split(".")[0]
                obj["paired"] = {stem+".parquet", stem+".manifest.json"} <= groups[folder]
        item["objects"].sort(key=lambda x: x["path"])
    return dict(sessions=sessions, unassigned=sorted(unknown),
                missing=[d for d, i in sessions.items() if not i["objects"]
                         and i["schedule"] in ("REGULAR", "SPECIAL_SESSION")])


def metadata(command, guard, limit, timeout=180):
    buf = bytearray()

    def add(chunk):
        if len(buf) + len(chunk) > limit:
            raise ValueError("metadata limit exceeded")
        buf.extend(chunk)

    _transfer(command, guard, time.monotonic()+timeout, add)
    return bytes(buf)


def discover(start, end, guard):
    raw = metadata(["rclone", "lsjson", ROOT, "-R", "--files-only", "--hash",
                    "--retries", "1"], guard, 32 << 20)
    result = inventory(json.loads(raw), start, end)
    return result
