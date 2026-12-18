"""One-shot rescue of the missed 17 Dec physical snapshot. No retirement."""
from contextlib import closing
import datetime as dt
import fcntl
import importlib.util
import ipaddress
import json
import os
from pathlib import Path
import socket
import sqlite3
import time
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
TARGET = "shared_index_observations_2026_12_17.sqlite3"
spec = importlib.util.spec_from_file_location("snapshot", Path(__file__).resolve().parents[1] / "drive_snapshot.py")
snapshot = importlib.util.module_from_spec(spec)
spec.loader.exec_module(snapshot)


def window(now):
    local = now.astimezone(IST)
    if local.date() < dt.date(2026, 12, 17) or 3 <= local.hour < 22:
        raise RuntimeError("DEFER_TO_2200_0259_IST")


def ipv4_source():
    # Ask the kernel for an actual IPv4 source on the route to Drive.
    for _, _, _, _, peer in socket.getaddrinfo("www.googleapis.com", 443, socket.AF_INET, socket.SOCK_DGRAM):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as route:
            try:
                route.connect(peer)
                address = ipaddress.IPv4Address(route.getsockname()[0])
                if not address.is_unspecified and not address.is_loopback:
                    return str(address)
            except OSError:
                continue
    raise RuntimeError("NO_DRIVE_IPV4_ROUTE")


def rescue(worker, now=lambda: dt.datetime.now(IST), sleep=time.sleep, route=ipv4_source):
    window(now())
    target = worker.BASE / TARGET
    with (worker.STATE / "worker.lock").open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if target not in worker.sources():
            raise RuntimeError("TARGET_MISSING")
        stamp = worker.physical_identity(target)
        if stamp[""][2] + stamp.get("-wal", [0,0,0])[2] < 1024**2:
            raise RuntimeError("UNEXPECTEDLY_SMALL_DEC17_SOURCE")
        sleep(30)
        worker.ensure_identity(target, stamp)
        window(now())
        address = route()
        original = worker.stream_command
        # Use a private module instance. Do not modify host routes or the timer.
        worker.stream_command = lambda: original() + ["--bind", address, "--low-level-retries", "5"]
        try:
            uri = (worker.STATE / "evidence.sqlite3").as_uri() + "?mode=rw"
            with closing(sqlite3.connect(uri, uri=True, timeout=2)) as db:
                db.execute("PRAGMA synchronous=FULL")
                db.execute("PRAGMA trusted_schema=OFF")
                worker.ensure_identity(target, stamp)
                print("RESCUE_STARTED", target.name, "IPv4", flush=True)
                worker.physical_snapshot(target, db)
                worker.ensure_identity(target, stamp)
                row = db.execute("SELECT records,manifest FROM physical_copies WHERE name=? AND stamp=?",
                                 (target.name, json.dumps(stamp,sort_keys=True))).fetchone()
                if not row or type(row[0]) is not int or row[0] <= 1 or not row[1]:
                    raise RuntimeError("DEC17_RECEIPT_REQUIRES_REVIEW")
                print("DEC17_PHYSICAL_RECEIPT", row[0], row[1], flush=True)
                return row
        finally:
            worker.stream_command = original


if __name__ == "__main__":
    os.umask(0o077)
    try:
        rescue(snapshot)
    except Exception as exc:
        raise SystemExit("RESCUE_BLOCKED " + str(exc)) from None
