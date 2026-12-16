#!/usr/bin/env python3
"""Read-only, bounded compression test on actual journal bytes; never a backup."""
import argparse
from contextlib import contextmanager
import datetime as dt
import fcntl
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import shutil
import sqlite3
import stat
import subprocess
import tempfile
import time
from zoneinfo import ZoneInfo

BASE = Path("/opt/Algo-Trading/backend")
LOCK = Path("/var/lib/algo-drive-snapshot/worker.lock")
IST = ZoneInfo("Asia/Kolkata")
MIB = 1024**2
PATTERN = re.compile(r"shared_index_observations_\d{4}_\d{2}_\d{2}\.sqlite3\Z")
METHODS = ("gzip-1", "gzip-6", "zstd-1", "zstd-3", "zstd-6")


def cpu_time():
    own = resource.getrusage(resource.RUSAGE_SELF)
    children = resource.getrusage(resource.RUSAGE_CHILDREN)
    return own.ru_utime + own.ru_stime + children.ru_utime + children.ru_stime


def identity(path):
    st = path.lstat()
    if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1:
        raise ValueError("unsafe source component")
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def snapshot_id(path):
    result = {}
    for suffix in ("", "-wal", "-journal"):
        try:
            value = identity(Path(str(path) + suffix))
        except FileNotFoundError:
            if not suffix:
                raise
            continue
        if suffix == "-journal":
            raise ValueError("rollback journal present; retry when stable")
        result[suffix] = value
    return result


def windows(size, block, count):
    """Evenly distributed non-overlapping windows, aligned to 4 KiB."""
    if size <= block:
        return [(0, size)] if size else []
    count = min(count, max(1, size // block))
    if count == 1:
        return [(0, min(block, size))]
    return [
        (((size - block) * i // (count - 1)) // 4096 * 4096, block)
        for i in range(count)
    ]


def codec(name, data, zstd):
    kind, level = name.split("-")
    start, cpu = time.monotonic(), cpu_time()
    if kind == "gzip":
        encoded = gzip.compress(data, compresslevel=int(level), mtime=0)
    else:
        encoded = subprocess.run(
            [zstd, "-" + level, "-T1", "-q", "-c"],
            input=data, stdout=subprocess.PIPE, check=True, timeout=90,
        ).stdout
    comp_wall, comp_cpu = time.monotonic() - start, cpu_time() - cpu
    start, cpu = time.monotonic(), cpu_time()
    if kind == "gzip":
        decoded = gzip.decompress(encoded)
    else:
        decoded = subprocess.run(
            [zstd, "-d", "-T1", "-q", "-c"],
            input=encoded, stdout=subprocess.PIPE, check=True, timeout=90,
        ).stdout
    dec_wall, dec_cpu = time.monotonic() - start, cpu_time() - cpu
    if len(decoded) != len(data) or hashlib.sha256(decoded).digest() != hashlib.sha256(data).digest():
        raise ValueError("lossless round trip failed: " + name)
    return len(encoded), comp_wall, comp_cpu, dec_wall, dec_cpu


def benchmark(path, zstd):
    if not PATTERN.fullmatch(path.name):
        raise ValueError("unexpected source name")
    expected = snapshot_id(path)
    totals = {method: dict(compressed=0, raw=0, encode_wall=0.0,
                          encode_cpu=0.0, decode_wall=0.0, decode_cpu=0.0,
                          projected_bytes=0.0) for method in METHODS}
    samples = []
    for suffix, stamp in expected.items():
        size = stamp[2]
        if not size:
            continue
        block, count = (4*MIB, 8) if not suffix else (MIB, 4)
        parts = windows(size, block, count)
        path_component = Path(str(path) + suffix)
        fd = os.open(path_component, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            def fd_id():
                st = os.fstat(fd)
                return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns
            if fd_id() != stamp:
                raise ValueError("source changed before sampling")
            component_raw = 0
            compressed = dict.fromkeys(METHODS, 0)
            for offset, length in parts:
                data = os.pread(fd, length, offset)
                if len(data) != length:
                    raise ValueError("short sample read")
                component_raw += len(data)
                # Interleave codecs on the same source sample.
                for method in METHODS:
                    n, ew, ec, dw, dc = codec(method, data, zstd)
                    compressed[method] += n
                    t = totals[method]
                    t["compressed"] += n
                    t["raw"] += len(data)
                    t["encode_wall"] += ew
                    t["encode_cpu"] += ec
                    t["decode_wall"] += dw
                    t["decode_cpu"] += dc
            if fd_id() != stamp:
                raise ValueError("source changed during sampling")
        finally:
            os.close(fd)
        for method in METHODS:
            totals[method]["projected_bytes"] += size * compressed[method] / component_raw
        samples.append(dict(component=suffix or "database", bytes=size,
                            sampled_bytes=component_raw, windows=len(parts)))
    if snapshot_id(path) != expected:
        raise ValueError("source changed during benchmark; retry")
    raw_total = sum(info["bytes"] for info in samples)
    if not raw_total:
        raise ValueError("empty source")
    for method, t in totals.items():
        t["projected_bytes"] = round(t["projected_bytes"])
        t["estimated_reduction_pct"] = round(100*(1-t["projected_bytes"]/raw_total), 2)
        t["encode_mib_per_cpu_s"] = round(t["raw"]/MIB/max(t["encode_cpu"],1e-6),2)
        t["decode_mib_per_cpu_s"] = round(t["raw"]/MIB/max(t["decode_cpu"],1e-6),2)
        for key in ("encode_wall","encode_cpu","decode_wall","decode_cpu"):
            t[key] = round(t[key], 4)
    return dict(database=path.name, source_bytes=raw_total, samples=samples,
                sample_bytes=sum(x["sampled_bytes"] for x in samples),
                tested_at=dt.datetime.now(IST).isoformat(), roundtrip="PASS",
                projection_only=True, results=totals)


@contextmanager
def off_market_lock():
    # Keep benchmark independent of the actual archive and retention work.
    now = dt.datetime.now(IST)
    if 8 <= now.hour < 16:
        raise RuntimeError("BENCHMARK_DEFERRED market/pre-open window")
    with LOCK.open("rb") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("BENCHMARK_DEFERRED backup/retention still running") from exc
        yield


def self_test(zstd):
    with tempfile.TemporaryDirectory() as directory:
        p = Path(directory) / "shared_index_observations_2026_12_16.sqlite3"
        conn = sqlite3.connect(p)
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA wal_autocheckpoint=0")
            conn.execute("CREATE TABLE data_catalog(raw BLOB)")
            conn.executemany("INSERT INTO data_catalog VALUES(?)",
                             [(b"NIFTY"*1000 + os.urandom(512),) for _ in range(128)])
            conn.commit()
            assert Path(str(p)+"-wal").stat().st_size > 0
            result = benchmark(p, zstd)
            assert result["roundtrip"] == "PASS"
            assert len(result["samples"]) == 2
            assert set(result["results"]) == set(METHODS)
            assert result["sample_bytes"] <= 36*MIB
            for method, values in result["results"].items():
                assert values["raw"] == result["sample_bytes"], method
                assert values["compressed"] > 0, method
            assert windows(100*MIB,4*MIB,8)[-1] == (96*MIB,4*MIB)
            assert windows(128,4*MIB,8) == [(0,128)]
            offsets = windows(25*MIB,4*MIB,8)
            assert all(b[0] >= a[0]+a[1] for a,b in zip(offsets,offsets[1:]))
            print("COMPRESSION_SELF_TEST_PASS")
        finally:
            conn.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=dt.date.fromisoformat)
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    zstd = shutil.which("zstd")
    if not zstd:
        raise SystemExit("ZSTD_UNAVAILABLE: install the zstd package before benchmarking")
    if args.self_test:
        self_test(zstd)
        return
    with off_market_lock():
        if args.date:
            p = BASE / ("shared_index_observations_" + args.date.strftime("%Y_%m_%d") + ".sqlite3")
        else:
            entries = sorted(x for x in BASE.iterdir() if PATTERN.fullmatch(x.name))
            if not entries:
                raise ValueError("no daily journal")
            p = entries[-1]
        result = benchmark(p,zstd)
        print("COMPRESSION_BENCHMARK_VERIFIED")
        print("SOURCE",result["database"], "SIZE_MiB",round(result["source_bytes"]/MIB,2),
              "SAMPLE_MiB",round(result["sample_bytes"]/MIB,2))
        print("METHOD        SAMPLE_MiB  EST_FILE_MiB  REDUCTION_%  ENCODE_MiB_CPU_s  DECODE_MiB_CPU_s")
        for method,t in result["results"].items():
            print(f"{method:<12} {t['compressed']/MIB:10.2f} {t['projected_bytes']/MIB:13.2f} "
                  f"{t['estimated_reduction_pct']:12.2f} {t['encode_mib_per_cpu_s']:17.2f} {t['decode_mib_per_cpu_s']:17.2f}")
        print("ROUNDTRIP_PASS_ALL; projected sizes are estimates from sampled bytes.")
        print(json.dumps(result,sort_keys=True))


if __name__ == "__main__":
    main()
