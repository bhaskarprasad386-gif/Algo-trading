"""Off-market export, immutable Drive upload and independent readback.

The capture store stays untouched. No source deletion or automatic backtest.
Use a separately provisioned private rclone config, not the active backup config.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta
import fcntl
import json
import os
import re
from pathlib import Path
import shutil
import subprocess
import tempfile
from zoneinfo import ZoneInfo

from scripts.export_native_iv_receipts import export_receipts
from scripts.verify_native_iv_archive import verify_archive

IST = ZoneInfo("Asia/Kolkata")
REMOTE = "gdrive:AlgoTrading-Historical/native-iv-rest-v1"
BACKUP_LOCK = Path("/var/lib/algo-drive-snapshot/worker.lock")
BACKUP_UNITS = ("algo-drive-snapshot.service", "algo-drive-retry.service")


def archive_day(source, state, day, transfer):
    """transfer(operation, local, remote) must raise on failure."""
    if day >= datetime.now(IST).date():
        raise ValueError("only closed prior dates are supported")
    folder = source / day.isoformat()
    if not folder.exists():
        return {"date": day.isoformat(), "status": "NO_CAPTURE_DIRECTORY"}
    if folder.is_symlink() or not folder.is_dir():
        raise ValueError("invalid capture partition")
    if shutil.disk_usage(state).free < 2 * 1024**3:
        raise ValueError("archive disk reserve reached")
    with tempfile.TemporaryDirectory(dir=state) as tmp:
        root = Path(tmp)
        archive = root / "native-iv.jsonl.gz"
        result = export_receipts(folder, archive, day)
        local = verify_archive(archive, day)
        if not local["receipts"]:
            return {"date": day.isoformat(), "status": "NO_RECEIPTS"}
        key = f"{REMOTE}/{day.isoformat()}/{result['sha256']}/{archive.name}"
        sidecar = archive.with_name(archive.name + ".sha256")
        # Remote object name is content-addressed, never overwritten.
        transfer("upload", archive, key)
        transfer("upload", sidecar, key + ".sha256")
        readback = root / "readback"
        readback.mkdir()
        recovered = readback / archive.name
        transfer("download", recovered, key)
        transfer("download", recovered.with_name(sidecar.name), key + ".sha256")
        remote = verify_archive(recovered, day)
        if remote != local or remote["archive_sha256"] != result["sha256"]:
            raise ValueError("remote readback differs")
        return {**remote, "remote": key, "status": "DRIVE_READBACK_VERIFIED_REST_ONLY"}


def _completion_marker(state, day):
    return state / "verified-days-v1" / (day.isoformat() + ".json")


def _already_verified(state, day, folder):
    marker = _completion_marker(state, day)
    if not marker.is_file() or marker.is_symlink() or marker.stat().st_size > 16384:
        return False
    try:
        proof = json.loads(marker.read_text())
        digest = proof["archive_sha256"]
        return (proof["date"] == day.isoformat() and
                proof["status"] == "DRIVE_READBACK_VERIFIED_REST_ONLY" and
                proof["partition_mtime_ns"] == folder.stat().st_mtime_ns and
                type(proof["receipts"]) is int and proof["receipts"] > 0 and
                isinstance(digest, str) and re.fullmatch(r"[0-9a-f]{64}", digest) is not None and
                proof["remote"] == f"{REMOTE}/{day.isoformat()}/{digest}/native-iv.jsonl.gz")
    except (ValueError, KeyError, TypeError, OSError):
        return False


def pending_day(source, state, today):
    """One closed, newest pending day at a time; no unbounded catch-up run."""
    if not source.is_dir() or source.is_symlink():
        raise ValueError("private capture root required")
    days = []
    for i, folder in enumerate(source.iterdir()):
        if i >= 4096:
            raise ValueError("capture partition inventory limit exceeded")
        try:
            day = date.fromisoformat(folder.name)
        except ValueError:
            continue
        if day.isoformat() != folder.name or day >= today:
            continue
        if folder.is_symlink() or not folder.is_dir():
            raise ValueError("invalid capture partition")
        days.append(day)
    for day in sorted(days, reverse=True):
        if not _already_verified(state, day, source/day.isoformat()):
            return day
    return None


def archive_with_completion(source, state, day, transfer):
    folder = source / day.isoformat()
    before = folder.stat().st_mtime_ns if folder.exists() else None
    result = archive_day(source, state, day, transfer)
    if result["status"] != "DRIVE_READBACK_VERIFIED_REST_ONLY":
        return result
    if folder.stat().st_mtime_ns != before:
        raise ValueError("capture partition changed during archive; retry required")
    marker = _completion_marker(state, day)
    marker.parent.mkdir(mode=0o700, exist_ok=True)
    # No source deletion; this marker is only a scheduler receipt for a
    # previously verified remote copy, not a new remote verification.
    with tempfile.TemporaryDirectory(dir=marker.parent) as tmp:
        staged = Path(tmp) / "receipt.json"
        with staged.open("x") as stream:
            json.dump({**result, "partition_mtime_ns":before},stream,sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(staged,marker)
        fd = os.open(marker.parent,os.O_RDONLY|os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--capture-root", type=Path, required=True)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--rclone-config", type=Path, required=True)
    parser.add_argument("--date", type=date.fromisoformat)
    args = parser.parse_args()
    now = datetime.now(IST)
    if now.hour != 3:
        raise RuntimeError("off-market archive window is 03:00–04:00 IST")
    if not args.rclone_config.is_file() or args.rclone_config.stat().st_mode & 0o077:
        raise ValueError("private rclone config required")

    def transfer(operation, local, remote):
        if datetime.now(IST).hour != 3:
            raise RuntimeError("archive window ended")
        src, dst = (str(local), remote) if operation == "upload" else (remote, str(local))
        cmd = ["rclone", "--config", str(args.rclone_config), "copyto", src, dst,
               "--retries", "1", "--low-level-retries", "1", "--transfers", "1",
               "--checkers", "1", "--timeout", "20s", "--contimeout", "10s"]
        if operation == "upload":
            cmd += ["--immutable"]
        else:
            cmd += ["--max-transfer", "256M", "--cutoff-mode", "hard"]
        subprocess.run(cmd, check=True, timeout=90)

    # Share the existing backup worker's lock; never stop or restart it.
    # Missing lock file is created safely; busy backup remains a hard failure.
    BACKUP_LOCK.parent.mkdir(parents=True, exist_ok=True)
    with BACKUP_LOCK.open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for unit in BACKUP_UNITS:
            state = subprocess.check_output(
                ["systemctl", "show", unit, "--property=ActiveState", "--value"],
                text=True, timeout=10).strip()
            if state != "inactive":
                raise RuntimeError("existing backup not idle")
        day = args.date or pending_day(args.capture_root, args.state, now.date())
        if day is None:
            result = {"status":"NO_PENDING_CAPTURE_PARTITION"}
        else:
            result = archive_with_completion(args.capture_root, args.state, day, transfer)
        yesterday = now.date() - timedelta(days=1)
        result["previous_day_capture_directory_present"] = (args.capture_root / yesterday.isoformat()).is_dir()
        if day is None or result["status"] != "DRIVE_READBACK_VERIFIED_REST_ONLY":
            # Explicit absence is not a market coverage assertion.
            result["historical_coverage_certified"] = False
        print(json.dumps(result,sort_keys=True))


if __name__ == "__main__":
    main()
