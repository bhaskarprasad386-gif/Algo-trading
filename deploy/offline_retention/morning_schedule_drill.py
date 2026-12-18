"""One-shot, isolated 16 Dec recovery check. No checkout, restart or live DB access."""
import datetime as dt
import fcntl
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
REV = "9ea5a540bbd27d32457c3ba6ecbce8bff741d32e"
UNIT = "algo-drive-verify-20261216"
STATE = Path("/var/lib/algo-drive-snapshot")
REMOTE = ("gdrive:AlgoTrading-Historical/physical-snapshots-v1/"
          "shared_index_observations_2026_12_16.sqlite3/75f6eff8fdf2be7c704f726c25e7c782/manifest.json")
DIGEST = "6d14e627516d4b217a019d6bd9139bf3b78ccfc8b473a96aff031bad3f776c84"
HASHES = {
    "morning_restore_drill.py": "be8b77dc1a910790b0da10015a8733dd559bdf3282266975332460d4cb7b0c3b",
    "morning_remote_readback.py": "4e731a52f8cbfe72fbda1ea8ba07066511fd344a0dc7d721cb755dff6345f9d1",
    "morning_physical_evidence.py": "0c2fc92ec1852c31121c071b45e66b0a30ab614c7c4dc9f9d2ffcae42990c63c",
    "morning_production_adapter.py": "dfe354f6a8ad533fcad42378d6872a86f6f6ed8774c9b6af98962710923ad120",
    "morning_full_restore.py": "0bc971c7a6c3ff9370e7242b3b60cf18684c7c25557f669898fdb8d5ca0a7966",
}


def check(value, reason):
    if not value:
        raise RuntimeError(reason)


def next_slot(now):
    local = now.astimezone(IST)
    target = local.replace(hour=22, minute=10, second=0, microsecond=0)
    if target <= local + dt.timedelta(seconds=60):
        target += dt.timedelta(days=1)
    return target


def check_slot(now, scheduled):
    check(scheduled.tzinfo is not None and scheduled.astimezone(IST).time() == dt.time(22,10)
          and 0 <= (now - scheduled).total_seconds() < 900, "MISSED_RESTORE_WINDOW")


def verify(path, expected):
    check(not path.is_symlink() and hashlib.sha256(path.read_bytes()).hexdigest() == expected,
          "CODE_HASH_MISMATCH " + path.name)


def stage(folder):
    for name, digest in HASHES.items():
        payload = subprocess.check_output(["git", "show", REV + ":deploy/offline_retention/" + name])
        path = folder / name
        path.write_bytes(payload)
        verify(path, digest)
    entry = folder / "schedule.py"
    entry.write_bytes(Path(__file__).read_bytes())
    return entry


def command(entry, target):
    properties = ["Type=exec", "RuntimeMaxSec=70min", "TimeoutStopSec=20s",
                  "KillMode=control-group", "MemoryMax=512M", "CPUQuota=40%",
                  "Nice=19", "IOSchedulingClass=idle", "UMask=0077", "NoNewPrivileges=yes",
                  "ProtectSystem=strict", "ProtectHome=yes", "PrivateTmp=yes",
                  "InaccessiblePaths=/opt/Algo-Trading", "ReadWritePaths=/var/lib/algo-drive-archive",
                  "StandardOutput=journal", "StandardError=journal"]
    return ["/usr/bin/systemd-run", "--unit="+UNIT,
            "--on-calendar="+target.strftime("%Y-%m-%d %H:%M:%S Asia/Kolkata"),
            "--timer-property=AccuracySec=1s", "--timer-property=Persistent=false",
            *["--property="+p for p in properties],
            "/usr/bin/python3", "-I", "-B", str(entry), "--worker", target.isoformat()]


def schedule():
    check(os.geteuid() == 0 and Path("/run/systemd/system").is_dir(), "VPS_ROOT_SYSTEMD_REQUIRED")
    check((STATE / "worker.lock").is_file(), "SNAPSHOT_LOCK_MISSING")
    check(Path("/var/lib/algo-drive-archive/rclone.conf").is_file()
          and os.access("/usr/bin/rclone", os.X_OK), "RCLONE_UNAVAILABLE")
    folder = Path(tempfile.mkdtemp(prefix=UNIT+"-", dir="/run"))
    try:
        entry = stage(folder)
        target = next_slot(dt.datetime.now(IST))
        subprocess.run(command(entry, target), check=True)
    except Exception:
        shutil.rmtree(folder)
        raise
    subprocess.run(["systemctl","is-active","--quiet",UNIT+".timer"],check=True)
    print("RESTORE_SCHEDULED", target.isoformat(), UNIT+".timer", "TRANSIENT_UNTIL_REBOOT")


def drill(module, root):
    report = module.restore(REMOTE, DIGEST, root=root, keep=False, timeout=3600)
    check(report["status"] == "RESTORE_VERIFIED" and report["records"] == 1852312
          and report["components"] == 2 and report["path"] is None
          and report["deletion_authorized"] is False, "UNEXPECTED_RESTORE_RESULT")
    check(not any(root.iterdir()), "STAGING_NOT_EMPTY")
    return report


def worker(scheduled):
    check_slot(dt.datetime.now(IST), scheduled)
    folder = Path(__file__).resolve().parent
    for name, digest in HASHES.items():
        verify(folder / name, digest)
    spec = importlib.util.spec_from_file_location("restore_drill", folder / "morning_restore_drill.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    # Read-only descriptor on the same inode used by snapshot and retention.
    with (STATE / "worker.lock").open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with tempfile.TemporaryDirectory(dir="/var/tmp", prefix="archive-drill-") as folder:
            print("RESTORE_STARTED", scheduled.isoformat(), flush=True)
            report = drill(module, Path(folder))
    print(json.dumps(report, sort_keys=True), flush=True)


if __name__ == "__main__":
    os.umask(0o077)
    try:
        if len(sys.argv) == 1:
            schedule()
        elif len(sys.argv) == 3 and sys.argv[1] == "--worker":
            worker(dt.datetime.fromisoformat(sys.argv[2]))
        else:
            raise RuntimeError("INVALID_ARGUMENTS")
    except Exception as exc:
        raise SystemExit("RESTORE_BLOCKED " + str(exc)) from None
