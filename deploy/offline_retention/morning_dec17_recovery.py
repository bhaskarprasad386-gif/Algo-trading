"""One-off recovery for the 8.3 GiB Dec 17 journal observed at 05:44 IST."""
import datetime as dt
import hashlib
import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
REV = "c78232c0b0bd16b0c6601de0e2c13862d1b58522"
UNIT = "algo-drive-dec17-preopen"
FILES = {
    "deploy/drive_snapshot.py": "14045b3469b4735693c1dff0541f8dc240a02e232a5bdf064eb0282fda3cf505",
    "deploy/offline_retention/morning_retry_snapshot.py": "06f7c6534bbf7ecfe92a95b245bff45b2069875f6a9eaf6f2357e9ca93aa65cd",
}
START = dt.datetime(2026,12,18,4,0,tzinfo=IST)
LAST = START.replace(hour=6,minute=45)
END = START.replace(hour=8,minute=0)


def budget(now):
    if not START <= now < LAST:
        raise RuntimeError("OUTSIDE_DEC18_PREOPEN_START_WINDOW")
    return min(5400, int((END-now).total_seconds())-60)


def check_source(stamp, now, minimum=8*1024**3):
    if stamp[""][2] < minimum:
        raise RuntimeError("DEC17_MAIN_SMALLER_THAN_OBSERVED")
    if any(now.timestamp() - max(item[3],item[4])/1e9 < 600 for item in stamp.values()):
        raise RuntimeError("SOURCE_NOT_QUIET_FOR_TEN_MINUTES")


def launch():
    if os.geteuid() != 0:
        raise RuntimeError("ROOT_REQUIRED")
    budget(dt.datetime.now(IST))
    directory = Path(tempfile.mkdtemp(prefix="dec17-preopen-", dir="/run"))
    try:
        for name, digest in FILES.items():
            blob = subprocess.check_output(["git", "show", REV+":"+name])
            if hashlib.sha256(blob).hexdigest() != digest:
                raise RuntimeError("CODE_MISMATCH " + name)
            dest = directory / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(blob)
        entry = directory / "run.py"
        entry.write_bytes(Path(__file__).read_bytes())
        seconds = budget(dt.datetime.now(IST))
        props = ["Type=exec", "RuntimeMaxSec="+str(seconds)+"s", "TimeoutStopSec=15s",
                 "KillMode=control-group", "Nice=15", "CPUQuota=35%", "IOSchedulingClass=idle",
                 "MemoryMax=384M", "UMask=0077", "PrivateTmp=yes", "ProtectSystem=strict",
                 "NoNewPrivileges=yes", "ProtectHome=yes",
                 "ReadWritePaths=/var/lib/algo-drive-snapshot /var/lib/algo-drive-archive"]
        subprocess.run(["/usr/bin/systemd-run", "--unit="+UNIT, "--collect",
                        *["--property="+p for p in props],
                        "/usr/bin/python3","-I","-B",str(entry),"--worker"],check=True)
    except Exception:
        shutil.rmtree(directory)
        raise


def worker():
    root = Path(__file__).resolve().parent
    for name, digest in FILES.items():
        if hashlib.sha256((root/name).read_bytes()).hexdigest() != digest:
            raise RuntimeError("STAGED_CODE_MISMATCH")
    spec = importlib.util.spec_from_file_location("retry",root/"deploy/offline_retention/morning_retry_snapshot.py")
    retry = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(retry)
    # Replace the overnight schedule only in this isolated worker.
    def preopen(now):
        budget(now)
        source = retry.snapshot.BASE / retry.TARGET
        stamp = retry.snapshot.physical_identity(source)
        check_source(stamp,now)
        print("QUIET_SOURCE_BYTES", {key: item[2] for key,item in stamp.items()},flush=True)
    retry.window = preopen
    retry.rescue(retry.snapshot)


if __name__ == "__main__":
    os.umask(0o077)
    try:
        if sys.argv[1:] == ["--worker"]:
            worker()
        elif not sys.argv[1:]:
            launch()
        else:
            raise RuntimeError("INVALID_ARGUMENT")
    except Exception as exc:
        raise SystemExit("PREOPEN_BLOCKED " + str(exc)) from None
