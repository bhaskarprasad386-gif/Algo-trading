"""Explicit read-only VPS readiness and proposed IV dashboard catalog.

Never opens a market database, copies inputs, installs units, writes a catalog
or runs the worker evaluator. The actual worker must strictly preflight each
date; independent production continuity evidence is still required.
"""
import argparse
from datetime import date, datetime
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
import stat
import subprocess
from zoneinfo import ZoneInfo

WORKER_SHA = "19a696e4d2e7562d2f31eef4f5a67402a81fc7f8"
ROOT = Path("/srv/iv-replay/input")
CODE = ROOT.parent / "code"
PYTHON = ROOT.parent / "venv/bin/python"
LAUNCHER = CODE / "backend/scripts/run_iv_full_day_isolated.sh"
SHA = re.compile(r"[a-f0-9]{64}\Z")
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")
DEVICE = re.compile(r"/dev/[A-Za-z0-9_-]+\Z")
MAX_INPUT = 32 * 1024**3
MAX_JSON = 64 * 1024
UNITS = ("algo-trading.service", "algo-frontend.service",
         "algo-vptx.service", "algo-positioning.service")
ENV = {"PATH": "/usr/bin:/bin", "LANG": "C", "PYTHONDONTWRITEBYTECODE": "1"}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def strict_json(raw):
    def pairs(items):
        result = {}
        for key, value in items:
            require(key not in result, "duplicate JSON key")
            result[key] = value
        return result
    def invalid(_):
        raise ValueError("nonfinite JSON")
    return json.loads(raw, object_pairs_hook=pairs, parse_constant=invalid)


def name_pin(pin):
    require(isinstance(pin, dict) and set(pin) == {"name", "sha256"}
            and isinstance(pin["name"], str) and NAME.fullmatch(pin["name"])
            and isinstance(pin["sha256"], str) and SHA.fullmatch(pin["sha256"]),
            "invalid explicit file pin")
    return pin


def identity(s):
    return (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)


def file_metadata(root, name, limit):
    require(isinstance(name, str) and NAME.fullmatch(name), "invalid detached basename")
    path = root / name
    s = path.lstat()
    require(stat.S_ISREG(s.st_mode) and s.st_nlink == 1 and s.st_uid == 0
            and not s.st_mode & 0o022 and s.st_dev == root.stat().st_dev
            and 0 < s.st_size <= limit, "unsafe detached file: " + name)
    require(not any(os.path.lexists(str(path) + suffix)
                    for suffix in ("-wal", "-shm", "-journal")),
            "SQLite sidecar exists: " + name)
    return s


def read_pinned(root, pin):
    pin = name_pin(pin)
    before = file_metadata(root, pin["name"], MAX_JSON)
    fd = os.open(root / pin["name"], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        require(identity(os.fstat(stream.fileno())) == identity(before), "metadata changed")
        raw = stream.read(MAX_JSON + 1)
        require(identity(os.fstat(stream.fileno())) == identity(before)
                and len(raw) == before.st_size, "pinned metadata changed")
    require(sha256(raw).hexdigest() == pin["sha256"], "pinned metadata checksum mismatch")
    return raw


def compile_catalog(manifest, qualification, device, *, today, root=ROOT, reserved=()):
    """Check metadata only; the worker independently hashes every archive."""
    require(isinstance(manifest, dict) and set(manifest) == {"contract", "sessions"}
            and manifest["contract"] == "iv-dashboard-detached-input-plan-v1"
            and isinstance(manifest["sessions"], dict)
            and 1 <= len(manifest["sessions"]) <= 31, "invalid explicit input plan")
    qualification = name_pin(qualification)
    require(isinstance(device, str) and DEVICE.fullmatch(device), "invalid block device")
    rows = []
    seen = {}
    for day, entry in sorted(manifest["sessions"].items()):
        require(isinstance(day, str) and date.fromisoformat(day).isoformat() == day
                and date.fromisoformat(day) < today, "session must be an explicit past date")
        require(isinstance(entry, dict) and set(entry) == {"iv", "futures", "move_bps"},
                "invalid session entry")
        iv, futures = name_pin(entry["iv"]), name_pin(entry["futures"])
        require(len({iv["name"], futures["name"], qualification["name"]}) == 3
                and not {iv["name"], futures["name"]}.intersection(reserved),
                "distinct detached roles and metadata required")
        barrier = entry["move_bps"]
        require(barrier is None or (type(barrier) in (int, float)
                and math.isfinite(barrier) and 0 < barrier <= 1000),
                "invalid explicitly chosen movement threshold")
        sizes = {}
        for role, pin in (("iv", iv), ("futures", futures)):
            existing = seen.setdefault(pin["name"], (role, pin["sha256"]))
            require(existing == (role, pin["sha256"]), "conflicting input role or checksum")
            s = file_metadata(root, pin["name"], MAX_INPUT)
            sizes[role] = s.st_size
        rows.append({"date": day, "status": "PENDING_ISOLATED_PREFLIGHT", "input_bytes": sizes,
                     "coverage_verified": False, "archive_hashes_verified": False})
    return {"contract": "iv-backtesting-dashboard-catalog-v1", "worker_sha": WORKER_SHA,
            "block_device": device, "qualification": qualification,
            "sessions": manifest["sessions"]}, rows


def command(*args, env=ENV, raw=None, timeout=30):
    p = subprocess.run(args, env=env, input=raw, capture_output=True, timeout=timeout)
    require(p.returncode == 0, "read-only prerequisite command failed: " + Path(args[0]).name)
    return p.stdout


def live_identity():
    result = {}
    for unit in UNITS:
        raw = command("/usr/bin/systemctl", "show", unit, "-p", "Id", "-p", "ActiveState",
                      "-p", "MainPID", "-p", "NRestarts", "-p", "InvocationID").decode()
        row = dict(line.split("=", 1) for line in raw.splitlines() if "=" in line)
        require(row.get("Id") == unit and row.get("ActiveState") == "active"
                and int(row.get("MainPID", 0)) > 0 and int(row.get("NRestarts", -1)) >= 0
                and bool(row.get("InvocationID")), "production service identity unavailable: " + unit)
        result[unit] = row
    return result


def trusted_root(path):
    require(path.resolve(strict=True) == path and path.is_dir(), "noncanonical research path")
    for parent in [path, *path.parents]:
        s = parent.stat()
        require(s.st_uid == 0 and not s.st_mode & 0o022, "research path not root-controlled")


def host_check(device):
    require(os.geteuid() == 0, "explicit root operator required")
    for p in (ROOT, CODE, LAUNCHER.parent, PYTHON.parent):
        trusted_root(p)
    require(LAUNCHER.is_file() and not LAUNCHER.is_symlink()
            and LAUNCHER.stat().st_uid == 0 and not LAUNCHER.stat().st_mode & 0o022,
            "untrusted launcher")
    git = ("/usr/bin/git", "--no-optional-locks", "-C", str(CODE))
    git_env = {**ENV, "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null"}
    require(command(*git, "rev-parse", "HEAD", env=git_env).decode().strip() == WORKER_SHA,
            "exact reviewed worker checkout required")
    require(command(*git, "hash-object", "--no-filters", str(LAUNCHER), env=git_env)
            == command(*git, "rev-parse", WORKER_SHA + ":backend/scripts/run_iv_full_day_isolated.sh", env=git_env),
            "launcher differs from reviewed worker")
    env = {**ENV, "IV_REPLAY_EXPECTED_SHA": WORKER_SHA, "IV_REPLAY_BLOCK_DEVICE": device}
    host = strict_json(command("/bin/bash", str(LAUNCHER), "--check-host-only", env=env))
    require(host.get("status") == "HOST_PREREQUISITES_OBSERVED"
            and host.get("candidate_sha") == WORKER_SHA
            and host.get("replay_executed") is False
            and host.get("actual_worker_qualified") is False
            and host.get("service_started") is False
            and host.get("production_certified") is False
            and all(type(host.get(k)) is int and host[k] > 0
                    for k in ("dedicated_uid", "dedicated_gid"))
            and all(isinstance(host.get(k), str) and re.fullmatch(r"[0-9]+:[0-9]+", host[k])
                    for k in ("device", "io_device")), "invalid host-only evidence")
    return host


# Run the pinned validation and runtime metadata check as the dedicated
# unprivileged replay UID, not as the administrative operator. No market data.
VALIDATE = """
import hashlib,json,os,sys
from pathlib import Path
sys.path.insert(0, "/srv/iv-replay/code/backend")
from app.backtesting.iv_replay_release import validate_worker_record
from app.backtesting.iv_replay_job import runtime_signature
q=json.load(sys.stdin)
c,_,_=validate_worker_record(q,sys.argv[1])
status=dict(line.split(":",1) for line in Path("/proc/self/status").read_text().splitlines() if ":" in line)
print(json.dumps({"context":c,"observed":{
    "machine_sha256":hashlib.sha256(Path("/etc/machine-id").read_bytes().strip()).hexdigest(),
    "boot_sha256":hashlib.sha256(Path("/proc/sys/kernel/random/boot_id").read_bytes().strip()).hexdigest(),
    "kernel_release":os.uname().release,"runtime":runtime_signature(),
    "uids":os.getresuid(),"gids":os.getresgid(),"groups":os.getgroups(),
    "no_new_privs":int(status["NoNewPrivs"]),
    "capabilities":[int(status[key],16) for key in ("CapInh","CapPrm","CapEff","CapAmb")]
}}))
"""


def validate_qualification_context(context, observed, host):
    for key in ("machine_sha256", "boot_sha256", "kernel_release", "runtime"):
        require(context[key] == observed[key], "qualification context mismatch: " + key)
    uid, gid = host["dedicated_uid"], host["dedicated_gid"]
    require(context["code_sha"] == WORKER_SHA
            and context["controls"]["dedicated_uid"] == uid
            and observed["uids"] == [uid] * 3 and observed["gids"] == [gid] * 3
            and observed["groups"] == [] and observed["no_new_privs"] == 1
            and observed["capabilities"] == [0] * 4, "qualification identity mismatch")
    require(context["controls"]["filesystem_device"] == host["device"]
            and context["controls"]["device"] == host["io_device"],
            "qualification device topology mismatch")


def validate_qualification(raw, host):
    # Reject duplicate keys before the reviewed worker consumes the record.
    strict_json(raw)
    args = ("/usr/bin/setpriv", "--reuid", str(host["dedicated_uid"]), "--regid",
            str(host["dedicated_gid"]), "--clear-groups", "--no-new-privs",
            "--inh-caps=-all", "--ambient-caps=-all", "--",
            str(PYTHON), "-I", "-B", "-c", VALIDATE, WORKER_SHA)
    result = strict_json(command(*args, raw=raw))
    validate_qualification_context(result["context"], result["observed"], host)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--block-device", required=True)
    p.add_argument("--qualification", required=True)
    p.add_argument("--qualification-sha256", required=True)
    p.add_argument("--input-plan", required=True)
    p.add_argument("--input-plan-sha256", required=True)
    a = p.parse_args()
    base = {"contract": "iv-dashboard-vps-readiness-v1", "replay_executed": False,
            "catalog_installed": False, "production_certified": False,
            "live_feed_continuity_certified": False}
    try:
        require(os.geteuid() == 0, "explicit root operator required")
        require(DEVICE.fullmatch(a.block_device), "invalid device")
        require(a.input_plan != a.qualification, "distinct metadata files required")
        before = live_identity()
        host = host_check(a.block_device)
        q = {"name": a.qualification, "sha256": a.qualification_sha256}
        m = {"name": a.input_plan, "sha256": a.input_plan_sha256}
        qraw = read_pinned(ROOT, q)
        validate_qualification(qraw, host)
        catalog, rows = compile_catalog(strict_json(read_pinned(ROOT, m)), q, a.block_device,
                                        today=datetime.now(ZoneInfo("Asia/Kolkata")).date(),
                                        reserved=(a.input_plan,))
        require(live_identity() == before, "production service identity changed")
        print(json.dumps({**base, "status": "PROPOSED_CATALOG_PENDING_PREFLIGHT",
                          "worker_qualification_context_matched": True,
                          "production_identity_unchanged_during_check": True,
                          "host": host, "sessions": rows, "proposed_catalog": catalog},
                         sort_keys=True, allow_nan=False))
        return 0
    except (OSError, ValueError, TypeError, KeyError, OverflowError, subprocess.SubprocessError) as exc:
        print(json.dumps({**base, "status": "BLOCKED", "reason": str(exc)}, sort_keys=True))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
