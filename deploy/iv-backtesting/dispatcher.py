"""Opt-in local administrative dispatcher for the previously qualified IV worker.

No HTTP listener, no live backend import, no database access or shell expansion.
Only a dedicated local gateway UID may submit an explicit bounded request.
The worker itself independently checks all pinned evidence and kernel fences.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, time
from hashlib import sha256
import json
import math
import os
import pwd
import grp
import sys
from pathlib import Path
import re
import secrets
import socket
import socketserver
import stat
import struct
import subprocess
import threading
from zoneinfo import ZoneInfo

CODE = Path("/srv/iv-replay/code")
INPUT = Path("/srv/iv-replay/input")
OUTPUT = Path("/var/lib/algo-iv-offline-replay")
LAUNCHER = CODE / "backend/scripts/run_iv_full_day_isolated.sh"
MAX_REQUEST = 4096
MAX_RESPONSE = 512 * 1024
MAX_PROOF = 2 * 1024**2
MAX_REPORT = 32 * 1024**2
MAX_PROJECTION = 16 * 1024**2
MAX_ROWS = 20000
SYMBOLS = ("NIFTY", "BANKNIFTY")
IST = ZoneInfo("Asia/Kolkata")
HEX64 = re.compile(r"[0-9a-f]{64}")
HEX40 = re.compile(r"[0-9a-f]{40}")
JOB_ID = re.compile(r"[0-9a-f]{24}")
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
TERMINAL = {"BLOCKED", "FAILED", "INTERRUPTED", "COMPLETE", "REPORT_UNAVAILABLE"}
FEATURES = ("iv_change_points", "volume_ratio", "option_oi_change_pct",
            "futures_alignment", "futures_positioning", "futures_price_change_bps",
            "futures_oi_change", "basis_change_bps", "regime",
            "regime_efficiency", "support_distance_bps", "resistance_distance_bps")


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def require(ok, message):
    if not ok:
        raise ValueError(message)


# The dispatcher needs the UID/GID transition for the pinned launcher's
# host-side discretionary access checks. Do not pass ambient/inheritable
# capabilities to that launcher or its unprivileged helpers.
IDENTITY_EXEC = ("/usr/bin/setpriv", "--inh-caps=-all", "--ambient-caps=-all", "--")
IDENTITY_FIELDS = ("Uid", "Gid", "Groups", "CapInh", "CapPrm", "CapEff",
                   "CapBnd", "CapAmb", "NoNewPrivs", "Seccomp")
IDENTITY_CHILD = """import json, os
from pathlib import Path
keys = ("Uid", "Gid", "Groups", "CapInh", "CapPrm", "CapEff",
        "CapBnd", "CapAmb", "NoNewPrivs", "Seccomp")
status = dict(line.split(":", 1) for line in Path("/proc/self/status").read_text().splitlines() if ":" in line)
print(json.dumps({"uid": os.getresuid(), "gid": os.getresgid(), "groups": os.getgroups(),
                  "status": {k: status[k].strip() for k in keys}}))
"""


def identity_status(raw):
    fields = dict(line.split(":", 1) for line in raw.splitlines() if ":" in line)
    require(all(k in fields for k in IDENTITY_FIELDS), "incomplete kernel identity evidence")
    return {k: fields[k].strip() for k in IDENTITY_FIELDS}


def validate_worker_identity(record, uid, gid):
    require(record["uid"] == [uid]*3 and record["gid"] == [gid]*3 and record["groups"] == [],
            "worker UID/GID transition not exact")
    status = record["status"]
    require(status["NoNewPrivs"] == "1" and all(
        int(status[k], 16) == 0 for k in ("CapPrm", "CapEff", "CapAmb", "CapInh")),
        "worker identity probe retained privilege")


def verify_runtime_identity():
    """Run before listening; match the launcher's actual setpriv transition.
    Only fixed OS users and a metadata-only child; no inputs, services or jobs.
    """
    parent = identity_status(Path("/proc/self/status").read_text())
    print("IV_DISPATCHER_IDENTITY_PARENT", json.dumps(parent, sort_keys=True), flush=True)
    worker = pwd.getpwnam("algo-iv-replay")
    gid = grp.getgrnam("algo-iv-replay").gr_gid
    gateway = pwd.getpwnam("algo-iv-dashboard")
    require(os.getresuid() == (0, 0, 0) and worker.pw_uid > 0 and gid > 0
            and worker.pw_gid == gid and gateway.pw_uid > 0
            and worker.pw_uid != gateway.pw_uid, "invalid dedicated identities")
    require(parent["NoNewPrivs"] == "1", "dispatcher no-new-privileges missing")
    # Use the same shell-to-setpriv path as the worker launcher. Emit stderr
    # for a failed transition; never expose privileged data in HTTP responses.
    result = subprocess.run(
        [*IDENTITY_EXEC, "/bin/bash", "-c", 'exec /usr/bin/setpriv --reuid "$1" --regid "$2" --clear-groups --no-new-privs -- /usr/bin/python3 -I -B -c "$3"',
         "iv-identity", str(worker.pw_uid), str(gid), IDENTITY_CHILD],
        env={"PATH": "/usr/bin:/bin"}, capture_output=True, text=True, timeout=10, check=False)
    if result.returncode:
        print("IV_DISPATCHER_IDENTITY_FAILURE", result.returncode, result.stderr[:512], flush=True)
        raise ValueError("dedicated worker privilege transition failed")
    record = strict_json(result.stdout)
    print("IV_DISPATCHER_IDENTITY_CHILD", json.dumps(record, sort_keys=True), flush=True)
    validate_worker_identity(record, worker.pw_uid, gid)
    cap = int(parent["CapEff"], 16)
    require(cap & 0xc0 == 0xc0, "dispatcher SETUID/SETGID capability missing")
    print("IV_DISPATCHER_IDENTITY_PASS", flush=True)


def strict_json(raw):
    def pairs(items):
        result = {}
        for k, v in items:
            require(k not in result, "duplicate JSON key")
            result[k] = v
        return result
    def invalid(_):
        raise ValueError("nonfinite JSON number")
    return json.loads(raw, object_pairs_hook=pairs, parse_constant=invalid)


def read_regular(path, cap):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        a = os.fstat(stream.fileno())
        require(stat.S_ISREG(a.st_mode) and a.st_nlink == 1 and 0 < a.st_size <= cap,
                "missing, unsafe or oversized artifact")
        raw = stream.read(cap + 1)
        b = os.fstat(stream.fileno())
        require(len(raw) == a.st_size and (a.st_dev,a.st_ino,a.st_size,a.st_mtime_ns,a.st_ctime_ns)
                == (b.st_dev,b.st_ino,b.st_size,b.st_mtime_ns,b.st_ctime_ns),
                "artifact changed during read")
        return raw


def atomic_json(path, obj, cap):
    raw = canonical(obj)
    require(len(raw) <= cap, "dashboard artifact exceeds limit")
    tmp = path.with_name("." + path.name + "-" + secrets.token_hex(8))
    try:
        with tmp.open("xb") as f:
            f.write(raw)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        tmp.unlink(missing_ok=True)


def valid_date(s):
    return isinstance(s, str) and date.fromisoformat(s).isoformat() == s


def pin(v):
    require(isinstance(v, dict) and set(v) == {"name", "sha256"} and
            isinstance(v["name"], str) and NAME.fullmatch(v["name"]) and
            isinstance(v["sha256"], str) and HEX64.fullmatch(v["sha256"]), "invalid catalog pin")
    return v


def read_catalog(path):
    info = path.lstat()
    require(path.resolve(strict=True) == path and info.st_uid == 0 and
            not info.st_mode & 0o022, "catalog must be root-owned and not writable by others")
    obj = strict_json(read_regular(path, 128 * 1024))
    require(set(obj) == {"contract", "worker_sha", "block_device", "qualification", "sessions"}
            and obj["contract"] == "iv-backtesting-dashboard-catalog-v1", "invalid catalog")
    require(isinstance(obj["worker_sha"], str) and HEX40.fullmatch(obj["worker_sha"]), "invalid worker SHA")
    require(isinstance(obj["block_device"], str) and re.fullmatch(r"/dev/[A-Za-z0-9_-]+", obj["block_device"]),
            "invalid block device")
    pin(obj["qualification"])
    require(isinstance(obj["sessions"], dict) and len(obj["sessions"]) <= 31, "invalid session catalog")
    for day, entry in obj["sessions"].items():
        require(valid_date(day) and isinstance(entry, dict) and set(entry) == {"iv", "futures", "move_bps"},
                "invalid session")
        p, q = pin(entry["iv"]), pin(entry["futures"])
        require(len({p["name"], q["name"], obj["qualification"]["name"]}) == 3, "distinct files required")
        b = entry["move_bps"]
        require(b is None or (type(b) in (int, float) and math.isfinite(b) and 0 < b <= 1000),
                "invalid explicitly configured move barrier")
    return obj


def off_market():
    now = datetime.now(IST)
    # Existing launcher repeats its market window and cutoff protection.
    require(now.weekday() >= 5 or not time(9, 0) <= now.time() < time(15, 46),
            "replay blocked during ordinary market hours")


def text_value(v):
    return v[:200] if isinstance(v, str) else None


def number(v):
    return v if type(v) in (int, float) and math.isfinite(v) else None


def stamp(ns):
    require(type(ns) is int and 0 < ns < 2**63, "invalid replay timestamp")
    return datetime.fromtimestamp(ns // 10**9, IST).replace(microsecond=(ns % 10**9)//1000).isoformat(timespec="milliseconds")


def outcome(value):
    if not isinstance(value, dict):
        return {"status": "UNAVAILABLE"}
    return {"status": text_value(value.get("status")), "reason": text_value(value.get("reason")),
            **{k: number(value.get(k)) for k in ("directional_bps", "mfe_bps", "mae_bps",
                                               "move_points", "mfe_points", "mae_points")}}


def project(report, day, expected_sha):
    require(report.get("session_date") == day and report.get("code_sha") == expected_sha and
            report.get("status") == "PARTIAL_REPLAY" and report.get("input_mode") == "RECONSTRUCTED_SAMPLER_ROWS" and
            report.get("runtime_parity") is False and report.get("automatic_execution") is False and
            report.get("telegram_sent") == 0 and report.get("live_orders") == 0, "not a completed offline replay")
    candidates = report["evaluation"]["qualified_setup_research"]
    require(candidates["population"] == "QUALIFIED_CANDIDATES_BEFORE_PUBLICATION", "unexpected candidate population")
    rows = candidates["rows"]
    require(isinstance(rows, list) and len(rows) <= MAX_ROWS, "result too large for dashboard; worker artifacts retained")
    outcomes = report["signal_intelligence"]["qualified_candidate_outcomes"]
    require(isinstance(outcomes, list) and len(outcomes) == len(rows), "candidate outcome accounting mismatch")
    by_id = {r["candidate_id"]: r["horizons_seconds"] for r in outcomes}
    signals = {r["id"]: r for r in report["signals"]}
    require(len(by_id) == len(rows) and len(signals) == len(report["signals"]), "duplicate result identity")
    seen = set()
    accepted = set()
    items = []
    for r in rows:
        cid = r["candidate_id"]
        require(type(cid) is int and cid not in seen and cid in by_id and r["underlying"] in SYMBOLS,
                "candidate identity mismatch")
        seen.add(cid)
        decision_at = stamp(r["decision_ns"])
        require(decision_at[:10] == day, "candidate outside replay date")
        features = r.get("features") or {}
        eid = r.get("accepted_event_id")
        is_accepted = r["decision"] == "ACCEPTED"
        require((is_accepted and eid in signals and eid not in accepted) or
                (not is_accepted and eid is None), "accepted signal accounting mismatch")
        if is_accepted:
            accepted.add(eid)
        signal = signals.get(eid, {})
        for k in ("underlying", "strategy", "direction", "expiry", "strike"):
            require(not is_accepted or signal[k] == r[k], "accepted signal identity differs")
        evidence = {k: features.get(k) for k in FEATURES}
        # Whitelist scalar values; don't expose arbitrary metadata or credentials.
        evidence = {k:(text_value(v) if isinstance(v,str) else number(v)) for k,v in evidence.items()}
        items.append({"id": cid, "time_ist": decision_at, "underlying": r["underlying"],
                      "strategy": text_value(r["strategy"]), "direction": text_value(r["direction"]),
                      "option_type": text_value(r["option_type"]), "expiry": text_value(r["expiry"]),
                      "strike": number(r["strike"]), "spot": number(r.get("reference_spot")),
                      "decision": text_value(r["decision"]), "reason": text_value(r.get("decision_reason")),
                      "features": evidence, "outcomes": {h:outcome(by_id[cid].get(h)) for h in ("300","600")},
                      "max_crossing_lead_seconds": number(signal.get("max_observed_crossing_lead_seconds")),
                      "prior_candidate_lead_seconds": number(signal.get("prior_same_contract_lead_seconds"))})
    require(accepted == set(signals), "accepted alert count mismatch")
    items.sort(key=lambda x:(x["time_ist"],x["id"]))
    crossings = []
    inventory = report.get("independent_session_moves")
    if inventory is not None:
        for symbol, windows in inventory["indices"].items():
            require(symbol in SYMBOLS, "unexpected crossing scope")
            for horizon, window in windows.items():
                for x in window["moves"]:
                    require(len(crossings) < MAX_ROWS, "crossing dashboard limit")
                    crossings.append({"underlying":symbol,"window_seconds":int(horizon),
                                      "time_ist":stamp(x["crossing_source_ns"]),
                                      "direction":text_value(x["direction"]),
                                      "move_bps":number(x["crossing_bps"]),
                                      "status":text_value(x["matching_status"]),
                                      "lead_seconds":number(x.get("lead_seconds_to_crossing"))})
    crossings.sort(key=lambda x:(x["time_ist"], x["underlying"], x["window_seconds"]))
    return {"status": report["status"], "input_mode": report["input_mode"],
            "coverage_errors": report["coverage_errors"], "accepted_count": len(accepted),
            "candidate_count": len(items), "crossing_count": len(crossings),
            "move_bps": inventory["barrier_bps"] if inventory is not None else None,
            "runtime_parity": False, "opportunities": items, "crossings": crossings}



def verify_worker_result(folder, report, raw, job, config):
    """Match the qualified worker's checksummed record envelope and both artifacts."""
    envelope = strict_json(read_regular(folder/"manifest.json", 128*1024))
    require(isinstance(envelope, dict) and set(envelope) == {"payload", "sha256"}
            and isinstance(envelope["payload"], dict)
            and envelope["sha256"] == sha256(canonical(envelope["payload"])).hexdigest(),
            "worker manifest record integrity failed")
    manifest = envelope["payload"]
    ident = folder.name.rsplit("-", 1)[1]
    require(manifest.get("job_id") == manifest.get("plan_sha256") == report.get("run_id") == ident
            and HEX64.fullmatch(ident)
            and manifest.get("semantic_sha256") == report["reproducibility"]["sha256"]
            and manifest.get("prefix") == report["replay_job"]["evaluated_input_prefix"]
            and report["replay_job"]["job_id"] == ident, "worker result identity mismatch")
    checks = manifest["artifacts"]
    require(isinstance(checks, dict) and set(checks) == {"report.json", "signals.csv"}
            and {p.name for p in folder.iterdir()} == {"report.json", "signals.csv", "manifest.json"},
            "unexpected worker artifact inventory")
    csv_raw = read_regular(folder/"signals.csv", MAX_REPORT)
    require(checks["report.json"] == {"bytes": len(raw), "sha256": sha256(raw).hexdigest()}
            and checks["signals.csv"] == {"bytes": len(csv_raw), "sha256": sha256(csv_raw).hexdigest()},
            "worker artifact digest mismatch")
    proof = report["manual_preflight_evidence"]
    require(proof["proof_sha256"] == job["proof_sha256"]
            and proof["qualification_sha256"] == config["qualification"]["sha256"]
            and proof["authorizes_live_orders_or_deployment"] is False
            and proof["coverage_sha256"] == job["preflight"]["coverage_sha256"]
            and report["execution_readiness"]["status"] == "ELIGIBLE_FOR_EXPLICIT_MANUAL_EXECUTION"
            and report["execution_readiness"]["coverage_sha256"] == proof["coverage_sha256"],
            "worker result proof binding mismatch")
    entry = config["sessions"][job["session"]]
    require(report["inputs"] == {entry[k]["name"]: entry[k]["sha256"] for k in ("iv", "futures")},
            "worker result input pin mismatch")


def verify_preflight_result(report, job, config):
    entry = config["sessions"][job["session"]]
    inputs = {entry[k]["name"]: entry[k]["sha256"] for k in ("iv", "futures")}
    plan = report["preflight_execution_plan"]
    require(report.get("status") == "PREFLIGHT_ONLY" and report.get("signals") == []
            and "evaluation" not in report and report.get("authorizes_execution") is False
            and report.get("automatic_execution") is False and report.get("runtime_parity") is False
            and report.get("live_orders") == 0 and report.get("telegram_sent") == 0
            and report["inputs"] == inputs and report["input_mode"] == "RECONSTRUCTED_SAMPLER_ROWS"
            and report["preflight_qualification_sha256"] == config["qualification"]["sha256"]
            and report["preflight_job_id"] == sha256(canonical(plan)).hexdigest()
            and plan["code_sha"] == config["worker_sha"] and plan["session_date"] == job["session"]
            and plan["job_label"] == job["id"] and plan["inputs"] == inputs
            and plan["symbols"] == list(SYMBOLS) and plan["allow_partial"] is False
            and plan["move_bps"] == entry["move_bps"], "not a matching honest strict preflight report")
    gate = report["execution_readiness"]
    require(gate["status"] in ("BLOCKED", "ELIGIBLE_FOR_EXPLICIT_MANUAL_EXECUTION")
            and gate["authorizes_execution"] is False and gate["allow_partial"] is False
            and HEX64.fullmatch(gate["coverage_sha256"]), "invalid preflight readiness")
    if gate["status"] == "ELIGIBLE_FOR_EXPLICIT_MANUAL_EXECUTION":
        require(gate["blockers"] == [] and report["coverage_errors"] == [],
                "eligible preflight contains blockers or coverage errors")
    return gate


class Worker:
    def __init__(self, config):
        self.config = config

    def arguments(self, job, execute):
        day = job["session"]
        sess = self.config["sessions"][day]
        q = self.config["qualification"]
        args = ["/bin/bash", str(LAUNCHER), "--session", day, "--index", "BOTH", "--job-label", job["id"],
                "--iv-db", sess["iv"]["name"], "--iv-sha256", sess["iv"]["sha256"],
                "--futures-db", sess["futures"]["name"], "--futures-sha256", sess["futures"]["sha256"],
                "--qualification-report", q["name"], "--qualification-sha256", q["sha256"]]
        if sess["move_bps"] is not None:
            args += ["--move-bps", str(sess["move_bps"])]
        if execute:
            args += ["--execute", "--preflight-proof", "dashboard-proof-"+job["id"]+".json",
                     "--preflight-proof-sha256", job["proof_sha256"]]
        return args

    def run(self, job, execute):
        off_market()
        require(CODE.resolve(strict=True) == CODE and INPUT.resolve(strict=True) == INPUT
                and OUTPUT.resolve(strict=True) == OUTPUT, "invalid fixed research roots")
        # Verify root-owned executable and its exact reviewed Git blob before
        # running ANY candidate shell code as root.
        for path in (Path("/srv"), CODE.parent, CODE, CODE/".git", CODE/"backend",
                     LAUNCHER.parent, LAUNCHER):
            info=path.lstat()
            require(path.resolve(strict=True)==path and info.st_uid==0 and not info.st_mode & 0o022,
                    "research executable path is not root-controlled")
        git_env={"PATH":"/usr/bin:/bin","GIT_CONFIG_NOSYSTEM":"1","GIT_CONFIG_GLOBAL":"/dev/null"}
        def git(*args):
            return subprocess.check_output(["/usr/bin/git","--no-optional-locks","-C",str(CODE),*args],
                                           env=git_env, text=True).strip()
        require(git("rev-parse","HEAD")==self.config["worker_sha"] and
                git("hash-object","--no-filters",str(LAUNCHER))==
                git("rev-parse",self.config["worker_sha"]+":backend/scripts/run_iv_full_day_isolated.sh"),
                "reviewed launcher differs from exact pinned worker")
        # The launcher checks exact detached checkout, boot qualification, input
        # pins and real CPU/memory/I/O/IPC isolation. No privileged shell input.
        env = {"PATH": "/usr/bin:/bin", "IV_REPLAY_EXPECTED_SHA": self.config["worker_sha"],
               "IV_REPLAY_BLOCK_DEVICE": self.config["block_device"]}
        with subprocess.Popen([*IDENTITY_EXEC, *self.arguments(job, execute)], cwd=CODE, env=env,
                              stdout=subprocess.PIPE) as proc:
            captured=bytearray()
            overflow=False
            while True:
                chunk=proc.stdout.read(4096)
                if not chunk:
                    break
                if len(captured)+len(chunk)<=65536 and not overflow:
                    captured.extend(chunk)
                else:
                    overflow=True  # drain rather than accumulate output in root memory
            require(proc.wait()==0 and not overflow,"isolated worker failed; inspect replay journal")
        output = captured.decode("utf-8", "strict").strip().splitlines()
        require(bool(output), "worker returned no artifact")
        folder = Path(output[-1])
        require(folder.parent == OUTPUT and folder.resolve(strict=True) == folder and
                re.fullmatch(r"iv-"+job["session"]+r"-[0-9a-f]{"+("64" if execute else "16")+r"}",folder.name),
                "unexpected worker artifact path")
        raw = read_regular(folder/"report.json", MAX_REPORT if execute else MAX_PROOF)
        report = strict_json(raw)
        require(report.get("session_date") == job["session"] and report.get("code_sha") == self.config["worker_sha"],
                "worker report identity mismatch")
        if execute:
            verify_worker_result(folder, report, raw, job, self.config)
            return folder.name, project(report, job["session"], self.config["worker_sha"])
        gate = verify_preflight_result(report, job, self.config)
        status = gate["status"]
        digest = sha256(raw).hexdigest()
        if status == "ELIGIBLE_FOR_EXPLICIT_MANUAL_EXECUTION":
            dest = INPUT/("dashboard-proof-"+job["id"]+".json")
            fd = os.open(dest, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o444)
            with os.fdopen(fd,"wb") as f:
                f.write(raw)
                f.flush()
                os.fchmod(f.fileno(),0o444)
                os.fsync(f.fileno())
            fd = os.open(INPUT, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        summary = {}
        for s in SYMBOLS:
            r = report.get("coverage",{}).get("indices",{}).get(s,{})
            summary[s] = {"frames":r.get("frames"),"joint_minutes":r.get("joint_minutes"),
                          "minutes":r.get("minutes"),"native_pair_frames":r.get("native_pair_frames")}
        return folder.name, {"proof_sha256":digest,"gate":status,"blockers":gate["blockers"],
                             "coverage_errors":report["coverage_errors"],"coverage":summary,
                             "coverage_sha256":gate["coverage_sha256"]}


class Controller:
    def __init__(self, config, state, worker=None):
        self.config, self.state = config, state
        self.worker = worker or Worker(config)
        self.lock = threading.Lock()
        self.jobs = {}
        self.active = None
        self.ledger = state / "jobs.json"
        if self.ledger.exists():
            old = strict_json(read_regular(self.ledger, MAX_PROOF))
            require(isinstance(old,dict) and len(old) <= 31,"invalid persisted job ledger")
            for ident, j in old.items():
                require(JOB_ID.fullmatch(ident) and j["id"] == ident, "invalid job identity")
                if j["status"] in ("PREFLIGHT_RUNNING","REPLAY_RUNNING"):
                    j["status"] = "INTERRUPTED"
                self.jobs[ident] = j
            self.save()

    def binding(self, day):
        return sha256(canonical({"worker_sha": self.config["worker_sha"],
                                "block_device": self.config["block_device"],
                                "qualification": self.config["qualification"],
                                "session": self.config["sessions"][day]})).hexdigest()

    def save(self):
        atomic_json(self.ledger, self.jobs, MAX_PROOF)

    def run(self, ident, execute):
        try:
            job = dict(self.jobs[ident])
            artifact, payload = self.worker.run(job, execute)
            if execute:
                atomic_json(self.state/(ident+".result.json"),payload,MAX_PROJECTION)
            with self.lock:
                j = self.jobs[ident]
                j["worker_artifact"] = artifact
                if execute:
                    j["status"] = "COMPLETE"
                    j["result"] = {k:v for k,v in payload.items() if k not in ("opportunities","crossings")}
                else:
                    j["status"] = "READY" if payload["gate"] == "ELIGIBLE_FOR_EXPLICIT_MANUAL_EXECUTION" else "BLOCKED"
                    j["preflight"] = payload
                    j["proof_sha256"] = payload["proof_sha256"]
                self.save()
        except Exception:
            with self.lock:
                self.jobs[ident]["status"] = "REPORT_UNAVAILABLE" if execute else "FAILED"
                self.jobs[ident]["error"] = "Worker or report verification failed; inspect isolated worker logs. No automatic retry."
                self.save()
        finally:
            with self.lock:
                self.active = None

    def start(self, j, execute):
        require(self.active is None, "another manual replay is active")
        off_market()
        self.active = j["id"]
        j["status"] = "REPLAY_RUNNING" if execute else "PREFLIGHT_RUNNING"
        self.save()
        threading.Thread(target=self.run,args=(j["id"],execute),daemon=True).start()

    def request(self, r):
        require(isinstance(r,dict), "invalid request")
        op = r.get("op")
        with self.lock:
            if op == "catalog":
                require(set(r)=={"op"}, "invalid catalog request")
                return {"scanner":"IV_SCANNER","sessions":sorted(self.config["sessions"],reverse=True),
                        "jobs":list(self.jobs.values()),"busy":self.active is not None,
                        "automatic_execution":False}
            if op == "preflight":
                require(set(r)=={"op","session"} and r["session"] in self.config["sessions"],
                        "date has no operator-pinned detached inputs")
                require(self.active is None, "another manual replay is active")
                require(len(self.jobs)<31,"dashboard job capacity reached")
                off_market()
                j={"id":secrets.token_hex(12),"session":r["session"],"status":"CREATED", "binding":self.binding(r["session"])}
                self.jobs[j["id"]]=j
                self.start(j,False)
                return {**j}
            ident=r.get("id")
            require(isinstance(ident,str) and JOB_ID.fullmatch(ident) and ident in self.jobs,"unknown job")
            j=self.jobs[ident]
            if op == "job":
                require(set(r)=={"op","id"},"invalid job request")
                return {**j}
            if op == "execute":
                require(set(r)=={"op","id","proof_sha256"} and j["status"]=="READY"
                        and r["proof_sha256"]==j["proof_sha256"]
                        and isinstance(j.get("preflight",{}).get("coverage_sha256"),str)
                        and HEX64.fullmatch(j["preflight"]["coverage_sha256"]),
                        "explicit matching reviewed preflight required; repeat older preflight")
                require(j["session"] in self.config["sessions"] and j["binding"]==self.binding(j["session"]),
                        "session catalog or qualification changed; new preflight required")
                self.start(j,True)
                return {**j}
            if op == "rows":
                require(set(r)=={"op","id","kind","offset","index"} and j["status"]=="COMPLETE"
                        and r["kind"] in ("accepted","qualified","crossings")
                        and r["index"] in ("BOTH",*SYMBOLS) and type(r["offset"]) is int
                        and 0<=r["offset"]<=MAX_ROWS,"invalid result page")
                payload=strict_json(read_regular(self.state/(ident+".result.json"),MAX_PROJECTION))
                rows=payload["crossings"] if r["kind"]=="crossings" else payload["opportunities"]
                if r["kind"]=="accepted":
                    rows=[x for x in rows if x["decision"]=="ACCEPTED"]
                if r["index"]!="BOTH":
                    rows=[x for x in rows if x["underlying"]==r["index"]]
                return {"rows":rows[r["offset"]:r["offset"]+50],"total":len(rows),"offset":r["offset"]}
            raise ValueError("unsupported local operation")


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.connection.settimeout(3)
        uid=struct.unpack("3i",self.connection.getsockopt(socket.SOL_SOCKET,socket.SO_PEERCRED,12))[1]
        if uid != self.server.gateway_uid:
            return
        try:
            raw=self.rfile.readline(MAX_REQUEST+1)
            require(len(raw)<=MAX_REQUEST and raw.endswith(b"\n"),"invalid local request")
            result={"ok":True,"data":self.server.controller.request(strict_json(raw))}
        except (ValueError,KeyError,TypeError,OSError,OverflowError,RecursionError) as e:
            result={"ok":False,"error":str(e)[:200]}
        raw=canonical(result)+b"\n"
        if len(raw)>MAX_RESPONSE:
            raw=b'{"ok":false,"error":"dashboard response limit"}\n'
        self.wfile.write(raw)


def main():
    if sys.argv[1:] == ["--verify-runtime-identity"]:
        verify_runtime_identity()
        return
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--catalog",required=True,type=Path)
    p.add_argument("--state",required=True,type=Path)
    p.add_argument("--socket",required=True,type=Path)
    p.add_argument("--gateway-uid",required=True,type=int)
    a=p.parse_args()
    require(os.geteuid()==0 and a.gateway_uid>0,"explicit dedicated local gateway UID required")
    info=a.state.lstat()
    require(a.state.resolve(strict=True)==a.state and info.st_uid==0 and stat.S_IMODE(info.st_mode)==0o700,
            "private root-owned state directory required")
    os.umask(0o077)
    config=read_catalog(a.catalog)
    with socketserver.UnixStreamServer(str(a.socket),Handler) as server:
        server.gateway_uid=a.gateway_uid
        server.controller=Controller(config,a.state)
        a.socket.chmod(0o660)
        server.serve_forever()


if __name__=="__main__":
    main()
