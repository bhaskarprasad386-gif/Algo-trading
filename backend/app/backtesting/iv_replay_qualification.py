"""Manual, no-market-data qualification for the exact isolated replay worker."""
from hashlib import sha256
import errno
import json
import os
from pathlib import Path
import socket
import tempfile

CONTRACT="iv-offline-worker-qualification-v1"
MAX_RECORD=64*1024
LIMIT_KEYS=("cpu_quota_us","cpu_period_us","memory_max_bytes","swap_max_bytes","tasks_max",
            "device","read_bytes_per_second","write_bytes_per_second","cgroup","dedicated_uid")


def qualification_context(isolation):
    from app.backtesting.iv_replay_job import runtime_signature
    def fingerprint(path):
        return sha256(Path(path).read_bytes()).hexdigest()
    return {"code_sha":os.environ["IV_REPLAY_CODE_SHA"],"runtime":runtime_signature(),
            "machine_sha256":fingerprint("/etc/machine-id"),
            "boot_sha256":fingerprint("/proc/sys/kernel/random/boot_id"),
            "kernel_release":os.uname().release,"controls":{k:isolation[k] for k in LIMIT_KEYS}}


def socket_fence():
    """Attempt socket creation only; never connect, resolve DNS or send packets."""
    denied={}
    for name in ("AF_INET","AF_INET6"):
        family=getattr(socket,name)
        try:
            s=socket.socket(family,socket.SOCK_STREAM)
        except OSError as exc:
            if exc.errno not in (errno.EPERM,errno.EACCES,errno.EAFNOSUPPORT,errno.EPROTONOSUPPORT):
                raise ValueError("unexpected socket fence result") from exc
            denied[name]=True
        else:
            s.close()
            raise ValueError("replay socket family fence is not enforced: "+name)
    return denied


def run_qualification(root,out,isolation):
    from app.backtesting.iv_replay_isolation import guard_output,worker_sample,worker_measurement
    from app.backtesting.iv_replay_job import fsync_dir
    guard_output(out)
    before=worker_sample(isolation)
    context=qualification_context(isolation)
    for path in (root,Path("/srv/iv-replay/code"),Path("/srv/iv-replay/venv")):
        if os.access(path,os.W_OK): raise ValueError("replay protected research path writable")
    for path in ("/run","/opt","/var/lib/algo-trading","/home"):
        if os.access(path,os.R_OK|os.X_OK):
            raise ValueError("replay production path accessible: "+path)
    denied=socket_fence()
    # Probe only worker-owned dedicated output; no production sentinel writes.
    with tempfile.TemporaryDirectory(dir=out,prefix=".iv-replay-qualification-") as temp:
        p=Path(temp)
        payload=b"iv-offline-replay-private-output-probe"
        probe=p/"probe"
        with probe.open("xb") as f:
            f.write(payload); f.flush(); os.fsync(f.fileno())
        if probe.read_bytes()!=payload: raise ValueError("private replay output probe mismatch")
        probe.unlink()
        telemetry=worker_measurement(before,worker_sample(isolation))
        report={"contract":CONTRACT,"context":context,
                "checks":{"internet_socket_families_denied":denied,"protected_paths_inaccessible":True,
                          "research_roots_read_only":True,"private_output_roundtrip":True},
                "worker_resource_measurement":telemetry,"status":"QUALIFIED_OFFLINE_WORKER",
                "real_market_data_used":False,"evaluator_executed":False,
                "live_feed_continuity_certified":False,"production_recorder_certified":False}
        raw=json.dumps(report,sort_keys=True,separators=(",",":"),allow_nan=False).encode()
        with (p/"qualification.json").open("xb") as f:
            f.write(raw); f.flush(); os.fsync(f.fileno())
        fsync_dir(p)
        final=out/("iv-qualification-"+os.urandom(12).hex())
        os.rename(p,final); fsync_dir(out)
    return final/"qualification.json",sha256(raw).hexdigest()


def validate_record(record,context):
    if (not isinstance(record,dict) or record.get("contract")!=CONTRACT
            or record.get("status")!="QUALIFIED_OFFLINE_WORKER" or record.get("context")!=context
            or record.get("real_market_data_used") is not False or record.get("evaluator_executed") is not False
            or record.get("live_feed_continuity_certified") is not False
            or record.get("production_recorder_certified") is not False):
        raise ValueError("replay worker qualification does not match current code, kernel, boot or limits")
    expected={"internet_socket_families_denied":{"AF_INET":True,"AF_INET6":True},
              "protected_paths_inaccessible":True,"research_roots_read_only":True,"private_output_roundtrip":True}
    if record.get("checks")!=expected:
        raise ValueError("replay worker qualification checks incomplete")


def verify_qualification(path,pin,isolation):
    """Pinned operator-provided evidence, not a cryptographic host attestation."""
    if path.stat().st_size>MAX_RECORD: raise ValueError("worker qualification record too large")
    with path.open("rb") as stream:
        raw=stream.read(MAX_RECORD+1)
    if len(raw)>MAX_RECORD or sha256(raw).hexdigest()!=pin:
        raise ValueError("worker qualification record checksum mismatch")
    validate_record(json.loads(raw),qualification_context(isolation))
    return {"qualification_sha256":pin,"qualified_offline_worker":True,
            "live_feed_continuity_certified":False,"production_recorder_certified":False}
