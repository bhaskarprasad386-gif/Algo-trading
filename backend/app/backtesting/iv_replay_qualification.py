"""Manual, no-market-data qualification for the exact isolated replay worker."""
from datetime import datetime, timezone
from hashlib import sha256
from math import isfinite
import errno
import json
import os
from pathlib import Path
import socket
import tempfile

CONTRACT="iv-offline-worker-qualification-v5"
LOAD_CADENCE=5
LOAD_COUNTS={"option_rows":216000,"futures_rows":9000,"spot_rows":9000,"frames":9000,
             "minute_buckets_per_index":375}
MAX_RECORD=64*1024
LIMIT_KEYS=("cpu_quota_us","cpu_period_us","memory_max_bytes","swap_max_bytes","tasks_max",
            "device","filesystem_device","read_bytes_per_second","write_bytes_per_second","cgroup","dedicated_uid")


def qualification_context(isolation):
    from app.backtesting.iv_replay_job import runtime_signature
    def fingerprint(path):
        return sha256(Path(path).read_bytes().strip()).hexdigest()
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


def run_qualification(root,out,isolation,*,synthetic_load=False):
    from app.backtesting.iv_replay_isolation import guard_output,worker_sample,worker_measurement,verify_protected_paths
    from app.backtesting.iv_replay_job import fsync_dir
    guard_output(out)
    started_at=datetime.now(timezone.utc).isoformat()
    before=worker_sample(isolation)
    context=qualification_context(isolation)
    for path in (root,Path("/srv/iv-replay/code"),Path("/srv/iv-replay/venv")):
        if os.access(path,os.W_OK): raise ValueError("replay protected research path writable")
    if isolation.get("private_run_ipc_isolated") is not True:
        raise ValueError("actual worker private /run IPC isolation not verified")
    if isolation.get("io_device_topology_verified") is not True:
        raise ValueError("actual worker filesystem/I/O disk topology not verified")
    verify_protected_paths()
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
        load=None
        bootstrap=None
        if synthetic_load:
            from app.backtesting.iv_replay_benchmark import benchmark
            # Only two synthetic databases in this private staging directory.
            # Delete these newly generated files; never delete real archives.
            load=benchmark(LOAD_CADENCE,p)
            for name in ("synthetic_iv.sqlite","synthetic_futures.sqlite"):
                (p/name).unlink()
            from app.backtesting.iv_replay_bootstrap import probe_evaluator_bootstrap
            bootstrap=probe_evaluator_bootstrap()
        telemetry=worker_measurement(before,worker_sample(isolation))
        ended_at=datetime.now(timezone.utc).isoformat()
        report={"contract":CONTRACT,"context":context,
                "checks":{"internet_socket_families_denied":denied,"protected_paths_inaccessible":True,
                          "research_roots_read_only":True,"private_output_roundtrip":True,
                          "private_run_ipc_isolated":True,"io_device_topology_verified":True},
                "worker_resource_measurement":telemetry,"status":"QUALIFIED_OFFLINE_WORKER",
                "started_at":started_at,"ended_at":ended_at,"synthetic_reader_load":load,"evaluator_bootstrap":bootstrap,
                "real_market_data_used":False,"evaluator_executed":False,
                "live_feed_continuity_certified":False,"production_recorder_certified":False}
        validate_record(report,context,require_load=synthetic_load)
        raw=json.dumps(report,sort_keys=True,separators=(",",":"),allow_nan=False).encode()
        with (p/"qualification.json").open("xb") as f:
            f.write(raw); f.flush(); os.fsync(f.fileno())
        fsync_dir(p)
        final=out/("iv-qualification-"+os.urandom(12).hex())
        os.rename(p,final); fsync_dir(out)
    return final/"qualification.json",sha256(raw).hexdigest()


def validate_record(record,context,*,require_load=False):
    if (not isinstance(record,dict) or record.get("contract")!=CONTRACT
            or record.get("status")!="QUALIFIED_OFFLINE_WORKER" or record.get("context")!=context
            or record.get("real_market_data_used") is not False or record.get("evaluator_executed") is not False
            or record.get("live_feed_continuity_certified") is not False
            or record.get("production_recorder_certified") is not False):
        raise ValueError("replay worker qualification does not match current code, kernel, boot or limits")
    expected={"internet_socket_families_denied":{"AF_INET":True,"AF_INET6":True},
              "protected_paths_inaccessible":True,"research_roots_read_only":True,"private_output_roundtrip":True,
              "private_run_ipc_isolated":True,"io_device_topology_verified":True}
    if record.get("checks")!=expected or any(record["checks"][k] is not True for k in ("private_run_ipc_isolated","io_device_topology_verified")):
        raise ValueError("replay worker qualification checks incomplete")
    if require_load or record.get("synthetic_reader_load") is not None or record.get("evaluator_bootstrap") is not None:
        validate_load(record,context)


def positive(value):
    return type(value) in (int,float) and isfinite(value) and value>0


def validate_reader_load(load):
    """Common exact no-date workload/accounting contract for CI and worker."""
    if (not isinstance(load,dict) or load.get("contract")!="iv-replay-synthetic-reader-benchmark-v1"
            or load.get("synthetic_only") is not True or load.get("cadence_seconds")!=LOAD_CADENCE
            or load.get("indices")!=["NIFTY","BANKNIFTY"]
            or any(type(load.get(k)) is not int or load[k]!=v for k,v in LOAD_COUNTS.items())
            or any(load.get(k) is not False for k in
                   ("actual_archive_or_vps_certified","live_latency_measured","evaluator_executed"))):
        raise ValueError("full synthetic reader load qualification missing or inconsistent")
    for key in ("source_bytes","fixture_generation_seconds","reader_wall_seconds","reader_cpu_seconds",
                "process_peak_rss_bytes_including_fixture","option_rows_per_second"):
        if not positive(load.get(key)):
            raise ValueError("invalid synthetic load measurement: "+key)
    if load["source_bytes"]>128*1024**2:
        raise ValueError("synthetic load exceeded bounded fixture size")


def validate_load(record,context):
    """Confirm exact workload accounting, not a throughput/production SLA."""
    load=record.get("synthetic_reader_load")
    validate_reader_load(load)
    from app.backtesting.iv_replay_bootstrap import validate_bootstrap
    bootstrap=record.get("evaluator_bootstrap")
    validate_bootstrap(bootstrap)
    controls=context.get("controls",{})
    measurement=record.get("worker_resource_measurement")
    if (not isinstance(measurement,dict) or measurement.get("contract")!="iv-replay-worker-resource-v1"
            or measurement.get("scope")!="CURRENT_ISOLATED_ATTEMPT_BEFORE_PUBLICATION"
            or measurement.get("live_feed_continuity_certified") is not False
            or measurement.get("production_latency_measured") is not False
            or not positive(measurement.get("wall_seconds"))
            or measurement["wall_seconds"]+0.02<load["reader_wall_seconds"]+load["fixture_generation_seconds"]+bootstrap["bootstrap_seconds"]):
        raise ValueError("synthetic load missing worker resource measurement")
    events=measurement.get("memory_event_delta",{})
    cpu=measurement.get("cpu_delta",{})
    io=measurement.get("io_delta",{})
    if (not isinstance(events,dict) or events.get("oom")!=0 or events.get("oom_kill")!=0
            or events.get("oom_group_kill",0)!=0 or not positive(cpu.get("usage_usec"))
            or not positive(io.get("wbytes"))):
        raise ValueError("synthetic load cgroup resource accounting incomplete or OOM")
    limit=controls.get("memory_max_bytes")
    observed=[measurement.get("memory_current_bytes"),measurement.get("process_peak_rss_bytes"),
              load["process_peak_rss_bytes_including_fixture"]]
    if measurement.get("memory_peak_bytes") is not None:
        observed.append(measurement["memory_peak_bytes"])
    if not positive(limit) or any(not positive(v) or v>limit for v in observed):
        raise ValueError("synthetic load memory measurement exceeds limit or missing")
    started=datetime.fromisoformat(record["started_at"])
    ended=datetime.fromisoformat(record["ended_at"])
    if (started.utcoffset() is None or ended.utcoffset() is None or ended<=started
            or (ended-started).total_seconds()+2<measurement["wall_seconds"]):
        raise ValueError("synthetic load qualification timeline invalid")


def verify_qualification(path,pin,isolation,*,require_load=False):
    """Pinned operator-provided evidence, not a cryptographic host attestation."""
    if path.stat().st_size>MAX_RECORD: raise ValueError("worker qualification record too large")
    with path.open("rb") as stream:
        raw=stream.read(MAX_RECORD+1)
    if len(raw)>MAX_RECORD or sha256(raw).hexdigest()!=pin:
        raise ValueError("worker qualification record checksum mismatch")
    record=json.loads(raw)
    validate_record(record,qualification_context(isolation),require_load=require_load)
    return {"qualification_sha256":pin,"qualified_offline_worker":True,"private_run_ipc_isolated":True,
            "synthetic_reader_load_qualified":record.get("synthetic_reader_load") is not None,
            "evaluator_bootstrap_qualified":record.get("evaluator_bootstrap") is not None,
            "live_feed_continuity_certified":False,"production_recorder_certified":False}
