"""Offline evidence review. Never collect market data or run a live workload."""
from datetime import datetime, time, timedelta
from hashlib import sha256
import json
from pathlib import Path
import re
from zoneinfo import ZoneInfo

from app.backtesting.iv_replay_qualification import validate_record, MAX_RECORD
from app.backtesting.iv_replay_isolation import validate_limits, device_identity, UNIT

IST=ZoneInfo("Asia/Kolkata")
SHA=re.compile(r"[a-f0-9]{40}")
DIGEST=re.compile(r"[a-f0-9]{64}")
LANES={"spot","options","futures"}
SCANNERS={"EARLY_IMPULSE_PRO","POSITIONING","VPT_X"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def pinned_json(path, pin, *, limit=32_000_000):
    require(isinstance(pin,str) and DIGEST.fullmatch(pin),"invalid evidence SHA256")
    with Path(path).open("rb") as stream:
        raw=stream.read(limit+1)
    require(0<len(raw)<=limit and sha256(raw).hexdigest()==pin,"evidence checksum or size mismatch")
    return json.loads(raw)


def aware(value):
    dt=datetime.fromisoformat(value)
    require(dt.utcoffset() is not None,"evidence timestamp lacks timezone")
    return dt


def exact(value, expected):
    return type(value) is int and value==expected


def positive(value):
    return type(value) is int and value>0


def validate_worker_record(doc, replay_sha):
    """Check detached evidence shape and same caps; actual CLI rechecks host."""
    ctx=doc["context"]
    require(SHA.fullmatch(replay_sha) and ctx["code_sha"]==replay_sha,"qualification code mismatch")
    for name in ("machine_sha256","boot_sha256"):
        require(isinstance(ctx[name],str) and DIGEST.fullmatch(ctx[name]),"invalid qualification identity")
    c=ctx["controls"]
    require(positive(c["dedicated_uid"]) and Path(c["cgroup"]).name==UNIT,"wrong worker identity")
    # Detached record checks syntax only; the actual worker verifies sysfs lineage.
    device_identity(c.get("filesystem_device"))
    # Reuse the existing limit policy, not a new set of looser thresholds.
    kernel={"cpu.max":f'{c["cpu_quota_us"]} {c["cpu_period_us"]}',
            "memory.max":str(c["memory_max_bytes"]),"memory.swap.max":str(c["swap_max_bytes"]),
            "pids.max":str(c["tasks_max"]),
            "io.max":f'{c["device"]} rbps={c["read_bytes_per_second"]} wbps={c["write_bytes_per_second"]}'}
    verified=validate_limits(kernel.__getitem__,device=c["device"])
    require(all(type(c[k]) is type(v) and c[k]==v for k,v in verified.items()),"worker controls mismatch")
    validate_record(doc,ctx,require_load=True)
    start,end=aware(doc["started_at"]).astimezone(IST),aware(doc["ended_at"]).astimezone(IST)
    # Match launcher normal weekday window, not an exchange-holiday guess.
    require(0<(end-start).total_seconds()<=14400,"qualification time window")
    day=start.date()
    while day<=end.date():
        if day.weekday()<5:
            opening=datetime.combine(day,time(9),IST)
            closing=datetime.combine(day,time(15,46),IST)
            require(end<=opening or start>=closing,"qualification overlapped normal market window")
        day+=timedelta(days=1)
    return ctx,start,end


def validate_scanners(summary):
    evidence=summary["independent_scanner_evidence"]
    require(set(evidence)==SCANNERS,"missing independent scanner evidence")
    for name, row in evidence.items():
        n=row["attempts"]
        require(type(n) is int and n>=2 and all(exact(row.get(k),n) for k in
                ("successful_samples","active_samples","orders_off_samples","no_owned_socket_samples"))
                and row["stable_observed_identity"] is True,name+": incomplete independent scanner window")
        symbols=row["evaluation_deltas_by_symbol"]
        require(set(symbols)=={"NIFTY","BANKNIFTY"} and all(positive(v) for v in symbols.values()),
                name+": missing independent per-index evaluation progress")
        # Optional counters differ by scanner. Fail on any observed increase;
        # missing counters remain unknown, not zero.
        for k in ("observer_errors","input_faults","publication_failures","publication_faults",
                  "over_budget_cycles","background_faults"):
            v=row["counter_deltas"].get(k)
            require(v is None or exact(v,0),name+": "+k+" increased")
    iv=summary["iv_evaluation_evidence"]
    require(positive(iv["distinct_sampled_evaluation_timestamps"])
            and iv["distinct_sampled_evaluation_timestamps"]>=2,"IV evaluation progress absent")


def validate_observation(doc, probe, deployed_sha, phase):
    require(doc["schema_version"]==probe.SCHEMA_VERSION
            and doc["evidence_kind"]=="market_hours_integrity_observation"
            and doc["phase"]==phase and doc["expected_sha"]==deployed_sha
            and doc["collector_sha256"]==probe.collector_sha256(),"market observation revision or phase mismatch")
    identity=doc["identity_start"]
    require(probe.valid_identity(identity,deployed_sha) and identity==doc["identity_end"],
            "market runtime identity changed")
    start,end=aware(doc["started_at"]),aware(doc["ended_at"])
    duration,interval=doc["requested_duration_seconds"],doc["interval_seconds"]
    elapsed=probe.number(doc["duration_seconds"])
    require(type(duration) is int and 900<=duration<=3600 and type(interval) is int and 10<=interval<=60
            and elapsed is not None and elapsed>=duration and (end-start).total_seconds()>=duration,
            "market observation window incomplete")
    require(start.astimezone(IST).date()==end.astimezone(IST).date(),"market window crossed session date")
    rows=doc["samples"]
    require(isinstance(rows,list) and 1<=len(rows)<=362,"invalid market sample list")
    start_ms,end_ms=start.timestamp()*1000,end.timestamp()*1000
    for row in rows:
        offset=probe.number(row.get("offset_seconds"))
        before,after=probe.count(row.get("wall_start_ms")),probe.count(row.get("wall_end_ms"))
        require(offset is not None and before is not None and after is not None
                and start_ms-1<=before<=after<=end_ms+1 and abs(before-start_ms-offset*1000)<=2000,
                "market observation sample timeline mismatch")
    computed=probe.summarize(rows,duration=duration,interval=interval,identity_start=identity,
                             identity_end=doc["identity_end"])
    require(computed["observation_complete"] is True and computed==doc["summary"],
            "market observation failed or recomputed summary mismatch")
    validate_scanners(computed)
    # No inference of event equality from sampled counters.
    return identity,start,end,computed


def validate_benchmark(report):
    """Check existing strict primary callback and durable FIFO benchmark output.

    Caller must independently establish origin/exact-head CI artifact identity.
    This is a synthetic callback benchmark, not real broker/strategy latency.
    """
    n=report.get("expected")
    require(positive(n) and report.get("result")=="PASS"
            and all(exact(report.get(k),n) for k in ("accepted","healthy_consumer_delivered","durable_committed"))
            and exact(report.get("rejected"),0)
            and report.get("recorder_process") is True and report.get("exact_live_fifo_by_key") is True
            and report.get("exact_durable_fifo_by_key") is True
            and report.get("latency_gate_scope")=="PRIMARY_RECEIVE_TO_CONSUMER_COMPLETION_STRICT_MAX",
            "benchmark did not prove isolated delivery/durability/FIFO accounting")
    primary=report["primary_live_latency"]
    require(primary["measurement"]=="NORMALIZED_RECEIVE_MONOTONIC_TO_PRIMARY_CONSUMER_CALLBACK_COMPLETION"
            and positive(primary["budget_ns"]) and primary["budget_ns"]<=500_000_000
            and exact(primary["expected"],n) and primary["violations"]==[]
            and set(primary["lanes"])==LANES,"strict live callback budget/evidence missing")
    budget=primary["budget_ns"]
    counts=0
    for lane,row in primary["lanes"].items():
        count=row["expected"]
        require(positive(count) and exact(row["sample_count"],count)
                and all(exact(row[k],0) for k in ("invalid_clock_count","over_budget_count"))
                and type(row["max_ns"]) is int and 0<=row["max_ns"]<=budget,
                lane+": live event max or sample coverage failed")
        counts+=count
    require(counts==n,"live event count mismatch")
    projection=primary["projection"]; consumer=primary["consumer"]
    require(projection["ready"] is True and projection["error"] is None
            and exact(projection["processed"],n)
            and all(exact(projection[k],0) for k in ("rejected","overflow","invalid_clock_count","over_500ms_count"))
            and type(projection["max_lag_ns"]) is int and 0<=projection["max_lag_ns"]<=budget,
            "primary projection evidence failed")
    require(consumer["status"]=="RUNNING" and consumer["primary_live"] is True
            and all(exact(consumer[k],n) for k in ("accepted","processed","live_receive_to_callback_count"))
            and all(exact(consumer[k],0) for k in ("rejected","errors","live_receive_to_callback_clock_unavailable",
                                                  "live_receive_to_callback_over_500ms"))
            and type(consumer["live_receive_to_callback_max_ns"]) is int
            and 0<=consumer["live_receive_to_callback_max_ns"]<=budget,"primary consumer evidence failed")
    ipc=report["recorder_ipc"]; history=report["historical_materialization"]
    require(exact(ipc["ipc_acked"],n) and all(exact(ipc[k],0) for k in
            ("ipc_ack_timeouts","ipc_uncertain","ipc_rejected")),"durable ACK reconciliation failed")
    require(history["latency_budget_ms"] is None and exact(history["count"],n)
            and exact(history["ingress_timestamp_count"],n) and exact(history["invalid_clock_count"],0)
            and type(history["over_budget_count"]) is int and 0<=history["over_budget_count"]<=n
            and type(history["max_ns"]) is int and history["max_ns"]>=0,
            "historical materialization reconciliation failed")


def review(qualification,before,after,benchmark,*,probe,replay_sha,deployed_sha,benchmark_head_sha):
    """Same-host, non-overlapping observation review; never a deployment gate override."""
    require(SHA.fullmatch(deployed_sha) and benchmark_head_sha==replay_sha,
            "provided benchmark head must match replay candidate SHA")
    ctx,start,end=validate_worker_record(qualification,replay_sha)
    a,_,before_end,_=validate_observation(before,probe,deployed_sha,"baseline")
    b,after_start,_,_=validate_observation(after,probe,deployed_sha,"recovery")
    require(a==b and a["host_id_sha256"]==ctx["machine_sha256"]
            and a["boot_id_sha256"]==ctx["boot_sha256"] and a["kernel"]==ctx["kernel_release"],
            "observations and qualification do not identify same host/boot and stable deployed service")
    require(before_end<=start<end<=after_start,"market observations must bracket off-market qualification")
    validate_benchmark(benchmark)
    return {"contract":"iv-offline-release-evidence-review-v1","status":"EVIDENCE_CONSISTENT_FOR_MANUAL_REVIEW",
            "candidate_sha":replay_sha,"observed_deployed_sha":deployed_sha,
            "qualification":"SYNTHETIC_READER_LOAD_MATCHED",
            "market_observation":"SEPARATE_BEFORE_AFTER_WINDOWS_NO_CONCURRENT_REPLAY",
            "scanner_observation":"INDEPENDENT_PER_INDEX_PROGRESS_IN_BOTH_WINDOWS",
            "benchmark":"PROVIDED_STRICT_500MS_SYNTHETIC_CALLBACK_AND_DURABLE_FIFO_REPORT_CONSISTENT",
            "benchmark_origin_authenticated":False,"actual_live_strategy_latency_proven":False,
            "continuous_live_feed_certified":False,"production_recorder_certified":False,
            "production_certified":False,"authorizes_replay_or_deployment":False,
            "notes":["No concurrent replay during market hours. Sampled observations do not prove continuity between windows.",
                     "Benchmark SHA is operator supplied; verify the originating CI artifact/run independently.",
                     "No 500ms historical materialization requirement; no strategy accuracy or live alert delivery claim."]}
