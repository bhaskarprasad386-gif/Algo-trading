"""Repeat the unchanged two-core segmented admission gate; never average away failures."""
from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import signal
import subprocess
import sys

BACKEND = Path(__file__).resolve().parents[1]
REPO = BACKEND.parent
LANES = {"spot", "options", "futures"}
RATE = 2000
P99_BUDGET_MS = 500
SCENARIOS = (("segmented-60k", 30, False), ("coarse-segmented-120k", 60, True))


def verify_report(report: dict, seconds: int, coarse: bool) -> list[str]:
    expected = RATE * seconds
    errors = []
    required = {
        "result": "PASS", "expected": expected, "accepted": expected,
        "rejected": 0, "durable_committed": expected,
        "healthy_consumer_delivered": expected,
        "external_durable_delivered": [expected, expected],
        "exact_live_fifo_by_key": True, "exact_durable_fifo_by_key": True,
        "blocked_consumer_fenced": True, "cpu_affinity_count": 2,
        "tick_rate": RATE, "duration_seconds": seconds,
        "p99_budget_ms": P99_BUDGET_MS, "checkpoint_delay_ms": 5,
        "external_cpu_budget_fraction": .20, "recorder_process": True,
        "continuation_admission": True, "microbatch_admission": True,
        "segmented_spool": True, "coarse_source_time": coarse,
    }
    for key, value in required.items():
        actual = report.get(key)
        if actual != value or (type(value) is bool and type(actual) is not bool):
            errors.append(key)
    ipc = report.get("recorder_ipc")
    if not isinstance(ipc, dict):
        ipc = {}
    for key, value in (("ipc_acked", expected), ("ipc_ack_timeouts", 0),
                       ("ipc_uncertain", 0), ("ipc_rejected", 0)):
        if ipc.get(key) != value:
            errors.append(key)
    api = report.get("api_pressure")
    if not isinstance(api, dict):
        api = {}
    def sufficient(key, minimum):
        value = api.get(key)
        return type(value) is int and value >= minimum
    if (api.get("cpu_budget_fraction") != .15
            or not sufficient("successful_requests", seconds * 50)
            or not sufficient("complete_roster_responses", 1)
            or not sufficient("liveness_success", 1)):
        errors.append("api_pressure")
    history = report.get("historical_materialization")
    if (not isinstance(history, dict)
            or type(history.get("budget_ms")) is not int or history["budget_ms"] != 500
            or type(history.get("count")) is not int or history["count"] != expected
            or type(history.get("ingress_timestamp_count")) is not int
            or history["ingress_timestamp_count"] != expected
            or type(history.get("over_budget_count")) is not int
            or not 0 <= history["over_budget_count"] <= expected // 100
            or type(history.get("invalid_clock_count")) is not int or history["invalid_clock_count"] != 0
            or type(history.get("max_ns")) is not int or history["max_ns"] < 0
            or history.get("measurement") != "INGRESS_RECEIVE_WALL_TO_SQLITE_COMMIT"):
        errors.append("historical_materialization")
    lanes = report.get("lanes")
    if not isinstance(lanes, dict):
        lanes = {}
    if set(lanes) != LANES:
        errors.append("lane_roster")
    for lane in LANES:
        info = lanes.get(lane)
        if not isinstance(info, dict):
            info = {}
        p99 = info.get("p99_ms")
        if (info.get("status") != "RUNNING" or type(p99) not in (int, float)
                or not math.isfinite(p99) or not 0 <= p99 <= P99_BUDGET_MS):
            errors.append(f"{lane}.p99")
    return errors


def read_report(log: Path) -> dict:
    # Preserve the last complete report, including structured latency
    # failure evidence. A failed child can never pass merely by emitting JSON.
    latest = {}
    with log.open(encoding="utf-8", errors="replace") as stream:
        for line in stream:
            if line.startswith("LATENCY_FAILURE_EVIDENCE="):
                line = line.split("=", 1)[1]
            elif not line.startswith("{"):
                continue
            try:
                report = json.loads(line)
            except ValueError:
                continue
            if isinstance(report, dict) and "lanes" in report and "result" in report:
                latest = report
    return latest


def git(*args: str) -> str:
    return subprocess.check_output(["git", "-C", str(REPO), *args], text=True).strip()


def assert_checkout(sha: str) -> None:
    dirty = git("status", "--porcelain", "--untracked-files=normal")
    if git("rev-parse", "HEAD") != sha or dirty:
        raise RuntimeError("checkout changed during qualification:\n" + dirty)


def run_one(log: Path, seconds: int, coarse: bool, timeout: int) -> dict:
    command = [
        sys.executable, str(BACKEND / "benchmarks/benchmark_shared_index_production_paced.py"),
        "--recorder-process", "--continuation-admission", "--microbatch-admission",
        "--segmented-spool", "--external-consumers", "--api-pressure",
        "--checkpoint-delay-ms", "5", "--external-cpu-fraction", "0.20",
        "--api-cpu-fraction", "0.15", "--cpu-cores", "2", "--rate", str(RATE),
        "--seconds", str(seconds), "--p99-budget-ms", str(P99_BUDGET_MS),
    ]
    if coarse:
        command.append("--coarse-source-time")
    # Keep generated bytecode out of the candidate checkout, including
    # imports inside spawned recorder/API/consumer processes.
    with log.open("x", encoding="utf-8") as output:
        child = subprocess.Popen(command, cwd=BACKEND,
                                 env={**os.environ, "PYTHONPATH": str(BACKEND),
                                      "PYTHONDONTWRITEBYTECODE": "1"},
                                 stdout=output, stderr=subprocess.STDOUT, start_new_session=True)
        timed_out = False
        try:
            code = child.wait(timeout=timeout)
        except (subprocess.TimeoutExpired, KeyboardInterrupt) as exc:
            timed_out = isinstance(exc, subprocess.TimeoutExpired)
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            code = child.wait()
            if not timed_out:
                raise
    report = read_report(log)
    errors = verify_report(report, seconds, coarse)
    if code != 0:
        errors.append("nonzero_exit")
    if timed_out:
        errors.append("timeout")
    return {"result": "FAIL" if errors else "PASS", "errors": errors,
            "exit_code": code, "log": log.name, "report": report}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path, help="new directory outside checkout")
    parser.add_argument("--repeats", type=int, default=3, choices=range(3, 11))
    parser.add_argument("--timeout-seconds", type=int, default=300)
    args = parser.parse_args()
    if args.timeout_seconds < 120:
        parser.error("timeout must be at least 120 seconds")
    if sys.platform != "linux" or len(os.sched_getaffinity(0)) < 2:
        parser.error("requires Linux and two available CPUs")
    dirty = git("status", "--porcelain", "--untracked-files=normal")
    if dirty:
        parser.error("qualification requires a clean checkout:\n" + dirty)
    sha = git("rev-parse", "HEAD")
    output = args.output.resolve()
    if output == REPO or REPO in output.parents:
        parser.error("output must be outside the checkout")
    output.mkdir(parents=True, exist_ok=False)
    rows = []
    summary = {"checkout_sha": sha, "repeats": args.repeats, "required_runs": 2 * args.repeats,
               "p99_budget_ms": P99_BUDGET_MS, "result": "INCOMPLETE", "runs": rows}
    summary_path = output / "summary.json"

    def save():
        temporary = output / "summary.tmp"
        temporary.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
        temporary.replace(summary_path)

    save()
    for repeat in range(1, args.repeats + 1):
        for name, seconds, coarse in SCENARIOS:
            assert_checkout(sha)
            result = run_one(output / f"{repeat:02d}-{name}.log", seconds, coarse, args.timeout_seconds)
            rows.append({"round": repeat, "scenario": name, **result})
            save()
            print(f"{repeat}/{args.repeats} {name}: {result['result']}", flush=True)
            report = result["report"]
            io = report.get("recorder_io") or {}
            ipc = report.get("recorder_ipc") or {}
            fsyncs = io.get("append_fsyncs")
            accepted = report.get("accepted")
            # Compact per-run evidence is visible in CI even before artifact
            # download; original complete report/raw log remain authoritative.
            print("QUALIFICATION_CASE=" + json.dumps({
                "round": repeat, "scenario": name, "result": result["result"],
                "errors": result["errors"], "accepted": accepted,
                "append_fsyncs": fsyncs,
                "observations_per_fsync": (
                    round(accepted / fsyncs, 3)
                    if type(accepted) is int and type(fsyncs) is int and fsyncs > 0 else None),
                "append_fsync_max_ms": io.get("append_fsync_max_ms"),
                "sqlite_commit_max_ms": io.get("sqlite_commit_max_ms"),
                "ipc_collect_max_ms": ipc.get("ipc_collect_max_ms"),
                "ipc_ready_group_target": ipc.get("ipc_ready_group_target"),
                "lane_p99_ms": {lane: info.get("p99_ms")
                                for lane, info in (report.get("lanes") or {}).items()
                                if isinstance(info, dict)},
            }, sort_keys=True), flush=True)
            # Check after every run, including the final run. Keep the
            # INCOMPLETE summary if source integrity changed mid-run.
            assert_checkout(sha)
    summary["result"] = ("PASS" if len(rows) == summary["required_runs"]
                         and all(row["result"] == "PASS" for row in rows) else "FAIL")
    save()
    return 0 if summary["result"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
