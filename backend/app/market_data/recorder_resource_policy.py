"""Relative Linux scheduling preferences for the spawned recorder only.

No cgroup migration, hard CPU/memory cap, scheduler-class change, I/O throttle
or ACK deadline modification. An unavailable preference is reported, never
used as evidence that storage is healthy or unavailable.
"""
from __future__ import annotations

import os
from pathlib import Path
import sys

NICE_ENV = "ALGO_RECORDER_CPU_NICE_DELTA"
OOM_ENV = "ALGO_RECORDER_OOM_SCORE_ADJ"


def apply_recorder_resource_policy(*, live_only: bool, parent_pid: int) -> dict:
    """Apply once before child storage startup; never called by the feed owner."""
    result = {"status": "DISABLED", "cpu_nice_before": None, "cpu_nice_after": None,
              "oom_score_adj_before": None, "oom_score_adj_after": None,
              "cpu_nice_delta_requested": 0, "oom_score_adj_requested": 0,
              "errors": []}
    # Dedicated/legacy recorder and benchmark defaults remain unchanged.
    if not live_only:
        return result
    try:
        delta = int(os.environ.get(NICE_ENV, "0"))
        oom = int(os.environ.get(OOM_ENV, "0"))
        # Only mild relative preferences are supported. Do not let an
        # accidental configuration starve historical durability.
        if not 0 <= delta <= 2 or not 0 <= oom <= 200:
            raise ValueError("out of range")
    except ValueError:
        result["status"] = "INVALID_CONFIGURATION"
        result["errors"].append("INVALID_RECORDER_RESOURCE_PREFERENCE")
        return result
    result.update(cpu_nice_delta_requested=delta, oom_score_adj_requested=oom)
    if not delta and not oom:
        return result
    if os.getppid() != parent_pid:
        result["status"] = "DEGRADED"
        result["errors"].append("PARENT_LIFETIME_UNVERIFIED")
        return result
    if sys.platform != "linux":
        result["status"] = "UNSUPPORTED"
        return result

    # Linux nice is per task; apply before creating recorder storage
    # threads so they inherit the preference. The parent (including its
    # live callback/IPC threads) is never changed.
    if delta:
        try:
            before = os.getpriority(os.PRIO_PROCESS, 0)
            result["cpu_nice_before"] = before
            target = min(19, before + delta)
            if target > before:
                os.setpriority(os.PRIO_PROCESS, 0, target)
            result["cpu_nice_after"] = os.getpriority(os.PRIO_PROCESS, 0)
            if result["cpu_nice_after"] != target:
                result["errors"].append("CPU_NICE_NOT_APPLIED")
        except (OSError, AttributeError) as exc:
            result["errors"].append("CPU_NICE_" + type(exc).__name__)

    if oom:
        try:
            path = Path("/proc/self/oom_score_adj")
            before = int(path.read_text().strip())
            result["oom_score_adj_before"] = before
            target = max(before, oom)
            if target > before:
                path.write_text(str(target))
            result["oom_score_adj_after"] = int(path.read_text().strip())
            if result["oom_score_adj_after"] != target:
                result["errors"].append("OOM_SCORE_NOT_APPLIED")
        except (OSError, ValueError) as exc:
            result["errors"].append("OOM_SCORE_" + type(exc).__name__)
    result["status"] = "DEGRADED" if result["errors"] else "APPLIED"
    return result
