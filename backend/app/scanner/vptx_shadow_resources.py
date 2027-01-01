"""Best-effort, child-only resource priority for VPT-X shadow processing.

Never modifies parent/Angel One process. A failed policy is observable and
must not stop the production feed. Hard CPU/memory budgets require a dedicated
systemd unit/cgroup and are NOT supplied by this helper.
"""
import os


def apply_shadow_priority(*, nice_delta=5):
    if type(nice_delta) is not int or not 0 <= nice_delta <= 15:
        raise ValueError("invalid shadow nice delta")
    result = {"nice_applied": False, "oom_score_applied": False, "errors": []}
    if nice_delta:
        try:
            os.nice(nice_delta)
            result["nice_applied"] = True
        except (OSError, AttributeError) as exc:
            result["errors"].append(type(exc).__name__ + ":nice")
    try:
        with open("/proc/self/oom_score_adj", "w", encoding="ascii") as handle:
            handle.write("200")
        result["oom_score_applied"] = True
    except (OSError, ValueError) as exc:
        result["errors"].append(type(exc).__name__ + ":oom_score_adj")
    return result
