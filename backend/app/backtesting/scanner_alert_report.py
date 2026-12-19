"""Exact alert-count aggregation for completed native historical replays.

This module only summarizes counters emitted by existing offline scanner
engines. It never imports or changes live scanner implementations and never
converts research observations into alerts.
"""
from __future__ import annotations

from collections import Counter
from typing import Any

from .routed_timeline_execution import TimelineExecution
from .verified_replay_router import (
    EARLY_IMPULSE_JOURNAL,
    POSITIONING_JOURNAL,
    VPTX_MAILBOX,
)

_SCANNER_BY_SOURCE = {
    VPTX_MAILBOX: "vptx-reversal",
    POSITIONING_JOURNAL: "positioning",
    EARLY_IMPULSE_JOURNAL: "early-impulse",
}


def _count(value: Any, field: str) -> int:
    if type(value) is not int or value < 0:
        raise ValueError(f"{field} must be a nonnegative integer")
    return value


def _vptx_metrics(result: dict) -> dict[str, Any]:
    transitions = result.get("transitions")
    if not isinstance(transitions, list):
        raise ValueError("VPT-X report missing transitions")
    by_direction: Counter[str] = Counter()
    by_status: Counter[str] = Counter()
    by_event: Counter[tuple[str, str, str, str]] = Counter()
    total = 0
    for item in transitions:
        if not isinstance(item, dict):
            raise ValueError("invalid VPT-X transition")
        direction = item.get("direction")
        status = item.get("status")
        underlying = item.get("underlying")
        pattern = item.get("pattern")
        if not isinstance(direction, str) or not direction:
            raise ValueError("invalid VPT-X direction")
        if not isinstance(status, str) or not status:
            raise ValueError("invalid VPT-X status")
        if not isinstance(underlying, str) or not underlying:
            raise ValueError("invalid VPT-X underlying")
        if not isinstance(pattern, str) or not pattern:
            raise ValueError("invalid VPT-X pattern")
        amount = _count(item.get("count"), "VPT-X transition count")
        total += amount
        by_direction[direction] += amount
        by_status[status] += amount
        by_event[(underlying, direction, pattern, status)] += amount
    gaps = _count(result.get("notification_ring_gaps", 0),
                  "VPT-X notification ring gaps")
    return {
        "notification_transitions": total,
        "by_direction": dict(sorted(by_direction.items())),
        "by_status": dict(sorted(by_status.items())),
        "by_underlying_direction_pattern_status": [
            {"underlying": underlying, "direction": direction,
             "pattern": pattern, "status": status, "count": count}
            for (underlying, direction, pattern, status), count
            in sorted(by_event.items())
        ],
        "notification_ring_gaps": gaps,
        "arrival_coverage_complete": result.get("observed_arrival_coverage_complete") is True,
        "replay_transition_count_complete": (
            gaps == 0 and result.get("observed_arrival_coverage_complete") is True
        ),
        "original_alert_delivery_verified": False,
        "count_complete": False,
    }


def _positioning_metrics(result: dict) -> dict[str, Any]:
    # confirmed_entries increments only for TRIGGERED notification events.
    # entry_diagnostics are actionable observations, not distinct alerts.
    notification_faults = _count(
        result.get("notification_faults", 0), "Positioning notification_faults")
    return {
        # These are events reconstructed by the offline engine, not proof of
        # what the live notification channel originally delivered.
        "replay_confirmed_entry_events": _count(
            result.get("confirmed_entries", 0), "Positioning confirmed_entries"),
        "notification_faults": notification_faults,
        "corpus_complete_proven": result.get("corpus_complete_proven") is True,
        "original_alert_delivery_verified": result.get("original_alert_delivery_verified") is True,
        "count_complete": (
            result.get("corpus_complete_proven") is True
            and result.get("original_alert_delivery_verified") is True
            and notification_faults == 0
        ),
    }


def _early_impulse_metrics(result: dict) -> dict[str, Any]:
    counts = result.get("counts")
    if not isinstance(counts, dict):
        raise ValueError("Early Impulse report missing counts")
    warning_replay = result.get("warning_replay", {})
    if not isinstance(warning_replay, dict):
        raise ValueError("Early Impulse report has invalid warning_replay")
    # The native engine replays journal admissions; it does not verify the
    # original external notification delivery or certify corpus completeness.
    return {
        "replay_admitted_signals": _count(
            counts.get("admitted_signals", 0), "Early Impulse admitted_signals"),
        "live_accuracy_verified": result.get("live_accuracy_verified") is True,
        "warning_measurement_enabled": warning_replay.get("enabled") is True,
        "replay_admitted_warnings": _count(
            warning_replay.get("admitted", 0),
            "Early Impulse warning_replay.admitted"),
        "count_complete": result.get("live_accuracy_verified") is True,
    }


def build_native_alert_report(execution: TimelineExecution) -> dict[str, Any]:
    """Aggregate only complete, provenance-bound native replay results.

    Metrics remain scanner-specific because the native engines expose
    different event contracts. In particular, VPT-X transitions,
    Positioning confirmed entries, and Early Impulse admitted signals are
    not silently collapsed into one cross-scanner total.
    """
    if not isinstance(execution, TimelineExecution):
        raise TypeError("TimelineExecution required")
    if not execution.complete:
        raise ValueError("incomplete replay cannot produce an alert report")
    if (type(execution.attempted_sessions) is not int
            or execution.attempted_sessions < 1
            or execution.attempted_sessions != len(execution.results)):
        raise ValueError("execution session count mismatch")

    sessions = []
    totals: dict[str, Counter[str]] = {}
    coverage_flags: dict[str, dict[str, bool]] = {}
    seen_routes: set[tuple[str, str]] = set()
    for result in execution.results:
        if not isinstance(result, dict):
            raise ValueError("invalid native replay result")
        route = result.get("replay_route")
        if not isinstance(route, dict):
            raise ValueError("native replay result missing route provenance")
        session = route.get("session")
        source_kind = route.get("source_kind")
        scanner = route.get("scanner")
        route_key = (session, scanner) if isinstance(session, str) and isinstance(scanner, str) else None
        if (not isinstance(session, str) or not session
                or route_key in seen_routes
                or _SCANNER_BY_SOURCE.get(source_kind) != scanner):
            raise ValueError("invalid or duplicate replay route provenance")
        seen_routes.add(route_key)

        if source_kind == VPTX_MAILBOX:
            metrics = _vptx_metrics(result)
        elif source_kind == POSITIONING_JOURNAL:
            metrics = _positioning_metrics(result)
        elif source_kind == EARLY_IMPULSE_JOURNAL:
            metrics = _early_impulse_metrics(result)
        else:
            raise ValueError("unsupported native alert report source")

        scanner_totals = totals.setdefault(scanner, Counter())
        scanner_flags = coverage_flags.setdefault(scanner, {})
        for key, value in metrics.items():
            if type(value) is bool:
                # Evidence is conjunctive across sessions. Missing proof in
                # any session must never be hidden by another verified day.
                scanner_flags[key] = scanner_flags.get(key, True) and value
            elif type(value) is int:
                scanner_totals[key] += value
        sessions.append({
            "session": session,
            "scanner": scanner,
            "source_kind": source_kind,
            "timestamp_detail_available": False,
            "timestamp_detail_reason": "native replay result exposes session aggregates, not per-alert timestamps",
            "metrics": metrics,
        })

    sessions.sort(key=lambda item: (item["session"], item["scanner"]))
    return {
        "replay_execution_complete": True,
        "alert_coverage": "NOT_PROVEN",
        "timestamp_coverage": "NOT_AVAILABLE_NATIVE_SESSION_AGGREGATES",
        "scope": "historical_scanner_alert_counts_only",
        "scanner_totals": {
            scanner: dict(sorted({**values, **coverage_flags.get(scanner, {})}.items()))
            for scanner, values in sorted(totals.items())
        },
        "sessions": sessions,
        "limitations": [
            "No orders, fills, portfolio accounting, or P&L are calculated.",
            "Metrics retain each native scanner's exact event definition.",
            "Positioning entry diagnostics are observations, not distinct alerts.",
            "VPT-X counts are limited to visible notification transitions; ring gaps or incomplete arrival coverage make them incomplete.",
            "Native VPT-X, Positioning, and Early Impulse result contracts expose session aggregates rather than per-alert timestamps.",
            "Replay execution completion does not prove complete historical alert-delivery coverage.",
            "No cross-scanner grand total is reported because event definitions differ.",
        ],
    }
