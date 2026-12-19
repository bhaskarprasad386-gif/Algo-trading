import pytest

from app.backtesting.routed_timeline_execution import TimelineExecution
from app.backtesting.scanner_alert_report import build_native_alert_report
from app.backtesting.verified_replay_router import (
    EARLY_IMPULSE_JOURNAL,
    POSITIONING_JOURNAL,
    VPTX_MAILBOX,
)


def result(session, source, scanner, **fields):
    return {
        "replay_route": {
            "session": session,
            "source_kind": source,
            "scanner": scanner,
            "parts": ["archive.part"],
        },
        **fields,
    }


def execution(*results):
    return TimelineExecution(True, tuple(results), len(results), None)


def test_vptx_counts_visible_notification_transitions_and_gaps():
    report = build_native_alert_report(execution(result(
        "2026-12-16", VPTX_MAILBOX, "vptx-reversal",
        transitions=[
            {"underlying": "NIFTY", "direction": "BUY",
             "pattern": "REVERSAL", "status": "ARMED", "count": 2},
            {"underlying": "BANKNIFTY", "direction": "SELL",
             "pattern": "CONTINUATION", "status": "TRIGGERED", "count": 1},
        ],
        notification_ring_gaps=1,
    )))
    metrics = report["sessions"][0]["metrics"]
    assert metrics["notification_transitions"] == 3
    assert metrics["by_direction"] == {"BUY": 2, "SELL": 1}
    assert metrics["notification_ring_gaps"] == 1
    assert metrics["replay_transition_count_complete"] is False
    assert metrics["original_alert_delivery_verified"] is False
    assert metrics["count_complete"] is False


def test_positioning_counts_replay_events_not_actionable_observations():
    report = build_native_alert_report(execution(result(
        "2026-12-16", POSITIONING_JOURNAL, "positioning",
        confirmed_entries=4,
        notification_faults=0,
        entry_diagnostics=[{"underlying": "NIFTY", "bullish": 99}],
    )))
    assert report["scanner_totals"]["positioning"]["replay_confirmed_entry_events"] == 4
    assert report["scanner_totals"]["positioning"]["original_alert_delivery_verified"] is False
    assert report["scanner_totals"]["positioning"]["corpus_complete_proven"] is False
    assert report["scanner_totals"]["positioning"]["count_complete"] is False
    assert "entry_diagnostics" not in report["scanner_totals"]["positioning"]


def test_early_impulse_keeps_signal_and_warning_counts_separate():
    report = build_native_alert_report(execution(result(
        "2026-12-16", EARLY_IMPULSE_JOURNAL, "early-impulse",
        counts={"admitted_signals": 5},
        warning_replay={"enabled": True, "admitted": 2},
    )))
    metrics = report["sessions"][0]["metrics"]
    assert metrics["replay_admitted_signals"] == 5
    assert metrics["replay_admitted_warnings"] == 2
    assert metrics["warning_measurement_enabled"] is True
    assert metrics["live_accuracy_verified"] is False
    assert metrics["count_complete"] is False


def test_incomplete_execution_cannot_publish_report():
    partial = TimelineExecution(False, (), 1, "archive failure")
    with pytest.raises(ValueError, match="incomplete"):
        build_native_alert_report(partial)


def test_duplicate_session_or_mismatched_route_is_rejected():
    one = result("2026-12-16", POSITIONING_JOURNAL, "positioning",
                 confirmed_entries=1)
    with pytest.raises(ValueError, match="duplicate"):
        build_native_alert_report(execution(one, one))
    wrong = result("2026-12-16", VPTX_MAILBOX, "positioning",
                   transitions=[], notification_ring_gaps=0)
    with pytest.raises(ValueError, match="provenance"):
        build_native_alert_report(execution(wrong))


def test_negative_or_boolean_counts_are_rejected():
    bad = result("2026-12-16", POSITIONING_JOURNAL, "positioning",
                 confirmed_entries=True)
    with pytest.raises(ValueError, match="nonnegative integer"):
        build_native_alert_report(execution(bad))


def test_same_session_can_contain_different_scanners():
    report = build_native_alert_report(execution(
        result("2026-12-16", POSITIONING_JOURNAL, "positioning",
               confirmed_entries=2, notification_faults=0),
        result("2026-12-16", EARLY_IMPULSE_JOURNAL, "early-impulse",
               counts={"admitted_signals": 3}, warning_replay={"admitted": 1}),
    ))
    assert len(report["sessions"]) == 2
    assert report["replay_execution_complete"] is True
    assert report["alert_coverage"] == "NOT_PROVEN"
    assert report["timestamp_coverage"] == "NOT_AVAILABLE_NATIVE_SESSION_AGGREGATES"
    assert all(item["timestamp_detail_available"] is False for item in report["sessions"])
    assert all("per-alert timestamps" in item["timestamp_detail_reason"] for item in report["sessions"])


def test_vptx_coverage_requires_explicit_complete_arrival_evidence():
    report = build_native_alert_report(execution(result(
        "2026-12-17", VPTX_MAILBOX, "vptx-reversal",
        transitions=[],
        notification_ring_gaps=0,
        observed_arrival_coverage_complete=False,
    )))
    assert report["sessions"][0]["metrics"]["replay_transition_count_complete"] is False
    assert report["sessions"][0]["metrics"]["count_complete"] is False



def test_vptx_report_preserves_underlying_pattern_and_status_dimensions():
    report = build_native_alert_report(execution(result(
        "2026-12-18", VPTX_MAILBOX, "vptx-reversal",
        transitions=[
            {"underlying": "NIFTY", "direction": "BUY",
             "pattern": "REVERSAL", "status": "ARMED", "count": 2},
            {"underlying": "BANKNIFTY", "direction": "SELL",
             "pattern": "CONTINUATION", "status": "TRIGGERED", "count": 1},
        ],
        notification_ring_gaps=0,
        observed_arrival_coverage_complete=True,
    )))
    metrics = report["sessions"][0]["metrics"]
    assert metrics["replay_transition_count_complete"] is True
    assert metrics["count_complete"] is False
    assert metrics["by_underlying_direction_pattern_status"] == [
        {"underlying": "BANKNIFTY", "direction": "SELL",
         "pattern": "CONTINUATION", "status": "TRIGGERED", "count": 1},
        {"underlying": "NIFTY", "direction": "BUY",
         "pattern": "REVERSAL", "status": "ARMED", "count": 2},
    ]



def test_early_impulse_reports_when_warning_measurement_is_enabled():
    report = build_native_alert_report(execution(result(
        "2026-12-18", EARLY_IMPULSE_JOURNAL, "early-impulse",
        counts={"admitted_signals": 1},
        warning_replay={"enabled": True, "admitted": 0},
    )))
    metrics = report["sessions"][0]["metrics"]
    assert metrics["warning_measurement_enabled"] is True
    assert metrics["replay_admitted_warnings"] == 0
    assert metrics["count_complete"] is False



def test_early_impulse_disabled_warning_measurement_is_not_misreported():
    report = build_native_alert_report(execution(result(
        "2026-12-18", EARLY_IMPULSE_JOURNAL, "early-impulse",
        counts={"admitted_signals": 1},
        warning_replay={"enabled": False, "admitted": 0},
    )))
    metrics = report["sessions"][0]["metrics"]
    assert metrics["warning_measurement_enabled"] is False
    assert metrics["replay_admitted_warnings"] == 0
    assert metrics["count_complete"] is False



def test_positioning_count_complete_requires_capture_and_delivery_evidence():
    report = build_native_alert_report(execution(result(
        "2026-12-18", POSITIONING_JOURNAL, "positioning",
        confirmed_entries=2,
        notification_faults=0,
        corpus_complete_proven=True,
        original_alert_delivery_verified=True,
    )))
    metrics = report["sessions"][0]["metrics"]
    assert metrics["count_complete"] is True
    assert metrics["replay_confirmed_entry_events"] == 2


def test_multiday_delivery_evidence_requires_every_session():
    report = build_native_alert_report(execution(
        result("2026-12-16", POSITIONING_JOURNAL, "positioning",
               confirmed_entries=2, corpus_complete_proven=True,
               original_alert_delivery_verified=True),
        result("2026-12-17", POSITIONING_JOURNAL, "positioning",
               confirmed_entries=3, corpus_complete_proven=True,
               original_alert_delivery_verified=False),
    ))
    totals = report["scanner_totals"]["positioning"]
    assert totals["replay_confirmed_entry_events"] == 5
    assert totals["corpus_complete_proven"] is True
    assert totals["original_alert_delivery_verified"] is False
    assert totals["count_complete"] is False
