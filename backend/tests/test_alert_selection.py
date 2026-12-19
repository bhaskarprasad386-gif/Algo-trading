import pytest

from app.backtesting.alert_selection import (
    SignalCondition, build_alert_selection_report, select_alert_signals,
)
from app.backtesting.scanner_registry import ReplaySignal


def signal(scanner="vptx-reversal", direction="BUY", session="2026-12-16",
           instrument="NIFTY", pattern="breakout", metadata=None, timestamp=100):
    return ReplaySignal(
        scanner=scanner, session=session, timestamp_ns=timestamp,
        instrument=instrument, direction=direction, pattern=pattern,
        metadata=metadata or {},
    )


def test_operator_defined_conditions_filter_replayed_alerts():
    rows = (
        signal(metadata={"strength": 0.8, "setup": {"name": "A"}}),
        signal(direction="SELL", metadata={"strength": 0.9, "setup": {"name": "B"}}),
        signal(scanner="positioning", metadata={"strength": 0.4}),
    )
    selected = select_alert_signals(rows, conditions=(
        SignalCondition("direction", "eq", "BUY"),
        SignalCondition("metadata.strength", "gte", 0.7),
        SignalCondition("metadata.setup.name", "eq", "A"),
    ))
    assert len(selected) == 1
    assert selected[0].scanner == "vptx-reversal"


def test_any_mode_and_membership_condition():
    rows = (signal(direction="BUY"), signal(direction="SELL"))
    selected = select_alert_signals(rows, conditions=(
        SignalCondition("direction", "in", ["SELL", "WATCH"]),
        SignalCondition("pattern", "eq", "never"),
    ), match_mode="any")
    assert len(selected) == 1
    assert selected[0].direction == "SELL"


def test_missing_metadata_and_exists_operator():
    rows = (signal(metadata={"score": 5}), signal())
    selected = select_alert_signals(rows, conditions=(
        SignalCondition("metadata.score", "exists", True),
    ))
    assert len(selected) == 1


def test_selection_report_is_scanner_session_and_direction_wise():
    rows = (signal(), signal(direction="SELL"), signal(scanner="positioning"))
    report = build_alert_selection_report(
        rows, conditions=(SignalCondition("direction", "eq", "BUY"),))
    assert report.total_replayed == 3
    assert report.matched == 2
    assert report.by_scanner == {"positioning": 1, "vptx-reversal": 1}
    assert report.by_direction == {"BUY": 2}


@pytest.mark.parametrize("condition", [
    SignalCondition("metadata.__class__", "eq", "bad"),
    SignalCondition("unknown_field", "eq", 1),
    SignalCondition("direction", "in", "BUY"),
    SignalCondition("timestamp_ns", "gte", "100"),
    SignalCondition("direction", "exists", 1),
])
def test_invalid_condition_contract_rejected(condition):
    with pytest.raises((TypeError, ValueError)):
        select_alert_signals((signal(),), conditions=(condition,))
