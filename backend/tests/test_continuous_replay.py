from app.backtesting.continuous_replay import replay_continuous_jsonl
from app.backtesting.routed_timeline_preflight import RoutedTimeline
from app.backtesting.scanner_registry import ScannerRegistry


def test_incomplete_timeline_fails_closed():
    result = replay_continuous_jsonl(
        RoutedTimeline((), False, "missing"), ScannerRegistry(), guard=lambda: True)
    assert not result.complete and result.report is None


def test_empty_complete_timeline_fails_closed():
    result = replay_continuous_jsonl(
        RoutedTimeline((), True, None), ScannerRegistry(), guard=lambda: True)
    assert not result.complete and result.report is None


def test_invalid_event_limit_rejected():
    import pytest
    with pytest.raises(ValueError):
        replay_continuous_jsonl(
            RoutedTimeline((), True, None), ScannerRegistry(),
            guard=lambda: True, max_events=0)
