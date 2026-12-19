"""End-to-end bounded universal replay output tests."""
import pytest

from app.backtesting.scanner_registry import ReplayEvent, ReplaySignal, ScannerRegistry
from app.backtesting.universal_replay import run_universal_replay


class ProducingAdapter:
    def on_event(self, event):
        return (ReplaySignal("example", event.session, event.timestamp_ns,
                             event.instrument, "BUY", "sample", {}),)
    def finish(self):
        return ()


def test_universal_signal_limit_is_enforced():
    registry = ScannerRegistry()
    registry.register("example", ProducingAdapter)
    events = [ReplayEvent("2026-12-17", timestamp, "NIFTY", {})
              for timestamp in (100, 101)]
    with pytest.raises(ValueError, match="signal limit"):
        run_universal_replay(events, registry, scanners=("example",),
                             max_signals=1)


def test_universal_signal_limit_accepts_one():
    registry = ScannerRegistry()
    registry.register("example", ProducingAdapter)
    report = run_universal_replay(
        [ReplayEvent("2026-12-17", 100, "NIFTY", {})],
        registry, scanners=("example",), max_signals=1)
    assert report.complete
    assert len(report.signals) == 1


@pytest.mark.parametrize("limit", [0, -1, True, 1.5])
def test_universal_signal_limit_rejects_invalid(limit):
    with pytest.raises(ValueError, match="max_signals"):
        run_universal_replay((), ScannerRegistry(),
                             scanners=("example",), max_signals=limit)
