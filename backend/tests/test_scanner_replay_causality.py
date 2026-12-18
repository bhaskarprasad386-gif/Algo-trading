"""Universal replay causal output safeguards."""
import pytest

from app.backtesting.scanner_registry import (
    ReplayEvent, ReplaySignal, ScannerRegistry, run_registered_scanners,
)


def registry_with(signal_factory):
    class Adapter:
        def on_event(self, event):
            return (signal_factory(event),)
        def finish(self):
            return ()
    registry = ScannerRegistry()
    registry.register("example", Adapter)
    return registry


def event():
    return ReplayEvent("2026-12-17", 100, "NIFTY", {})


def signal(e, **changes):
    values = dict(scanner="example", session=e.session,
                  timestamp_ns=e.timestamp_ns, instrument=e.instrument,
                  direction="BUY", pattern="test", metadata={})
    values.update(changes)
    return ReplaySignal(**values)


def test_causal_signal_accepted():
    assert len(run_registered_scanners(
        [event()], registry_with(lambda e: signal(e)))) == 1


@pytest.mark.parametrize("changes", [
    {"timestamp_ns": 101},
    {"session": "2026-12-18"},
    {"instrument": "BANKNIFTY"},
    {"timestamp_ns": -1},
])
def test_invalid_signal_provenance_rejected(changes):
    with pytest.raises(ValueError):
        run_registered_scanners(
            [event()], registry_with(lambda e: signal(e, **changes)))


def test_signal_limit_enforced():
    with pytest.raises(ValueError, match="signal limit"):
        run_registered_scanners(
            [event()], registry_with(lambda e: signal(e)), max_signals=0 + 0 + 1 - 1)
    with pytest.raises(ValueError, match="signal limit"):
        run_registered_scanners(
            [event(), ReplayEvent("2026-12-17", 101, "NIFTY", {})],
            registry_with(lambda e: signal(e)), max_signals=1)
