"""ALL_SCANNERS and adapter coverage tests."""
from app.backtesting.scanner_registry import ReplayEvent, ReplaySignal, ScannerRegistry
from app.backtesting.universal_replay import run_universal_replay


class Adapter:
    def __init__(self, name):
        self.name = name
    def on_event(self, event):
        return (ReplaySignal(self.name, event.session, event.timestamp_ns,
                             event.instrument, "BUY", "sample", {}),)
    def finish(self):
        return ()


def test_all_scanners_reports_missing_without_fake_results():
    registry = ScannerRegistry()
    registry.register("vptx-reversal", lambda: Adapter("vptx-reversal"))
    report = run_universal_replay([], registry)
    assert not report.complete
    assert report.executed == ()
    assert "positioning" in report.missing_adapters


def test_partial_mode_reports_only_actual_registered_results():
    registry = ScannerRegistry()
    registry.register("vptx-reversal", lambda: Adapter("vptx-reversal"))
    report = run_universal_replay(
        [ReplayEvent("2026-12-16", 1, "NIFTY", {})],
        registry, allow_partial=True)
    assert not report.complete
    assert report.executed == ("vptx-reversal",)
    assert report.summaries[0].signals == 1
    assert report.summaries[0].buys == 1


def test_new_registered_scanner_included_automatically():
    registry = ScannerRegistry()
    registry.register("new-scanner", lambda: Adapter("new-scanner"))
    report = run_universal_replay(
        [ReplayEvent("2026-12-18", 1, "BANKNIFTY", {})],
        registry, required_scanners=())
    assert report.complete
    assert report.executed == ("new-scanner",)


def test_empty_registry_not_marked_complete():
    report = run_universal_replay([], ScannerRegistry(), required_scanners=())
    assert not report.complete


def test_explicit_subset_runs_without_other_adapters():
    registry = ScannerRegistry()
    registry.register("vptx-reversal", lambda: Adapter("vptx-reversal"))
    report = run_universal_replay(
        [ReplayEvent("2026-12-16", 1, "NIFTY", {})],
        registry, scanners=("vptx-reversal",))
    assert report.complete
    assert report.summaries[0].signals == 1
