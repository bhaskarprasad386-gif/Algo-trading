"""Universal scanner plugin contract regression tests."""
import pytest

from app.backtesting.scanner_registry import (
    ReplayEvent, ReplaySignal, ScannerRegistry, run_registered_scanners,
)


class ExampleScanner:
    def __init__(self, name):
        self.name = name
        self.count = 0

    def on_event(self, event):
        self.count += 1
        if self.count == 2:
            yield ReplaySignal(self.name, event.session, event.timestamp_ns,
                               event.instrument, "BUY", "example", {})
    def finish(self):
        return ()


def test_multiple_scanners_share_events_but_not_state():
    registry = ScannerRegistry()
    registry.register("vptx", lambda: ExampleScanner("vptx"))
    registry.register("impulse", lambda: ExampleScanner("impulse"))
    events = [
        ReplayEvent("2026-12-16", 1, "NIFTY", {}),
        ReplayEvent("2026-12-16", 2, "NIFTY", {}),
    ]
    signals = run_registered_scanners(events, registry)
    assert {s.scanner for s in signals} == {"vptx", "impulse"}
    assert len(signals) == 2


def test_new_scanner_registers_without_core_change():
    registry = ScannerRegistry()
    registry.register("future-scanner", lambda: ExampleScanner("future-scanner"))
    assert registry.names() == ("future-scanner",)


def test_unregistered_scanner_fails_closed():
    with pytest.raises(KeyError):
        run_registered_scanners([], ScannerRegistry(), ["unknown"])


def test_duplicate_registration_rejected():
    registry = ScannerRegistry()
    registry.register("vptx", lambda: ExampleScanner("vptx"))
    with pytest.raises(ValueError):
        registry.register("vptx", lambda: ExampleScanner("vptx"))


def test_bad_event_order_rejected():
    registry = ScannerRegistry()
    registry.register("vptx", lambda: ExampleScanner("vptx"))
    with pytest.raises(ValueError, match="out of order"):
        run_registered_scanners([
            ReplayEvent("2026-12-16", 2, "NIFTY", {}),
            ReplayEvent("2026-12-16", 1, "NIFTY", {}),
        ], registry)


def test_invalid_adapter_rejected():
    registry = ScannerRegistry()
    registry.register("broken", lambda: object())
    with pytest.raises(TypeError):
        run_registered_scanners([], registry)


def test_invalid_event_session_rejected():
    registry = ScannerRegistry()
    registry.register("vptx", lambda: ExampleScanner("vptx"))
    with pytest.raises(ValueError, match="session"):
        run_registered_scanners([ReplayEvent("2026-02-30", 1, "NIFTY", {})], registry)


def test_non_mapping_event_payload_rejected():
    registry = ScannerRegistry()
    registry.register("vptx", lambda: ExampleScanner("vptx"))
    with pytest.raises(ValueError, match="payload"):
        run_registered_scanners([ReplayEvent("2026-12-16", 1, "NIFTY", [])], registry)


def test_invalid_signal_metadata_rejected():
    class BadMetadata:
        def on_event(self, event):
            return (ReplaySignal("bad-meta", event.session, event.timestamp_ns,
                                 event.instrument, "BUY", "example", []),)
        def finish(self):
            return ()

    registry = ScannerRegistry()
    registry.register("bad-meta", BadMetadata)
    with pytest.raises(ValueError, match="metadata"):
        run_registered_scanners([ReplayEvent("2026-12-16", 1, "NIFTY", {})], registry)


def test_invalid_signal_session_rejected():
    class BadSession:
        def on_event(self, event):
            return (ReplaySignal("bad-session", "2026-02-30", event.timestamp_ns,
                                 event.instrument, "BUY", "example", {}),)
        def finish(self):
            return ()

    registry = ScannerRegistry()
    registry.register("bad-session", BadSession)
    with pytest.raises(ValueError, match="session"):
        run_registered_scanners([ReplayEvent("2026-12-16", 1, "NIFTY", {})], registry)
