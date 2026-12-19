from app.backtesting.scanner_registry import ScannerRegistry
from app.backtesting.offline_adapter_coverage import audit_offline_scanner_coverage


class Noop:
    def on_event(self, event):
        return ()
    def finish(self):
        return ()


def test_missing_production_adapters_reported_not_silent():
    registry = ScannerRegistry()
    registry.register("vptx-reversal", Noop)
    result = audit_offline_scanner_coverage(registry)
    assert not result.ready
    assert "early-impulse-pro" in result.missing
    assert "vptx-reversal" in result.runnable


def test_future_registered_scanner_is_included():
    registry = ScannerRegistry()
    registry.register("future-scanner", Noop)
    result = audit_offline_scanner_coverage(registry, required_scanners=())
    assert result.ready
    assert result.required == ("future-scanner",)


def test_broken_adapter_is_explicitly_reported():
    registry = ScannerRegistry()
    registry.register("future-scanner", lambda: object())
    result = audit_offline_scanner_coverage(
        registry, required_scanners=(), instantiate=True)
    assert not result.ready
    assert result.broken == ("future-scanner",)


def test_inventory_does_not_instantiate_factories():
    registry = ScannerRegistry()
    def forbidden():
        raise AssertionError("must not execute")
    registry.register("future-scanner", forbidden)
    result = audit_offline_scanner_coverage(registry, required_scanners=())
    assert result.ready
