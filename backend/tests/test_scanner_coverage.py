"""Readiness checks for registered and missing offline scanner adapters."""
import pytest

from app.backtesting.scanner_coverage import (
    audit_scanner_coverage, require_full_coverage,
)
from app.backtesting.scanner_registry import ScannerRegistry


class EmptyAdapter:
    def on_event(self, event):
        return ()
    def finish(self):
        return ()


def test_missing_existing_scanners_explicit():
    rows = audit_scanner_coverage(ScannerRegistry())
    assert len(rows) == 6
    assert all(not row.runnable for row in rows)
    with pytest.raises(RuntimeError, match="missing"):
        require_full_coverage(ScannerRegistry())


def test_future_registered_scanner_included():
    registry = ScannerRegistry()
    registry.register("future-scanner", EmptyAdapter)
    rows = audit_scanner_coverage(registry)
    future = next(row for row in rows if row.scanner == "future-scanner")
    assert future.registered and future.runnable


def test_broken_factory_is_not_ready():
    registry = ScannerRegistry()
    registry.register("vptx-reversal", lambda: object())
    row = next(x for x in audit_scanner_coverage(registry)
               if x.scanner == "vptx-reversal")
    assert row.registered and not row.runnable


def test_explicit_full_coverage_passes():
    registry = ScannerRegistry()
    registry.register("future-scanner", EmptyAdapter)
    require_full_coverage(registry, expected=("future-scanner",))
