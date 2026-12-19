"""Fail-closed coverage declaration for existing and future scanner replay.

A scanner is not backtest-ready merely because it appears in navigation or
because a generic plugin ID exists. The adapter must be explicitly registered.
"""
from __future__ import annotations

from dataclasses import dataclass

from .scanner_registry import ScannerRegistry
from .universal_replay import DEFAULT_SCANNERS


@dataclass(frozen=True)
class ScannerCoverage:
    scanner: str
    registered: bool
    runnable: bool
    reason: str


def audit_scanner_coverage(
    registry: ScannerRegistry,
    *,
    expected: tuple[str, ...] = DEFAULT_SCANNERS,
) -> tuple[ScannerCoverage, ...]:
    if len(set(expected)) != len(expected):
        raise ValueError("duplicate expected scanner")
    registered = set(registry.names())
    rows = []
    for name in sorted(set(expected) | registered):
        if name not in registered:
            rows.append(ScannerCoverage(
                name, False, False, "offline replay adapter not registered"))
            continue
        try:
            registry.create(name)
        except (TypeError, ValueError, KeyError) as exc:
            rows.append(ScannerCoverage(
                name, True, False, f"adapter creation failed: {type(exc).__name__}"))
        else:
            rows.append(ScannerCoverage(
                name, True, True, "offline adapter instantiated; historical parity not yet proven"))
    return tuple(rows)


def require_full_coverage(registry: ScannerRegistry, *,
                          expected: tuple[str, ...] = DEFAULT_SCANNERS) -> None:
    gaps = [row.scanner for row in audit_scanner_coverage(registry, expected=expected)
            if not row.runnable]
    if gaps:
        raise RuntimeError("missing or broken offline replay adapters: " + ", ".join(gaps))
