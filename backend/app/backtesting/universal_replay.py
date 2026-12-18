"""Universal replay execution and deterministic per-scanner reporting.

Only registered offline adapters are executable. Missing expected scanners
are reported explicitly rather than silently counted as zero signals.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from .scanner_registry import (
    ReplayEvent, ReplaySignal, ScannerRegistry, run_registered_scanners,
)

DEFAULT_SCANNERS = (
    "vptx-reversal",
    "early-impulse-pro",
    "positioning",
    "volatility-pulse-pro",
    "bi-directional-system",
    "custom-alert",
)


@dataclass(frozen=True)
class ScannerSummary:
    scanner: str
    signals: int
    buys: int
    sells: int
    watches: int
    first_session: str | None
    last_session: str | None


@dataclass(frozen=True)
class UniversalReplayReport:
    requested: tuple[str, ...]
    executed: tuple[str, ...]
    missing_adapters: tuple[str, ...]
    summaries: tuple[ScannerSummary, ...]
    signals: tuple[ReplaySignal, ...]

    @property
    def complete(self) -> bool:
        return bool(self.executed) and not self.missing_adapters


def run_universal_replay(
    events: Iterable[ReplayEvent],
    registry: ScannerRegistry,
    *,
    scanners: Iterable[str] | str = "ALL_SCANNERS",
    required_scanners: Iterable[str] = DEFAULT_SCANNERS,
    allow_partial: bool = False,
    max_signals: int = 2_000_000,
) -> UniversalReplayReport:
    """Run every registered adapter, or an explicitly selected subset.

    ALL_SCANNERS automatically includes future registered plugins. Required
    production scanners without adapters remain visible in missing_adapters.
    A partial report is never misrepresented as a complete backtest.
    """
    if type(allow_partial) is not bool:
        raise ValueError("allow_partial must be boolean")
    if type(max_signals) is not int or max_signals < 1:
        raise ValueError("max_signals must be positive")
    available = set(registry.names())
    if scanners == "ALL_SCANNERS":
        required = tuple(required_scanners)
        if len(set(required)) != len(required):
            raise ValueError("duplicate required scanner")
        requested = tuple(sorted(available | set(required)))
    elif isinstance(scanners, str):
        requested = (scanners,)
    else:
        requested = tuple(scanners)
    if any(not isinstance(name, str) or not name for name in requested):
        raise ValueError("invalid scanner selection")
    if len(set(requested)) != len(requested):
        raise ValueError("duplicate scanner selection")
    missing = tuple(name for name in requested if name not in available)
    executed = tuple(name for name in requested if name in available)
    if missing and not allow_partial:
        return UniversalReplayReport(requested, (), missing, (), ())
    signals = run_registered_scanners(events, registry, executed, max_signals=max_signals) if executed else ()
    summaries = []
    for name in executed:
        own = tuple(s for s in signals if s.scanner == name)
        days = sorted({s.session for s in own})
        summaries.append(ScannerSummary(
            name, len(own),
            sum(s.direction == "BUY" for s in own),
            sum(s.direction == "SELL" for s in own),
            sum(s.direction == "WATCH" for s in own),
            days[0] if days else None, days[-1] if days else None,
        ))
    return UniversalReplayReport(requested, executed, missing,
                                 tuple(summaries), signals)
