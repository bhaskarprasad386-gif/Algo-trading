"""Read-only offline scanner coverage audit before historical replay.

Coverage is registration, not proof of strategy equivalence or real backtest.
"""
from __future__ import annotations

from dataclasses import dataclass

from .scanner_registry import ScannerRegistry
from .universal_replay import DEFAULT_SCANNERS


@dataclass(frozen=True)
class AdapterCoverage:
    required: tuple[str, ...]
    registered: tuple[str, ...]
    missing: tuple[str, ...]
    runnable: tuple[str, ...]
    broken: tuple[str, ...]

    @property
    def ready(self) -> bool:
        return bool(self.required) and not self.missing and not self.broken


def audit_offline_scanner_coverage(
    registry: ScannerRegistry, *,
    required_scanners: tuple[str, ...] = DEFAULT_SCANNERS,
    instantiate: bool = False,
) -> AdapterCoverage:
    """Inspect all required plus newly registered scanners.

    instantiate=False never executes user factories; useful for safe inventory.
    instantiate=True checks adapter contracts, but is not a historical replay.
    """
    if not isinstance(registry, ScannerRegistry):
        raise TypeError("scanner registry required")
    if not isinstance(required_scanners, tuple) or any(
        not isinstance(x, str) or not x for x in required_scanners
    ) or len(set(required_scanners)) != len(required_scanners):
        raise ValueError("invalid required scanner list")
    if type(instantiate) is not bool:
        raise ValueError("invalid instantiate flag")
    registered = registry.names()
    required = tuple(sorted(set(required_scanners) | set(registered)))
    missing = tuple(name for name in required if name not in registered)
    broken = []
    if instantiate:
        for name in registered:
            try:
                registry.create(name)
            except (TypeError, ValueError, KeyError, RuntimeError):
                broken.append(name)
    runnable = tuple(name for name in registered if name not in broken)
    return AdapterCoverage(required, registered, missing, runnable, tuple(broken))
