"""Detached catalog-to-universal-replay bridge.

Consumes already-exported HistoricalRecord rows; does not access the live
catalog, broker, sockets, Telegram, backup services or production state.
The caller must establish archive SHA256 verification before providing rows.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from .historical_catalog import HistoricalRecord
from .historical_event_converter import convert_historical_records
from .scanner_registry import ScannerRegistry
from .universal_replay import (
    DEFAULT_SCANNERS, UniversalReplayReport, run_universal_replay,
)


@dataclass(frozen=True)
class DetachedReplayResult:
    report: UniversalReplayReport
    records_consumed: int
    first_session: str | None
    last_session: str | None
    archive_verified_by_caller: bool


def replay_detached_catalog(
    records: Iterable[HistoricalRecord],
    registry: ScannerRegistry,
    *,
    archive_sha256_verified: bool,
    scanners: Iterable[str] | str = "ALL_SCANNERS",
    required_scanners: Iterable[str] = DEFAULT_SCANNERS,
    allow_partial: bool = False,
    max_records: int = 2_000_000,
) -> DetachedReplayResult:
    """Bridge catalog rows into the universal engine without data loss.

    The archive verification flag is a required upstream assertion, not
    independent cryptographic proof. The production resolver must provide
    the verified archive and enforce immutable snapshot semantics.
    """
    if archive_sha256_verified is not True:
        raise ValueError("verified detached archive required")
    if type(max_records) is not int or max_records < 1:
        raise ValueError("positive record limit required")

    count = 0
    first = last = None

    def checked():
        nonlocal count, first, last
        for event in convert_historical_records(records):
            count += 1
            if count > max_records:
                raise ValueError("detached replay record limit exceeded")
            if first is None:
                first = event.session
            last = event.session
            yield event

    # Fail closed on missing adapters before touching the historical iterator.
    # A partial run must be explicitly requested.
    from .scanner_coverage import audit_scanner_coverage
    selected = (
        tuple(sorted(set(registry.names()) | set(required_scanners)))
        if scanners == "ALL_SCANNERS" else
        (scanners,) if isinstance(scanners, str) else tuple(scanners)
    )
    if not allow_partial and any(
        name not in registry.names() for name in selected
    ):
        report = run_universal_replay(
            (), registry, scanners=scanners, required_scanners=required_scanners,
            allow_partial=False,
        )
        return DetachedReplayResult(report, 0, None, None, True)

    report = run_universal_replay(
        checked(), registry, scanners=scanners,
        required_scanners=required_scanners, allow_partial=allow_partial,
    )
    return DetachedReplayResult(report, count, first, last, True)
