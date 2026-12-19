"""Continuous scanner-state replay over verified normalized JSONL sessions.

Unlike per-session replay, one adapter instance survives session boundaries.
Only archives in the explicit ReplayEvent interchange format are supported.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Iterable

from .routed_timeline_preflight import RoutedTimeline
from .scanner_registry import ScannerRegistry, ReplayEvent
from .universal_replay import UniversalReplayReport, run_universal_replay, DEFAULT_SCANNERS
from .verified_archive_events import iter_verified_jsonl_archive
from .early_impulse_normalized_events import iter_verified_early_impulse_events
from .verified_replay_router import NORMALIZED_JSONL, EARLY_IMPULSE_JOURNAL


@dataclass(frozen=True)
class ContinuousReplayResult:
    complete: bool
    report: UniversalReplayReport | None
    sessions: tuple[str, ...]
    error: str | None


def replay_continuous_jsonl(
    timeline: RoutedTimeline,
    registry: ScannerRegistry,
    *,
    guard: Callable[[], bool],
    scanners: Iterable[str] | str = "ALL_SCANNERS",
    required_scanners: Iterable[str] = DEFAULT_SCANNERS,
    max_events: int = 2_000_000,
    max_signals: int = 2_000_000,
) -> ContinuousReplayResult:
    """Run a single adapter lifecycle across all sessions, fail closed.

    No results escape if a later session fails. The reader re-verifies SHA256.
    Early Impulse SQLite journals use the verified converter; VPT-X accepted
    mailbox and Positioning SQLite journals remain explicitly unsupported.
    """
    if not isinstance(timeline, RoutedTimeline) or not isinstance(registry, ScannerRegistry):
        raise TypeError("routed timeline and scanner registry required")
    if not callable(guard):
        raise TypeError("guard required")
    if type(max_events) is not int or max_events < 1:
        raise ValueError("invalid event limit")
    if type(max_signals) is not int or max_signals < 1:
        raise ValueError("invalid signal limit")
    if not timeline.complete or not timeline.sessions:
        return ContinuousReplayResult(False, None, (), "timeline incomplete")
    dates = tuple(item.session for item in timeline.sessions)
    if dates != tuple(sorted(set(dates))):
        raise ValueError("unordered or duplicate sessions")
    # A forged or mismatched route must never replay bytes under another day.
    # Validate all selected sessions before opening any archive.
    for item in timeline.sessions:
        if (item.route.session != item.session
                or item.entry.session != item.session
                or item.route.source_kind not in {NORMALIZED_JSONL, EARLY_IMPULSE_JOURNAL}
                or (item.route.source_kind == NORMALIZED_JSONL
                    and item.route.scanner != "universal")
                or (item.route.source_kind == EARLY_IMPULSE_JOURNAL
                    and item.route.scanner != "early-impulse")):
            return ContinuousReplayResult(
                False, None, dates, "routed archive provenance mismatch or unsupported source")
    supported = {NORMALIZED_JSONL, EARLY_IMPULSE_JOURNAL}
    if any(item.route.source_kind not in supported for item in timeline.sessions):
        return ContinuousReplayResult(False, None, dates, "unsupported native archive converter")

    # Validate adapter coverage before consuming costly verified archives.
    if scanners == "ALL_SCANNERS":
        required = tuple(required_scanners)
        if len(set(required)) != len(required):
            raise ValueError("duplicate required scanner")
        requested = set(required) | set(registry.names())
    elif isinstance(scanners, str):
        requested = {scanners}
    else:
        # Materialize a one-shot generator exactly once. Reusing the original
        # iterable after preflight silently executes zero scanners.
        selected = tuple(scanners)
        if len(set(selected)) != len(selected):
            raise ValueError("duplicate scanner selection")
        requested = set(selected)
        scanners = selected
    if not requested:
        return ContinuousReplayResult(False, None, dates, "no scanner selected")
    unavailable = []
    for name in sorted(requested):
        if name not in registry.names():
            unavailable.append(name)
            continue
        try:
            registry.create(name)
        except (TypeError, ValueError, KeyError):
            unavailable.append(name)
    if unavailable:
        return ContinuousReplayResult(
            False, None, dates, "missing or broken offline scanner adapters: "
            + ", ".join(unavailable))

    observed_sessions: set[str] = set()

    def events():
        count = 0
        previous = None
        for item in timeline.sessions:
            if not guard():
                raise RuntimeError("backup guard deferred replay")
            session_count = 0
            if item.route.source_kind == NORMALIZED_JSONL:
                reader = iter_verified_jsonl_archive(item.entry, max_events=max_events)
            else:
                reader = iter_verified_early_impulse_events(item.entry, max_rows=max_events)
            for event in reader:
                if count % 4096 == 0 and not guard():
                    raise RuntimeError("backup guard deferred replay")
                if not isinstance(event, ReplayEvent):
                    raise ValueError("invalid normalized replay event")
                key = (event.session, event.timestamp_ns)
                if previous is not None and key < previous:
                    raise ValueError("cross-session event order violation")
                if event.session != item.session:
                    raise ValueError("event session differs from selected archive")
                previous = key
                count += 1
                session_count += 1
                if count > max_events:
                    raise ValueError("total replay event limit exceeded")
                yield event
            if not session_count:
                raise ValueError("selected archive contains zero replay events")
            observed_sessions.add(item.session)

    try:
        if not guard():
            return ContinuousReplayResult(False, None, dates, "backup guard deferred replay")
        report = run_universal_replay(
            events(), registry, scanners=scanners,
            required_scanners=required_scanners, allow_partial=False,
            max_signals=max_signals,
        )
        if not report.complete:
            return ContinuousReplayResult(False, None, dates, "missing scanner adapters")
        if observed_sessions != set(dates):
            return ContinuousReplayResult(False, None, dates, "incomplete event coverage")
        if not guard():
            return ContinuousReplayResult(False, None, dates, "backup guard deferred replay")
        return ContinuousReplayResult(True, report, dates, None)
    except (OSError, ValueError, RuntimeError) as exc:
        return ContinuousReplayResult(False, None, dates, type(exc).__name__)
