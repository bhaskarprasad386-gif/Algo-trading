"""One-call Google Drive -> verified cache -> configurable alert-count replay.

This orchestration is read-only with respect to Drive and the live scanner
system. It supports only source kinds with an implemented continuous reader.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import subprocess
from typing import Callable, Iterable

from .alert_selection import AlertSelectionReport, SignalCondition, build_alert_selection_report
from .continuous_replay import ContinuousReplayResult, replay_continuous_jsonl
from .drive_replay_fetch import DriveReplayFetcher, resolve_drive_session
from .historical_timeline import SessionSource
from .multi_session_prepare import PreparationReport, prepare_historical_replay
from .routed_timeline_preflight import RoutedTimeline, preflight_routed_timeline
from .scanner_registry import ScannerRegistry
from .session_inventory import discover_drive_sessions
from .verified_replay_cache import VerifiedReplayCache
from .verified_replay_router import EARLY_IMPULSE_JOURNAL, NORMALIZED_JSONL


@dataclass(frozen=True)
class DriveBacktestResult:
    """Auditable outcome; report is present only after a complete replay."""

    discovered_sessions: tuple[str, ...]
    preparation: PreparationReport | None
    timeline: RoutedTimeline | None
    replay: ContinuousReplayResult | None
    error: str | None
    selection_report: AlertSelectionReport | None = None

    @property
    def complete(self) -> bool:
        return self.replay is not None and self.replay.complete and self.error is None


def run_drive_alert_backtest(
    *,
    registry: ScannerRegistry,
    cache_root: str | Path,
    guard: Callable[[], bool],
    instrument: str = "NIFTY",
    start: str | None = None,
    end: str | None = None,
    scanners: Iterable[str] | str = "ALL_SCANNERS",
    source_kind: str = NORMALIZED_JSONL,
    remote: str = "gdrive",
    archive: str = "AlgoTrading-Historical",
    max_events: int = 2_000_000,
    max_signals: int = 2_000_000,
    conditions: Iterable[SignalCondition] = (),
    match_mode: str = "all",
    inventory_runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
    fetcher: DriveReplayFetcher | None = None,
) -> DriveBacktestResult:
    """Discover, fetch, verify and replay a selected Drive date range.

    Operator customizations: instrument, inclusive start/end dates, scanner
    names, source format and resource limits. Dates mean discovered archive
    sessions, not every calendar date; an exchange calendar is still needed
    to prove that a missing trading session was not omitted from Drive.

    The source kind is explicit and applies to each selected session. No
    scanner is inferred from a filename. Only normalized JSONL and detached
    Early Impulse SQLite currently have continuous event readers.
    """
    if not isinstance(registry, ScannerRegistry):
        raise TypeError("scanner registry required")
    if not callable(guard):
        raise TypeError("backup-idle guard required")
    if instrument not in {"NIFTY", "BANKNIFTY"}:
        raise ValueError("instrument must be NIFTY or BANKNIFTY")
    if source_kind not in {NORMALIZED_JSONL, EARLY_IMPULSE_JOURNAL}:
        raise ValueError("source kind has no continuous replay reader")
    if type(max_events) is not int or max_events < 1:
        raise ValueError("max_events must be positive")
    if type(max_signals) is not int or max_signals < 1:
        raise ValueError("max_signals must be positive")
    if match_mode not in {"all", "any"}:
        raise ValueError("match_mode must be 'all' or 'any'")
    conditions = tuple(conditions)
    if any(not isinstance(item, SignalCondition) for item in conditions):
        raise TypeError("conditions must contain SignalCondition values")

    inventory = discover_drive_sessions(
        remote=remote, archive=archive, runner=inventory_runner,
    )
    discovered = tuple(item.session for item in inventory)
    if not inventory:
        return DriveBacktestResult((), None, None, None,
                                   "no Drive session folders discovered")

    cache = VerifiedReplayCache(cache_root)
    drive_fetcher = fetcher or DriveReplayFetcher(remote=remote, archive=archive)

    def resolve(session: str, source: str):
        if source != "drive":
            raise ValueError("Drive workflow received a non-Drive source")
        return resolve_drive_session(
            cache, session=session, instrument=instrument,
            guard=guard, fetcher=drive_fetcher,
        )

    prepared = prepare_historical_replay(
        inventory, resolve=resolve, guard=guard,
        start=start, end=end, stop_on_error=True,
    )
    if not prepared.complete:
        return DriveBacktestResult(
            discovered, prepared, None, None,
            "Drive preparation incomplete; inspect per-session failures",
        )

    source_kinds = {item.session: source_kind for item in prepared.ready}
    timeline = preflight_routed_timeline(
        prepared, source_kinds=source_kinds, guard=guard,
    )
    if not timeline.complete:
        return DriveBacktestResult(
            discovered, prepared, timeline, None,
            timeline.reason or "archive preflight incomplete",
        )

    replay = replay_continuous_jsonl(
        timeline, registry, guard=guard,
        scanners=scanners, max_events=max_events, max_signals=max_signals,
    )
    selection_report = (
        build_alert_selection_report(
            replay.report.signals, conditions=conditions, match_mode=match_mode,
        )
        if replay.complete and replay.report is not None else None
    )
    return DriveBacktestResult(
        discovered, prepared, timeline, replay,
        None if replay.complete else (replay.error or "replay incomplete"),
        selection_report,
    )



@dataclass(frozen=True)
class NativeDriveBacktestResult:
    """Native scanner report from a fully executed Drive timeline."""

    discovered_sessions: tuple[str, ...]
    preparation: PreparationReport | None
    timeline: RoutedTimeline | None
    execution: object | None
    report: dict | None
    error: str | None

    @property
    def complete(self) -> bool:
        return (
            self.execution is not None
            and getattr(self.execution, "complete", False) is True
            and self.report is not None
            and self.error is None
        )


def run_drive_native_alert_backtest(
    *,
    cache_root: str | Path,
    guard: Callable[[], bool],
    source_kind: str,
    instrument: str = "NIFTY",
    start: str | None = None,
    end: str | None = None,
    remote: str = "gdrive",
    archive: str = "AlgoTrading-Historical",
    max_rows: int = 100_000,
    advanced_entry: bool = False,
    compare_futures_intelligence: bool = False,
    early_impulse_segments: dict | None = None,
    inventory_runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
    fetcher: DriveReplayFetcher | None = None,
) -> NativeDriveBacktestResult:
    """Fetch and execute verified native VPT-X, Positioning or Early Impulse archives.

    Unlike continuous normalized replay, native engines expose their own
    scanner-specific session aggregates. Early Impulse requires a pinned
    segment definition for every selected session. The returned alert report
    intentionally does not invent per-alert timestamps or cross-scanner totals.
    """
    from .routed_timeline_execution import execute_routed_timeline
    from .scanner_alert_report import build_native_alert_report
    from .verified_replay_router import (
        VPTX_MAILBOX, POSITIONING_JOURNAL, replay_routed_archive,
    )

    native_kinds = {VPTX_MAILBOX, POSITIONING_JOURNAL, EARLY_IMPULSE_JOURNAL}
    if source_kind not in native_kinds:
        raise ValueError("native source_kind must be VPT-X, Positioning or Early Impulse")
    if not callable(guard):
        raise TypeError("backup-idle guard required")
    if instrument not in {"NIFTY", "BANKNIFTY"}:
        raise ValueError("instrument must be NIFTY or BANKNIFTY")
    if type(max_rows) is not int or not 1 <= max_rows <= 1_000_000:
        raise ValueError("max_rows outside 1–1000000")
    if type(advanced_entry) is not bool or type(compare_futures_intelligence) is not bool:
        raise ValueError("native replay flags must be boolean")
    if source_kind != VPTX_MAILBOX and advanced_entry:
        raise ValueError("advanced_entry applies only to VPT-X")
    if source_kind != POSITIONING_JOURNAL and compare_futures_intelligence:
        raise ValueError("futures intelligence comparison applies only to Positioning")

    inventory = discover_drive_sessions(
        remote=remote, archive=archive, runner=inventory_runner,
    )
    discovered = tuple(item.session for item in inventory)
    if not inventory:
        return NativeDriveBacktestResult(
            (), None, None, None, None, "no Drive session folders discovered")

    cache = VerifiedReplayCache(cache_root)
    drive_fetcher = fetcher or DriveReplayFetcher(remote=remote, archive=archive)

    def resolve(session: str, source: str):
        if source != "drive":
            raise ValueError("Drive workflow received a non-Drive source")
        return resolve_drive_session(
            cache, session=session, instrument=instrument,
            guard=guard, fetcher=drive_fetcher,
        )

    prepared = prepare_historical_replay(
        inventory, resolve=resolve, guard=guard,
        start=start, end=end, stop_on_error=True,
    )
    if not prepared.complete:
        return NativeDriveBacktestResult(
            discovered, prepared, None, None, None,
            "Drive preparation incomplete; inspect per-session failures")

    segments = dict(early_impulse_segments or {})
    if source_kind == EARLY_IMPULSE_JOURNAL:
        from .early_impulse_recorded_bridge import EarlyImpulseSegment
        if set(segments) != {item.session for item in prepared.ready}:
            raise ValueError("Early Impulse segment required for every selected session")
        if any(
            not isinstance(segment, EarlyImpulseSegment)
            or segment.underlying != instrument
            for segment in segments.values()
        ):
            raise ValueError("Early Impulse segment underlying must match instrument")
    elif segments:
        raise ValueError("Early Impulse segments apply only to Early Impulse archives")

    source_kinds = {item.session: source_kind for item in prepared.ready}
    timeline = preflight_routed_timeline(
        prepared, source_kinds=source_kinds, guard=guard,
    )
    if not timeline.complete:
        return NativeDriveBacktestResult(
            discovered, prepared, timeline, None, None,
            timeline.reason or "archive preflight incomplete")

    def native_executor(entry, *, source_kind, max_rows, segment):
        return replay_routed_archive(
            entry, source_kind=source_kind, max_rows=max_rows,
            advanced_entry=advanced_entry,
            compare_futures_intelligence=compare_futures_intelligence,
            segment=segment,
        )

    execution = execute_routed_timeline(
        timeline, guard=guard,
        early_impulse_segments=segments,
        max_rows=max_rows, executor=native_executor,
    )
    if not execution.complete:
        return NativeDriveBacktestResult(
            discovered, prepared, timeline, execution, None,
            execution.error or "native replay incomplete")
    report = build_native_alert_report(execution)
    return NativeDriveBacktestResult(
        discovered, prepared, timeline, execution, report, None)
