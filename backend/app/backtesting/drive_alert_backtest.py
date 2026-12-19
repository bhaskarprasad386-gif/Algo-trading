"""One-call Google Drive -> verified cache -> configurable alert-count replay.

This orchestration is read-only with respect to Drive and the live scanner
system. It supports only source kinds with an implemented continuous reader.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import subprocess
from typing import Callable, Iterable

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
    return DriveBacktestResult(
        discovered, prepared, timeline, replay,
        None if replay.complete else (replay.error or "replay incomplete"),
    )
