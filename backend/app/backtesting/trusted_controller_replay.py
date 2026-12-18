"""Read-only entrypoint from detached controller attestations to replay.

The trusted root must be supplied by deployment configuration and must not be
inside the candidate archive cache. No network, broker or backup side effects.
"""
from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Callable, Iterable, Mapping

from .continuous_replay import ContinuousReplayResult
from .controller_record_loader import load_controller_records
from .finalization_record_pipeline import replay_controller_finalized_sessions
from .historical_timeline import SessionSource
from .scanner_registry import ScannerRegistry
from .universal_replay import DEFAULT_SCANNERS
from .verified_replay_cache import CacheEntry


def replay_from_trusted_controller_directory(
    inventory: Iterable[SessionSource],
    registry: ScannerRegistry,
    *,
    trusted_root: Path,
    completed_through: str,
    resolve: Callable[[str, str], CacheEntry],
    source_kinds: Mapping[str, str],
    guard: Callable[[], bool],
    start: str | None = None,
    scanners: Iterable[str] | str = "ALL_SCANNERS",
    required_scanners: Iterable[str] = DEFAULT_SCANNERS,
    max_events: int = 2_000_000,
    max_signals: int = 2_000_000,
) -> ContinuousReplayResult:
    """Require detached controller records before any cache resolution."""
    if not callable(guard):
        raise TypeError("backup guard required")
    if not guard():
        return ContinuousReplayResult(False, None, (), "backup guard deferred replay")
    try:
        cutoff = date.fromisoformat(completed_through)
        begin = date.fromisoformat(start) if start is not None else None
        if cutoff.isoformat() != completed_through or (
            begin is not None and (begin.isoformat() != start or begin > cutoff)
        ):
            raise ValueError("invalid date range")
    except (TypeError, ValueError) as exc:
        raise ValueError("invalid replay date range") from exc
    rows = tuple(inventory)
    for item in rows:
        if not isinstance(item, SessionSource):
            raise ValueError("invalid inventory item")
        try:
            parsed = date.fromisoformat(item.session)
        except (TypeError, ValueError) as exc:
            raise ValueError("invalid inventory session") from exc
        if parsed.isoformat() != item.session or item.source not in ("drive", "local"):
            raise ValueError("invalid inventory identity")
    selected = tuple(sorted({
        item.session for item in rows
        if (start is None or item.session >= start)
        and item.session <= completed_through
    }))
    if not selected:
        return ContinuousReplayResult(False, None, (), "no selected historical sessions")
    root = Path(trusted_root)
    if root.is_symlink() or not root.is_dir():
        return ContinuousReplayResult(False, None, selected, "unsafe controller directory")
    try:
        records = load_controller_records(root, selected)
    except (OSError, ValueError):
        return ContinuousReplayResult(False, None, selected, "controller records unavailable or invalid")
    if not guard():
        return ContinuousReplayResult(False, None, selected, "backup guard deferred replay")
    # A controller record cannot attest an archive inside its own evidence
    # directory. Reject overlapping paths even when the supplied resolver is
    # misconfigured. Resolve only detached archive copies.
    trusted_path = root.resolve(strict=True)
    def isolated_resolve(day: str, source: str) -> CacheEntry:
        from .archive_integrity import ArchiveIntegrityError
        entry = resolve(day, source)
        if not isinstance(entry, CacheEntry):
            raise ArchiveIntegrityError("verified cache entry required")
        archive_path = Path(entry.path).resolve(strict=True)
        if (archive_path == trusted_path
                or trusted_path in archive_path.parents
                or archive_path in trusted_path.parents):
            raise ArchiveIntegrityError("controller records and archive cache overlap")
        return entry
    return replay_controller_finalized_sessions(
        rows, registry, completed_through=completed_through,
        controller_records=records, resolve=isolated_resolve,
        source_kinds=source_kinds, guard=guard, start=start,
        scanners=scanners, required_scanners=required_scanners,
        max_events=max_events, max_signals=max_signals,
    )
