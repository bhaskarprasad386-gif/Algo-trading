"""Read-only end-to-end preparation and continuous replay for finalized sessions.

No VPS, rclone, broker, or backup side effects. The caller supplies verified
cache resolution, finalized cutoff, archive source kinds, and resource guard.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Iterable, Mapping

from .historical_timeline import SessionSource
from .latest_session_replay import prepare_through_completed_session
from .routed_timeline_preflight import preflight_routed_timeline
from .continuous_replay import ContinuousReplayResult, replay_continuous_jsonl
from .scanner_registry import ScannerRegistry
from .universal_replay import DEFAULT_SCANNERS
from .verified_replay_cache import CacheEntry


def replay_finalized_sessions(
    inventory: Iterable[SessionSource],
    registry: ScannerRegistry,
    *,
    completed_through: str,
    resolve: Callable[[str, str], CacheEntry],
    source_kinds: Mapping[str, str],
    guard: Callable[[], bool],
    start: str | None = None,
    scanners: Iterable[str] | str = "ALL_SCANNERS",
    required_scanners: Iterable[str] = DEFAULT_SCANNERS,
    max_events: int = 2_000_000,
    max_signals: int = 2_000_000,
    require_adapter_preflight: bool = False,
) -> ContinuousReplayResult:
    """Fail closed at every stage; never return a partial scanner report."""
    if type(require_adapter_preflight) is not bool:
        raise ValueError("adapter preflight flag must be boolean")
    if not isinstance(registry, ScannerRegistry):
        raise TypeError("scanner registry required")
    if not callable(guard):
        raise TypeError("backup guard required")
    if type(max_events) is not int or max_events < 1:
        raise ValueError("invalid event limit")
    if type(max_signals) is not int or max_signals < 1:
        raise ValueError("invalid signal limit")
    # A generator is single-use: preflight and replay must receive the same
    # immutable selection, rather than replaying an exhausted iterator.
    if scanners != "ALL_SCANNERS" and not isinstance(scanners, str):
        scanners = tuple(scanners)
    if scanners != "ALL_SCANNERS":
        selected = (scanners,) if isinstance(scanners, str) else scanners
        if (not selected or any(not isinstance(name, str) or not name for name in selected)
                or len(set(selected)) != len(selected)):
            raise ValueError("invalid or duplicate scanner selection")
    # Required scanners may also be supplied as a generator. Reuse the
    # identical requirement set for early coverage and actual replay.
    required_scanners = tuple(required_scanners)
    if (any(not isinstance(name, str) or not name for name in required_scanners)
            or len(set(required_scanners)) != len(required_scanners)):
        raise ValueError("invalid or duplicate required scanners")
    if require_adapter_preflight:
        # Scanner readiness is a precondition, not a post-download discovery.
        # Fail before any archive/cache resolution or Drive fetch is attempted.
        from .offline_adapter_coverage import audit_offline_scanner_coverage
        if scanners == "ALL_SCANNERS":
            expected = tuple(required_scanners)
            if not expected:
                raise ValueError("required scanner list cannot be empty")
        elif isinstance(scanners, str):
            expected = (scanners,)
        else:
            expected = tuple(scanners)
            if not expected:
                raise ValueError("scanner selection cannot be empty")
        # Strict mode checks the actual adapter protocol before archive I/O,
        # not merely whether a factory name was registered.
        coverage = audit_offline_scanner_coverage(
            registry, required_scanners=expected, instantiate=True)
        if not coverage.ready:
            return ContinuousReplayResult(
                False, None, (), "missing offline scanner adapters: " +
                ", ".join(coverage.missing or coverage.broken))
    prepared = prepare_through_completed_session(
        inventory, completed_through=completed_through,
        resolve=resolve, guard=guard, start=start,
    )
    dates = tuple(item.session for item in prepared.ready)
    if not prepared.complete:
        return ContinuousReplayResult(
            False, None, dates, "historical session preparation incomplete")
    # Explicit kinds must cover precisely the selected finalized sessions.
    # Never guess journal types from filenames or accept an extra future day.
    if set(source_kinds) != set(dates):
        return ContinuousReplayResult(
            False, None, dates, "missing or extra archive source declaration")
    timeline = preflight_routed_timeline(
        prepared, source_kinds=source_kinds, guard=guard)
    if not timeline.complete:
        return ContinuousReplayResult(
            False, None, dates, timeline.reason or "archive preflight failed")
    return replay_continuous_jsonl(
        timeline, registry, guard=guard, scanners=scanners,
        required_scanners=required_scanners, max_events=max_events,
        max_signals=max_signals,
    )


def replay_with_finalization_evidence(
    inventory: Iterable[SessionSource],
    registry: ScannerRegistry,
    *,
    completed_through: str,
    finalized_sessions: Mapping[str, bool],
    resolve: Callable[[str, str], CacheEntry],
    source_kinds: Mapping[str, str],
    guard: Callable[[], bool],
    start: str | None = None,
    scanners: Iterable[str] | str = "ALL_SCANNERS",
    required_scanners: Iterable[str] = DEFAULT_SCANNERS,
    max_events: int = 2_000_000,
    max_signals: int = 2_000_000,
) -> ContinuousReplayResult:
    """Strict entrypoint: require independent session-finalization evidence.

    The caller must obtain finalized_sessions from its trusted archive
    finalization controller. A discovered or SHA-verified archive alone does
    not prove market-session completion. No live/backup side effects.
    """
    from datetime import date

    if not callable(guard):
        raise TypeError("backup guard required")
    if not isinstance(finalized_sessions, Mapping):
        raise TypeError("finalization evidence mapping required")
    try:
        cutoff = date.fromisoformat(completed_through)
        if cutoff.isoformat() != completed_through:
            raise ValueError("noncanonical cutoff")
        begin = date.fromisoformat(start) if start is not None else None
        if begin is not None and (begin.isoformat() != start or begin > cutoff):
            raise ValueError("invalid start")
    except (TypeError, ValueError) as exc:
        raise ValueError("invalid finalized session date range") from exc
    rows = tuple(inventory)
    # Inventory and evidence are external inputs. Reject malformed identities
    # rather than silently omitting a day from the finalized-session gate.
    for item in rows:
        if not isinstance(item, SessionSource):
            raise ValueError("invalid session inventory record")
        try:
            day = date.fromisoformat(item.session)
        except (TypeError, ValueError) as exc:
            raise ValueError("invalid session inventory date") from exc
        if day.isoformat() != item.session or item.source not in ("drive", "local"):
            raise ValueError("invalid session inventory identity")
    for day in finalized_sessions:
        if not isinstance(day, str):
            raise ValueError("invalid finalization evidence date")
        try:
            parsed = date.fromisoformat(day)
        except ValueError as exc:
            raise ValueError("invalid finalization evidence date") from exc
        if parsed.isoformat() != day:
            raise ValueError("invalid finalization evidence date")
    selected = {item.session for item in rows
                if (begin is None or item.session >= start)
                and item.session <= completed_through}
    if not selected:
        return ContinuousReplayResult(False, None, (), "no selected finalized sessions")
    if (set(finalized_sessions) != selected
            or any(type(finalized_sessions[day]) is not bool
                   or not finalized_sessions[day] for day in selected)):
        return ContinuousReplayResult(
            False, None, tuple(sorted(selected)),
            "missing or unconfirmed session-finalization evidence",
        )
    if not guard():
        return ContinuousReplayResult(False, None, (), "backup guard deferred replay")
    result = replay_finalized_sessions(
        rows, registry, completed_through=completed_through,
        resolve=resolve, source_kinds=source_kinds, guard=guard,
        start=start, scanners=scanners, required_scanners=required_scanners,
        max_events=max_events, max_signals=max_signals,
    )
    # The backup guard may flip while a long replay is running. Never publish
    # its report unless the guard still permits work after the final event.
    if not guard():
        return ContinuousReplayResult(
            False, None, result.sessions, "backup guard deferred replay")
    if result.complete and (len(result.sessions) != len(selected)
                            or set(result.sessions) != selected):
        return ContinuousReplayResult(
            False, None, result.sessions, "finalized session coverage mismatch")
    return result


def replay_with_bound_manifest_evidence(
    inventory: Iterable[SessionSource],
    registry: ScannerRegistry,
    *,
    completed_through: str,
    finalized_sessions: Mapping[str, bool],
    manifest_sha256: Mapping[str, str],
    resolve: Callable[[str, str], CacheEntry],
    source_kinds: Mapping[str, str],
    guard: Callable[[], bool],
    start: str | None = None,
    scanners: Iterable[str] | str = "ALL_SCANNERS",
    required_scanners: Iterable[str] = DEFAULT_SCANNERS,
    max_events: int = 2_000_000,
    max_signals: int = 2_000_000,
) -> ContinuousReplayResult:
    """Bind controller-provided finalization evidence to archive manifest bytes.

    Expected SHA256 values must come from an independently trusted finalized
    archive record, never from the candidate cache directory being checked.
    """
    import hashlib
    import re
    from pathlib import Path

    rows = tuple(inventory)
    selected = {item.session for item in rows if isinstance(item, SessionSource)
                and (start is None or item.session >= start)
                and item.session <= completed_through}
    if set(manifest_sha256) != selected or any(
        not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None
        for value in manifest_sha256.values()
    ):
        return ContinuousReplayResult(
            False, None, tuple(sorted(selected)),
            "missing or invalid finalized archive manifest digest")
    verified_entries: list[tuple[str, CacheEntry]] = []
    def checked_resolve(day: str, source: str) -> CacheEntry:
        from .archive_integrity import ArchiveIntegrityError, parse_manifest
        entry = resolve(day, source)
        if not isinstance(entry, CacheEntry) or entry.session != day:
            raise ArchiveIntegrityError("resolved archive session mismatch")
        folder = Path(entry.path)
        manifest_path = folder / "manifest.json"
        if folder.is_symlink() or manifest_path.is_symlink():
            raise ArchiveIntegrityError("unsafe archive manifest")
        data = manifest_path.read_bytes()
        if hashlib.sha256(data).hexdigest() != manifest_sha256[day]:
            raise ArchiveIntegrityError("finalized archive manifest digest mismatch")
        manifest = parse_manifest(data)
        if (manifest.session != day
                or len(manifest.parts) != entry.part_count
                or manifest.total_bytes != entry.total_bytes):
            raise ArchiveIntegrityError("finalized archive metadata mismatch")
        verified_entries.append((day, entry))
        return entry
    result = replay_with_finalization_evidence(
        rows, registry, completed_through=completed_through,
        finalized_sessions=finalized_sessions, resolve=checked_resolve,
        source_kinds=source_kinds, guard=guard, start=start,
        scanners=scanners, required_scanners=required_scanners,
        max_events=max_events, max_signals=max_signals,
    )
    if not result.complete:
        return result
    if (len(result.sessions) != len(selected)
            or set(result.sessions) != selected):
        return ContinuousReplayResult(
            False, None, result.sessions, "finalized session coverage mismatch")
    # Recheck the actual resolved archive after replay. An archive changed
    # between preparation and publication must never yield a valid report.
    from .archive_integrity import ArchiveIntegrityError, parse_manifest, verify_parts
    try:
        if len(verified_entries) != len(result.sessions):
            raise ArchiveIntegrityError("resolved session count mismatch")
        for day, entry in verified_entries:
            folder = Path(entry.path)
            manifest_path = folder / "manifest.json"
            if folder.is_symlink() or manifest_path.is_symlink():
                raise ArchiveIntegrityError("unsafe finalized archive")
            data = manifest_path.read_bytes()
            if hashlib.sha256(data).hexdigest() != manifest_sha256[day]:
                raise ArchiveIntegrityError("finalized manifest changed during replay")
            manifest = parse_manifest(data)
            if manifest.session != day:
                raise ArchiveIntegrityError("finalized archive session changed")
            verify_parts(folder, manifest)
        if not guard():
            raise ArchiveIntegrityError("backup guard declined publication")
    except (OSError, ValueError, RuntimeError):
        return ContinuousReplayResult(
            False, None, result.sessions, "finalized archive changed or replay deferred")
    return result
