"""Offline multi-session verified archive replay orchestrator.

Consumes immutable CacheEntry objects. No Drive calls, live sockets, orders,
Telegram, or archive mutation. Scanner state persists across supplied sessions
within one replay run; individual adapters own their session reset logic.
"""
from __future__ import annotations

from collections.abc import Iterable, Iterator

from .scanner_registry import ReplayEvent, ScannerRegistry
from .universal_replay import (
    DEFAULT_SCANNERS, UniversalReplayReport, run_universal_replay,
)
from .verified_archive_events import iter_verified_jsonl_archive
from .verified_replay_cache import CacheEntry


def replay_verified_sessions(
    entries: Iterable[CacheEntry],
    registry: ScannerRegistry,
    *,
    scanners: Iterable[str] | str = "ALL_SCANNERS",
    required_scanners: Iterable[str] = DEFAULT_SCANNERS,
    allow_partial: bool = False,
    max_total_events: int = 2_000_000,
) -> UniversalReplayReport:
    """Replay verified archive sessions in strict ascending session order.

    The registry must contain production-equivalent offline adapters for
    meaningful scanner results. This function does not certify parity.
    """
    if type(max_total_events) is not int or max_total_events < 1:
        raise ValueError("invalid total event limit")
    count = 0
    previous_session = None

    def events() -> Iterator[ReplayEvent]:
        nonlocal count, previous_session
        for entry in entries:
            if not isinstance(entry, CacheEntry):
                raise TypeError("cache entry required")
            if previous_session is not None and entry.session <= previous_session:
                raise ValueError("archive sessions must be strictly increasing")
            previous_session = entry.session
            for event in iter_verified_jsonl_archive(
                entry, max_events=max_total_events
            ):
                count += 1
                if count > max_total_events:
                    raise ValueError("total event limit exceeded")
                yield event

    # Missing adapters must not cause a partial replay to be labelled complete.
    # The universal runner refuses to consume events unless partial is explicit.
    return run_universal_replay(
        events(), registry, scanners=scanners,
        required_scanners=required_scanners, allow_partial=allow_partial,
    )
