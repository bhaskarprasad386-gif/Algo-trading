"""Explicit, fail-closed dispatch to production offline replay engines.

File suffixes alone cannot distinguish a generic JSONL tick stream from an
accepted VPT-X mailbox capture. The operator must declare the source kind.
No live broker, VPS backup, or network operation is performed.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from .archive_integrity import ArchiveIntegrityError, parse_manifest, verify_parts
from .archive_payload_probe import probe_payload, require_declared_source
from .early_impulse_recorded_bridge import EarlyImpulseSegment
from .verified_replay_cache import CacheEntry

VPTX_MAILBOX = "vptx_accepted_mailbox"
EARLY_IMPULSE_JOURNAL = "early_impulse_sqlite_journal"
POSITIONING_JOURNAL = "positioning_sqlite_journal"
NORMALIZED_JSONL = "normalized_replay_jsonl"


@dataclass(frozen=True)
class ReplayRoute:
    scanner: str
    source_kind: str
    session: str
    parts: tuple[str, ...]


def inspect_replay_route(entry: CacheEntry, *, source_kind: str) -> ReplayRoute:
    """Verify bytes and source format before choosing a scanner engine."""
    if not isinstance(entry, CacheEntry):
        raise TypeError("verified cache entry required")
    if source_kind not in {VPTX_MAILBOX, POSITIONING_JOURNAL, EARLY_IMPULSE_JOURNAL, NORMALIZED_JSONL}:
        raise ValueError("explicit supported source_kind required")
    root = Path(entry.path)
    if root.is_symlink() or not root.is_dir():
        raise ArchiveIntegrityError("unsafe detached archive")
    manifest_path = root / "manifest.json"
    if manifest_path.is_symlink():
        raise ArchiveIntegrityError("unsafe manifest")
    manifest = parse_manifest(manifest_path.read_bytes())
    if (manifest.session != entry.session or
            len(manifest.parts) != entry.part_count or
            manifest.total_bytes != entry.total_bytes):
        raise ArchiveIntegrityError("archive cache metadata mismatch")
    if source_kind == NORMALIZED_JSONL:
        if not 1 <= len(manifest.parts) <= 4096 or any(
            not part.name.endswith(".jsonl") for part in manifest.parts
        ):
            raise ArchiveIntegrityError("normalized replay requires JSONL parts")
        scanner = "universal"
    elif source_kind == VPTX_MAILBOX:
        if len(manifest.parts) != 1 or not manifest.parts[0].name.endswith(".jsonl"):
            raise ArchiveIntegrityError("accepted mailbox requires one JSONL capture")
        scanner = "vptx-reversal"
    else:
        if not 1 <= len(manifest.parts) <= 16 or any(
            not p.name.endswith((".sqlite", ".sqlite3", ".db"))
            for p in manifest.parts
        ):
            raise ArchiveIntegrityError("journal replay requires detached SQLite shards")
        scanner = "positioning" if source_kind == POSITIONING_JOURNAL else "early-impulse"
    verify_parts(root, manifest)
    # Container signature is a second guard, never a substitute for SHA256
    # or the engine's schema-level validation.
    for part in manifest.parts:
        require_declared_source(probe_payload(root / part.name), source_kind)
    return ReplayRoute(scanner, source_kind, manifest.session,
                       tuple(p.name for p in manifest.parts))


def replay_routed_archive(
    entry: CacheEntry, *, source_kind: str,
    max_rows: int = 100_000, advanced_entry: bool = False,
    compare_futures_intelligence: bool = False,
    segment: EarlyImpulseSegment | None = None,
) -> dict:
    """Execute exactly the declared engine; never silently reinterpret data."""
    route = inspect_replay_route(entry, source_kind=source_kind)
    if source_kind != EARLY_IMPULSE_JOURNAL and segment is not None:
        raise ValueError("segment only applicable to Early Impulse")
    if source_kind == NORMALIZED_JSONL:
        raise ValueError("normalized archives require continuous replay registry")
    if source_kind == EARLY_IMPULSE_JOURNAL:
        if not isinstance(segment, EarlyImpulseSegment):
            raise ValueError("explicit Early Impulse segment required")
        if advanced_entry or compare_futures_intelligence:
            raise ValueError("other scanner flags not applicable to Early Impulse")
        from .early_impulse_journal import replay_segment
        result = replay_segment(
            [Path(entry.path) / name for name in route.parts],
            route.session, segment, max_rows,
        )
    elif source_kind == VPTX_MAILBOX:
        if compare_futures_intelligence:
            raise ValueError("positioning comparison not applicable to VPT-X")
        from .vptx_verified_bridge import replay_verified_vptx_mailbox
        result = replay_verified_vptx_mailbox(entry, advanced_entry=advanced_entry)
    else:
        if advanced_entry:
            raise ValueError("VPT-X advanced_entry not applicable to positioning")
        from .positioning_verified_bridge import replay_verified_positioning_archive
        result = replay_verified_positioning_archive(
            entry, max_rows=max_rows,
            compare_futures_intelligence=compare_futures_intelligence,
        )
    return {**result, "replay_route": {
        "scanner": route.scanner, "source_kind": route.source_kind,
        "session": route.session, "parts": list(route.parts),
    }}
