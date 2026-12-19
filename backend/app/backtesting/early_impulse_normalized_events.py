"""Verified detached Early Impulse journal -> normalized replay events.

Conversion is restricted to a single archive session and detached immutable
SQLite shards. It never accesses live production journals or broker feeds.
"""
from __future__ import annotations

from contextlib import closing
from pathlib import Path
from typing import Iterator

from .archive_integrity import ArchiveIntegrityError, parse_manifest, verify_parts
from .historical_event_converter import convert_historical_records
from .scanner_registry import ReplayEvent
from .verified_replay_cache import CacheEntry


def iter_verified_early_impulse_events(
    entry: CacheEntry, *,
    max_rows: int = 100_000,
) -> Iterator[ReplayEvent]:
    if not isinstance(entry, CacheEntry):
        raise TypeError("verified cache entry required")
    if type(max_rows) is not int or not 1 <= max_rows <= 2_000_000:
        raise ValueError("invalid row limit")
    root = Path(entry.path)
    if root.is_symlink() or not root.is_dir():
        raise ArchiveIntegrityError("unsafe detached archive")
    manifest_file = root / "manifest.json"
    if manifest_file.is_symlink():
        raise ArchiveIntegrityError("unsafe manifest")
    manifest = parse_manifest(manifest_file.read_bytes())
    if (manifest.session != entry.session or
            len(manifest.parts) != entry.part_count or
            manifest.total_bytes != entry.total_bytes):
        raise ArchiveIntegrityError("archive metadata mismatch")
    if not 1 <= len(manifest.parts) <= 16 or any(
        not part.name.endswith((".sqlite", ".sqlite3", ".db"))
        for part in manifest.parts
    ):
        raise ArchiveIntegrityError("detached SQLite journal required")
    verify_parts(root, manifest)
    from .early_impulse_journal import _records
    from app.scanner.short_covering_long_unwinding.replay_journal import detached_paths

    audit = {"rows": 0, "missing_sequences": 0}
    paths = [root / part.name for part in manifest.parts]
    # The normalized stream retains all recorded instrument rows and arrival
    # order; do not silently discard options or non-selected instruments.
    with closing(_records(detached_paths(paths), entry.session, max_rows, audit, set())) as rows:
        for event in convert_historical_records(rows):
            if event.session != entry.session:
                raise ArchiveIntegrityError("converted event outside archive session")
            yield event
