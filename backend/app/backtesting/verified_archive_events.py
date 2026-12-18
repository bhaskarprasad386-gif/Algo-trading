"""SHA256-checked cached JSONL archive into the universal offline replay.

Archive parts must be named *.jsonl; other historical formats require an
explicit converter. This module never reads from live journals or Drive.
"""
from __future__ import annotations

from pathlib import Path
from typing import Iterator

from .archive_integrity import ArchiveIntegrityError, parse_manifest, verify_parts
from .replay_event_reader import read_replay_events
from .scanner_registry import ReplayEvent
from .verified_replay_cache import CacheEntry


def iter_verified_jsonl_archive(
    entry: CacheEntry, *,
    max_events: int = 2_000_000,
    max_line_bytes: int = 1 << 20,
) -> Iterator[ReplayEvent]:
    if not isinstance(entry, CacheEntry):
        raise TypeError("verified cache entry required")
    folder = Path(entry.path)
    if folder.is_symlink() or not folder.is_dir():
        raise ArchiveIntegrityError("unsafe archive directory")
    manifest_path = folder / "manifest.json"
    if manifest_path.is_symlink():
        raise ArchiveIntegrityError("unsafe manifest")
    manifest = parse_manifest(manifest_path.read_bytes())
    if (manifest.session != entry.session or len(manifest.parts) != entry.part_count
            or manifest.total_bytes != entry.total_bytes):
        raise ArchiveIntegrityError("cache metadata does not match manifest")
    verify_parts(folder, manifest)
    if any(not part.name.endswith(".jsonl") for part in manifest.parts):
        raise ArchiveIntegrityError("unsupported archive part format")
    total = 0
    previous = None
    for part in manifest.parts:
        for event in read_replay_events(
            folder / part.name, max_events=max_events, max_line_bytes=max_line_bytes
        ):
            total += 1
            if total > max_events:
                raise ArchiveIntegrityError("total event limit exceeded")
            if event.session != manifest.session:
                raise ArchiveIntegrityError("event session does not match archive")
            key = (event.session, event.timestamp_ns)
            if previous is not None and key < previous:
                raise ArchiveIntegrityError("archive parts are out of event order")
            previous = key
            yield event
