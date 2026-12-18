"""Verified detached SQLite archive -> real Positioning offline replay.

Only SHA256-verified immutable cache parts are accepted. Production's existing
positioning replay performs its own read-only SQLite, payload and identity
checks. No broker, websocket, order or backup control is invoked here.
"""
from __future__ import annotations

from pathlib import Path

from .archive_integrity import ArchiveIntegrityError, parse_manifest, verify_parts
from .verified_replay_cache import CacheEntry


def replay_verified_positioning_archive(
    entry: CacheEntry, *,
    max_rows: int = 100_000,
    warmup: int = 48,
    compare_futures_intelligence: bool = False,
) -> dict:
    if not isinstance(entry, CacheEntry):
        raise TypeError("verified cache entry required")
    if type(max_rows) is not int or not 1 <= max_rows <= 1_000_000:
        raise ValueError("max_rows outside 1–1000000")
    folder = Path(entry.path)
    if folder.is_symlink() or not folder.is_dir():
        raise ArchiveIntegrityError("unsafe detached archive directory")
    manifest_file = folder / "manifest.json"
    if manifest_file.is_symlink():
        raise ArchiveIntegrityError("unsafe detached manifest")
    manifest = parse_manifest(manifest_file.read_bytes())
    if (manifest.session != entry.session or
            len(manifest.parts) != entry.part_count or
            manifest.total_bytes != entry.total_bytes):
        raise ArchiveIntegrityError("archive cache metadata mismatch")
    if not 1 <= len(manifest.parts) <= 16:
        raise ArchiveIntegrityError("positioning requires 1–16 detached SQLite shards")
    if any(not part.name.endswith((".sqlite", ".sqlite3", ".db"))
           for part in manifest.parts):
        raise ArchiveIntegrityError("positioning requires detached SQLite journal parts")
    verify_parts(folder, manifest)
    paths = [folder / part.name for part in manifest.parts]
    # Import only after archive validation. The production replay validates
    # detached copies, WAL sidecars, per-row hashes and global arrival order.
    from app.scanner.short_covering_long_unwinding.offline_replay import run
    result = run(
        paths, max_rows=max_rows, warmup=warmup,
        compare_futures_intelligence=compare_futures_intelligence,
    )
    return {**result, "archive_session": entry.session,
            "archive_sha256_checked": True,
            "research_only": True}
