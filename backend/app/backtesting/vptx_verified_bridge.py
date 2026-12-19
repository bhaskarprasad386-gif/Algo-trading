"""Verified accepted-mailbox archive bridge to the real VPT-X replay engine.

The VPT-X replay consumes captured accepted Shared Runner frames, NOT raw
pre-admission journal rows. This bridge deliberately rejects other formats.
"""
from __future__ import annotations

from pathlib import Path

from .archive_integrity import ArchiveIntegrityError, parse_manifest, verify_parts
from .verified_replay_cache import CacheEntry


def replay_verified_vptx_mailbox(
    entry: CacheEntry, *, advanced_entry: bool = False,
) -> dict:
    if not isinstance(entry, CacheEntry):
        raise TypeError("verified cache entry required")
    if type(advanced_entry) is not bool:
        raise ValueError("advanced_entry must be boolean")
    folder = Path(entry.path)
    if folder.is_symlink() or not folder.is_dir():
        raise ArchiveIntegrityError("unsafe VPT-X detached archive")
    manifest_file = folder / "manifest.json"
    if manifest_file.is_symlink():
        raise ArchiveIntegrityError("unsafe VPT-X manifest")
    manifest = parse_manifest(manifest_file.read_bytes())
    if (manifest.session != entry.session or
            len(manifest.parts) != entry.part_count or
            manifest.total_bytes != entry.total_bytes):
        raise ArchiveIntegrityError("VPT-X archive metadata mismatch")
    if len(manifest.parts) != 1 or not manifest.parts[0].name.endswith(".jsonl"):
        raise ArchiveIntegrityError("VPT-X requires one accepted-mailbox JSONL capture")
    verify_parts(folder, manifest)
    part = manifest.parts[0]
    from app.scanner.vptx_replay import replay
    result = replay(
        folder / part.name,
        expected_sha256=part.sha256,
        source_kind="captured_accepted_mailbox",
        advanced_entry=advanced_entry,
    )
    return {**result, "archive_session": entry.session,
            "archive_sha256_checked": True,
            "research_only": True}
