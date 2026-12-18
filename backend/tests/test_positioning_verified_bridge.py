"""Verified Positioning SQLite replay admission tests."""
import hashlib
import json

import pytest

from app.backtesting.archive_integrity import ArchiveIntegrityError
from app.backtesting.positioning_verified_bridge import replay_verified_positioning_archive
from app.backtesting.verified_replay_cache import CacheEntry


def entry(tmp_path, *, name="journal.sqlite", corrupt=False):
    folder = tmp_path / "detached"
    folder.mkdir()
    content = b"detached test fixture; not a real SQLite journal"
    part = folder / name
    part.write_bytes(content)
    (folder / "manifest.json").write_text(json.dumps({
        "version": 1, "session": "2026-12-17",
        "parts": [{"name": name, "bytes": len(content),
                   "sha256": hashlib.sha256(content).hexdigest()}],
    }))
    if corrupt:
        part.write_bytes(b"X" + content[1:])
    return CacheEntry(folder, "2026-12-17", 1, len(content), False)


def test_corrupt_sqlite_archive_rejected_before_replay(tmp_path):
    with pytest.raises(ArchiveIntegrityError, match="checksum"):
        replay_verified_positioning_archive(entry(tmp_path, corrupt=True))


def test_jsonl_cannot_masquerade_as_positioning_journal(tmp_path):
    with pytest.raises(ArchiveIntegrityError, match="SQLite"):
        replay_verified_positioning_archive(entry(tmp_path, name="ticks.jsonl"))


def test_wrong_cache_session_rejected(tmp_path):
    source = entry(tmp_path)
    altered = CacheEntry(source.path, "2026-12-16", 1, source.total_bytes, False)
    with pytest.raises(ArchiveIntegrityError, match="metadata"):
        replay_verified_positioning_archive(altered)


@pytest.mark.parametrize("limit", [0, -1, True, 1_000_001])
def test_invalid_row_limit_rejected(limit, tmp_path):
    with pytest.raises(ValueError, match="max_rows"):
        replay_verified_positioning_archive(
            CacheEntry(tmp_path, "2026-12-17", 1, 1, False), max_rows=limit)
