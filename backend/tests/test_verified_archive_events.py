"""Verified cache archive event replay tests."""
import hashlib
import json

import pytest

from app.backtesting.archive_integrity import ArchiveIntegrityError
from app.backtesting.verified_archive_events import iter_verified_jsonl_archive
from app.backtesting.verified_replay_cache import CacheEntry


def archive(tmp_path, *, corrupt=False, second_day=False):
    folder = tmp_path / "cache"
    folder.mkdir()
    raw = (json.dumps({
        "session": "2026-12-17" if second_day else "2026-12-16",
        "timestamp_ns": 1, "instrument": "NIFTY", "payload": {},
    }) + "\n").encode()
    part = folder / "part-000.jsonl"
    part.write_bytes(raw)
    manifest = {"version": 1, "session": "2026-12-16",
                "parts": [{"name": part.name, "bytes": len(raw),
                           "sha256": hashlib.sha256(raw).hexdigest()}]}
    (folder / "manifest.json").write_text(json.dumps(manifest))
    if corrupt:
        part.write_bytes(raw.replace(b"NIFTY", b"SENSE"))
    return CacheEntry(folder, "2026-12-16", 1, len(raw), False)


def test_verified_archive_replay(tmp_path):
    entry = archive(tmp_path)
    events = list(iter_verified_jsonl_archive(entry))
    assert len(events) == 1
    assert events[0].instrument == "NIFTY"


def test_corrupt_part_rejected(tmp_path):
    entry = archive(tmp_path, corrupt=True)
    with pytest.raises(ArchiveIntegrityError):
        list(iter_verified_jsonl_archive(entry))


def test_wrong_session_rejected(tmp_path):
    entry = archive(tmp_path, second_day=True)
    with pytest.raises(ArchiveIntegrityError, match="session"):
        list(iter_verified_jsonl_archive(entry))


def test_cache_metadata_mismatch_rejected(tmp_path):
    entry = archive(tmp_path)
    invalid = CacheEntry(entry.path, entry.session, 2, entry.total_bytes, False)
    with pytest.raises(ArchiveIntegrityError, match="metadata"):
        list(iter_verified_jsonl_archive(invalid))
