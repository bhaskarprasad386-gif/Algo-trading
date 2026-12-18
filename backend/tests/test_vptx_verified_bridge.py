"""VPT-X verified mailbox bridge rejects incompatible archive sources."""
import hashlib
import json

import pytest

from app.backtesting.archive_integrity import ArchiveIntegrityError
from app.backtesting.verified_replay_cache import CacheEntry
from app.backtesting.vptx_verified_bridge import replay_verified_vptx_mailbox


def entry(tmp_path, name="mailbox.jsonl", corrupt=False):
    root = tmp_path / "archive"
    root.mkdir()
    raw = b'{"not":"an accepted mailbox frame"}\n'
    (root / name).write_bytes(raw)
    (root / "manifest.json").write_text(json.dumps({
        "version": 1, "session": "2026-12-17",
        "parts": [{"name": name, "bytes": len(raw),
                   "sha256": hashlib.sha256(raw).hexdigest()}],
    }))
    if corrupt:
        (root / name).write_bytes(b"X" + raw[1:])
    return CacheEntry(root, "2026-12-17", 1, len(raw), False)


def test_corrupt_archive_fails_before_scanner(tmp_path):
    with pytest.raises(ArchiveIntegrityError):
        replay_verified_vptx_mailbox(entry(tmp_path, corrupt=True))


def test_sqlite_journal_not_accepted_mailbox(tmp_path):
    with pytest.raises(ArchiveIntegrityError, match="accepted-mailbox"):
        replay_verified_vptx_mailbox(entry(tmp_path, "journal.sqlite"))


def test_wrong_cache_metadata_rejected(tmp_path):
    source = entry(tmp_path)
    wrong = CacheEntry(source.path, "2026-12-16", 1, source.total_bytes, False)
    with pytest.raises(ArchiveIntegrityError, match="metadata"):
        replay_verified_vptx_mailbox(wrong)


def test_valid_archive_but_invalid_frame_fails_real_scanner(tmp_path):
    with pytest.raises(ValueError, match="invalid frame"):
        replay_verified_vptx_mailbox(entry(tmp_path))


def test_invalid_advanced_entry_flag_rejected(tmp_path):
    with pytest.raises(ValueError, match="advanced_entry"):
        replay_verified_vptx_mailbox(entry(tmp_path), advanced_entry=1)
