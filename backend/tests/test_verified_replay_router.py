"""Archive routing must be explicit and verified, never guessed by extension."""
import hashlib
import json

import pytest

from app.backtesting.archive_integrity import ArchiveIntegrityError
from app.backtesting.verified_replay_cache import CacheEntry
from app.backtesting.verified_replay_router import (
    VPTX_MAILBOX, POSITIONING_JOURNAL, inspect_replay_route,
    replay_routed_archive,
)


def archive(tmp_path, name):
    root = tmp_path / "detached"
    root.mkdir()
    payload = (b'{"event":"tick"}\n' if name.endswith(".jsonl")\n               else b"SQLite format 3\\x00" + b"0" * 100)
    (root / name).write_bytes(payload)
    (root / "manifest.json").write_text(json.dumps({
        "version": 1, "session": "2026-12-17",
        "parts": [{"name": name, "bytes": len(payload),
                   "sha256": hashlib.sha256(payload).hexdigest()}],
    }))
    return CacheEntry(root, "2026-12-17", 1, len(payload), False)


def test_vptx_route_requires_explicit_type(tmp_path):
    entry = archive(tmp_path, "mailbox.jsonl")
    with pytest.raises(ValueError, match="source_kind"):
        inspect_replay_route(entry, source_kind="auto")
    route = inspect_replay_route(entry, source_kind=VPTX_MAILBOX)
    assert route.scanner == "vptx-reversal"


def test_positioning_route_requires_sqlite(tmp_path):
    entry = archive(tmp_path, "journal.sqlite")
    route = inspect_replay_route(entry, source_kind=POSITIONING_JOURNAL)
    assert route.scanner == "positioning"
    with pytest.raises(ArchiveIntegrityError, match="JSONL"):
        inspect_replay_route(entry, source_kind=VPTX_MAILBOX)


def test_checksum_rechecked_before_routing(tmp_path):
    entry = archive(tmp_path, "mailbox.jsonl")
    (entry.path / "mailbox.jsonl").write_bytes(b"tampered archive!")
    with pytest.raises(ArchiveIntegrityError):
        inspect_replay_route(entry, source_kind=VPTX_MAILBOX)


def test_cross_scanner_flags_rejected(tmp_path):
    entry = archive(tmp_path, "mailbox.jsonl")
    with pytest.raises(ValueError, match="not applicable"):
        replay_routed_archive(
            entry, source_kind=VPTX_MAILBOX,
            compare_futures_intelligence=True)
