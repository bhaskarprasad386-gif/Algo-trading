import hashlib
import json

from app.backtesting.archive_payload_probe import probe_payload, require_declared_source
from app.backtesting.verified_replay_cache import CacheEntry
from app.backtesting.verified_replay_router import (
    NORMALIZED_JSONL, inspect_replay_route,
)


def test_normalized_route_accepts_verified_event_archive(tmp_path):
    payload = (
        '{"session":"2026-12-16","timestamp_ns":1797400000000000000,'
        '"instrument":"NIFTY","payload":{}}\n'
    ).encode()
    (tmp_path / "events.jsonl").write_bytes(payload)
    manifest = {
        "version": 1, "session": "2026-12-16",
        "parts": [{"name": "events.jsonl", "bytes": len(payload),
                   "sha256": hashlib.sha256(payload).hexdigest()}],
    }
    (tmp_path / "manifest.json").write_text(json.dumps(manifest))
    entry = CacheEntry(tmp_path, "2026-12-16", 1, len(payload), True)
    route = inspect_replay_route(entry, source_kind=NORMALIZED_JSONL)
    assert route.scanner == "universal"
    assert route.parts == ("events.jsonl",)


def test_normalized_probe_rejects_sqlite(tmp_path):
    part = tmp_path / "part.jsonl"
    part.write_bytes(b"SQLite format 3\\x00" + b"0" * 20)
    import pytest
    with pytest.raises(ValueError):
        require_declared_source(probe_payload(part), NORMALIZED_JSONL)
