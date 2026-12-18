"""Multi-session verified archive replay regression tests."""
import hashlib
import json

import pytest

from app.backtesting.scanner_registry import ReplaySignal, ScannerRegistry
from app.backtesting.verified_replay_cache import CacheEntry
from app.backtesting.verified_session_replay import replay_verified_sessions


class CounterScanner:
    def __init__(self):
        self.count = 0
    def on_event(self, event):
        self.count += 1
        return (ReplaySignal("example", event.session, event.timestamp_ns,
                             event.instrument, "BUY", str(self.count), {}),)
    def finish(self):
        return ()


def registry():
    r = ScannerRegistry()
    r.register("example", CounterScanner)
    return r


def entry(tmp_path, day):
    folder = tmp_path / str(day)
    folder.mkdir()
    session = f"2026-12-{day:02d}"
    raw = (json.dumps({"session": session, "timestamp_ns": 1,
                       "instrument": "NIFTY", "payload": {}}) + "\n").encode()
    (folder / "ticks.jsonl").write_bytes(raw)
    (folder / "manifest.json").write_text(json.dumps({
        "version": 1, "session": session,
        "parts": [{"name": "ticks.jsonl", "bytes": len(raw),
                   "sha256": hashlib.sha256(raw).hexdigest()}],
    }))
    return CacheEntry(folder, session, 1, len(raw), False)


def test_two_sessions_one_adapter_instance(tmp_path):
    report = replay_verified_sessions(
        [entry(tmp_path, 16), entry(tmp_path, 17)],
        registry(), required_scanners=("example",))
    assert report.complete
    assert [s.pattern for s in report.signals] == ["1", "2"]


def test_reversed_sessions_rejected(tmp_path):
    with pytest.raises(ValueError, match="increasing"):
        replay_verified_sessions(
            [entry(tmp_path, 17), entry(tmp_path, 16)],
            registry(), required_scanners=("example",))


def test_duplicate_session_rejected(tmp_path):
    first = entry(tmp_path, 16)
    with pytest.raises(ValueError, match="increasing"):
        replay_verified_sessions(
            [first, first], registry(), required_scanners=("example",))


def test_total_limit_enforced(tmp_path):
    with pytest.raises(ValueError, match="limit"):
        replay_verified_sessions(
            [entry(tmp_path, 16), entry(tmp_path, 17)],
            registry(), required_scanners=("example",), max_total_events=1)


def test_missing_adapters_do_not_read_files(tmp_path):
    report = replay_verified_sessions(
        [CacheEntry(tmp_path / "does-not-exist", "2026-12-16", 1, 1, False)],
        registry())
    assert not report.complete
    assert report.signals == ()
