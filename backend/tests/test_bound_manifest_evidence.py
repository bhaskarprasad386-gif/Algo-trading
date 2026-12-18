import hashlib
import json

from app.backtesting.historical_timeline import SessionSource
from app.backtesting.scanner_registry import ScannerRegistry
from app.backtesting.verified_replay_cache import CacheEntry
from app.backtesting.continuous_replay import ContinuousReplayResult
from app.backtesting.latest_session_pipeline import replay_with_bound_manifest_evidence


def test_bound_manifest_sha_must_match_before_replay(monkeypatch, tmp_path):
    import app.backtesting.latest_session_pipeline as module
    day = "2026-12-18"
    archive = tmp_path / "archive"
    archive.mkdir()
    part = b'{"session":"2026-12-18"}\n'
    (archive / "events.jsonl").write_bytes(part)
    raw = json.dumps({
        "version": 1, "session": day,
        "parts": [{"name": "events.jsonl", "bytes": len(part), "sha256": hashlib.sha256(part).hexdigest()}],
    }).encode()
    (archive / "manifest.json").write_bytes(raw)
    actual = hashlib.sha256(raw).hexdigest()
    def pipeline(rows, registry, *, resolve, **kwargs):
        try:
            resolve(day, "local")
        except ValueError:
            return ContinuousReplayResult(False, None, (), "digest rejected")
        return ContinuousReplayResult(True, None, (day,), None)
    monkeypatch.setattr(module, "replay_finalized_sessions", pipeline)
    kwargs = dict(
        inventory=(SessionSource(day, "local", False, False),),
        registry=ScannerRegistry(), completed_through=day,
        finalized_sessions={day: True},
        resolve=lambda *args: CacheEntry(archive, day, 1, len(part), True),
        source_kinds={day: "normalized_replay_jsonl"}, guard=lambda: True,
    )
    rejected = replay_with_bound_manifest_evidence(
        **kwargs, manifest_sha256={day: "0" * 64})
    assert not rejected.complete and rejected.report is None
    accepted = replay_with_bound_manifest_evidence(
        **kwargs, manifest_sha256={day: actual})
    assert accepted.complete


def test_missing_manifest_digest_never_resolves_archive():
    day = "2026-12-18"
    def forbidden(*args):
        raise AssertionError("must not resolve")
    result = replay_with_bound_manifest_evidence(
        (SessionSource(day, "local", False, False),), ScannerRegistry(),
        completed_through=day, finalized_sessions={day: True},
        manifest_sha256={}, resolve=forbidden, source_kinds={},
        guard=lambda: True)
    assert not result.complete
    assert "digest" in result.error


def test_archive_mutation_during_replay_blocks_publication(monkeypatch, tmp_path):
    import app.backtesting.latest_session_pipeline as module
    day = "2026-12-18"
    folder = tmp_path / "verified"
    folder.mkdir()
    payload = b'{"session":"2026-12-18"}\\n'
    (folder / "events.jsonl").write_bytes(payload)
    raw = json.dumps({"version": 1, "session": day, "parts": [
        {"name": "events.jsonl", "bytes": len(payload),
         "sha256": hashlib.sha256(payload).hexdigest()}]}).encode()
    (folder / "manifest.json").write_bytes(raw)
    def replay(rows, registry, *, resolve, **kwargs):
        resolve(day, "local")
        (folder / "events.jsonl").write_bytes(b"tampered")
        return ContinuousReplayResult(True, object(), (day,), None)
    monkeypatch.setattr(module, "replay_finalized_sessions", replay)
    result = replay_with_bound_manifest_evidence(
        (SessionSource(day, "local", False, False),), ScannerRegistry(),
        completed_through=day, finalized_sessions={day: True},
        manifest_sha256={day: hashlib.sha256(raw).hexdigest()},
        resolve=lambda *args: CacheEntry(folder, day, 1, len(payload), True),
        source_kinds={day: "normalized_replay_jsonl"}, guard=lambda: True)
    assert not result.complete and result.report is None
