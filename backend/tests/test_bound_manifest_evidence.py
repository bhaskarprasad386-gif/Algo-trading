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
    raw = json.dumps({
        "version": 1, "session": day,
        "parts": [{"name": "events.jsonl", "bytes": 12, "sha256": "a" * 64}],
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
        resolve=lambda *args: CacheEntry(archive, day, 1, 12, True),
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
