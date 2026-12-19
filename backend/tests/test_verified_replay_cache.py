"""Replay cache must never publish corrupt, incomplete or interrupted data."""
import hashlib
import io
import json

import pytest

from app.backtesting.archive_integrity import ArchiveIntegrityError
from app.backtesting.verified_replay_cache import CacheBusy, CacheDeferred, VerifiedReplayCache


def write_valid(stage, data=b"ticks", session="2026-12-16"):
    (stage / "000001.gz").write_bytes(data)
    (stage / "manifest.json").write_text(json.dumps({
        "version": 1, "session": session, "parts": [{
            "name": "000001.gz", "bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest()
        }]
    }))


def test_cache_lock_symlink_is_rejected_without_touching_target(tmp_path):
    cache_root = tmp_path / "cache"
    cache_root.mkdir()
    outside = tmp_path / "outside-lock-target"
    outside.write_bytes(b"do-not-modify")
    (cache_root / ".replay.lock").symlink_to(outside)

    cache = VerifiedReplayCache(cache_root, min_free_bytes=0)
    with pytest.raises(ArchiveIntegrityError, match="lock file"):
        cache.resolve("day", "2026-12-16", write_valid)
    assert outside.read_bytes() == b"do-not-modify"


def test_cache_hit_skips_download(tmp_path):
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    calls = []
    def fetch(stage):
        calls.append(1)
        write_valid(stage)
    first = cache.resolve("NIFTY-2026-12-16", "2026-12-16", fetch)
    second = cache.resolve("NIFTY-2026-12-16", "2026-12-16", fetch)
    assert first.cache_hit is False
    assert second.cache_hit is True
    assert len(calls) == 1


def test_corrupt_download_never_published(tmp_path):
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    def fetch(stage):
        write_valid(stage)
        (stage / "000001.gz").write_bytes(b"wrong")
    with pytest.raises(ArchiveIntegrityError):
        cache.resolve("day", "2026-12-16", fetch)
    assert not (tmp_path / "day").exists()


def test_backup_guard_defers_without_fetch(tmp_path):
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    called = []
    with pytest.raises(CacheDeferred):
        cache.resolve("day", "2026-12-16",
                      lambda stage: called.append(1), guard=lambda: False)
    assert not called
    assert not (tmp_path / "day").exists()


def test_fetch_exception_cleans_staging(tmp_path):
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    def fail(stage):
        (stage / "000001.gz").write_bytes(b"partial")
        raise ConnectionError("Drive transfer failed")
    with pytest.raises(ConnectionError):
        cache.resolve("day", "2026-12-16", fail)
    assert not (tmp_path / "day").exists()
    assert not list(tmp_path.glob(".replay-staging-*"))


def test_wrong_session_rejected(tmp_path):
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    with pytest.raises(ArchiveIntegrityError):
        cache.resolve("day", "2026-12-17",
                      lambda stage: write_valid(stage, session="2026-12-16"))


def test_existing_corruption_is_not_silently_refetched(tmp_path):
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    cache.resolve("day", "2026-12-16", write_valid)
    (tmp_path / "day" / "000001.gz").write_bytes(b"bad")
    called = []
    with pytest.raises(ArchiveIntegrityError):
        cache.resolve("day", "2026-12-16", lambda stage: called.append(1))
    assert not called


def test_invalid_cache_key(tmp_path):
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    with pytest.raises(ValueError):
        cache.resolve("../other", "2026-12-16", write_valid)

def test_cache_rejects_oversized_manifest_before_reading_parts(tmp_path):
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)

    def fetch(stage):
        (stage / "000001.gz").write_bytes(b"ticks")
        (stage / "manifest.json").write_bytes(b" " * (1024 * 1024 + 1))

    with pytest.raises(ArchiveIntegrityError, match="manifest too large"):
        cache.resolve("oversized", "2026-12-16", fetch)
    assert not (tmp_path / "oversized").exists()


def test_cache_rejects_symlinked_manifest_on_cache_hit(tmp_path):
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    cache.resolve("linked", "2026-12-16", write_valid)
    entry = tmp_path / "linked"
    manifest = entry / "manifest.json"
    original = tmp_path / "original-manifest.json"
    manifest.rename(original)
    manifest.symlink_to(original)

    with pytest.raises(ArchiveIntegrityError, match="cannot safely open cache manifest"):
        cache.resolve("linked", "2026-12-16", write_valid)

def test_cache_rejects_unlisted_file_before_publish(tmp_path):
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)

    def fetch(stage):
        write_valid(stage)
        (stage / "unlisted.csv").write_text("not in manifest")

    with pytest.raises(ArchiveIntegrityError, match="inventory mismatch"):
        cache.resolve("extra-stage-file", "2026-12-16", fetch)
    assert not (tmp_path / "extra-stage-file").exists()


def test_cache_hit_rejects_unlisted_file(tmp_path):
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    cache.resolve("extra-cache-file", "2026-12-16", write_valid)
    (tmp_path / "extra-cache-file" / "unlisted.csv").write_text("unexpected")

    with pytest.raises(ArchiveIntegrityError, match="inventory mismatch"):
        cache.resolve("extra-cache-file", "2026-12-16", write_valid)




def test_cache_rejects_session_directory_replacement_during_verification(tmp_path, monkeypatch):
    from app.backtesting import verified_replay_cache as cache_module

    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    stage_ref = {}
    original_verify = cache_module.verify_parts_fd

    def replace_path_while_fd_remains_open(root_fd, manifest, **kwargs):
        stage = stage_ref["path"]
        moved = stage.with_name(stage.name + "-original")
        stage.rename(moved)
        stage.mkdir()
        # The fd still references the original directory. Verification must
        # stay bound to it, then reject that its published pathname was swapped.
        original_verify(root_fd, manifest, **kwargs)

    monkeypatch.setattr(cache_module, "verify_parts_fd", replace_path_while_fd_remains_open)

    def fetch(stage):
        stage_ref["path"] = stage
        write_valid(stage)

    with pytest.raises(ArchiveIntegrityError, match="directory identity changed"):
        cache.resolve("directory-swap", "2026-12-16", fetch)
    assert not (tmp_path / "directory-swap").exists()


def test_open_verified_session_pins_directory_and_holds_verified_handoff(tmp_path):
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    cache.resolve("pinned", "2026-12-16", write_valid)
    original = tmp_path / "pinned"

    with cache.open_verified_session("pinned", "2026-12-16") as verified:
        moved = tmp_path / "pinned-original"
        original.rename(moved)
        original.mkdir()
        (original / "000001.gz").write_bytes(b"replacement")
        # The open descriptor remains bound to the verified original directory.
        assert verified.read_part("000001.gz", max_bytes=16) == b"ticks"


def test_open_verified_session_enforces_read_limit_and_rechecks_mutation(tmp_path):
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    cache.resolve("bounded", "2026-12-16", write_valid)

    with cache.open_verified_session("bounded", "2026-12-16") as verified:
        with pytest.raises(ArchiveIntegrityError, match="caller byte limit"):
            verified.read_part("000001.gz", max_bytes=2)
        part = tmp_path / "bounded" / "000001.gz"
        part.write_bytes(b"other")
        with pytest.raises(ArchiveIntegrityError):
            verified.read_part("000001.gz", max_bytes=16)


def test_open_verified_session_rejects_missing_cache_entry(tmp_path):
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    with pytest.raises(ArchiveIntegrityError, match="real directory"):
        with cache.open_verified_session("missing", "2026-12-16"):
            pass


def test_open_verified_session_rejects_unlisted_file(tmp_path):
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    cache.resolve("listed-only", "2026-12-16", write_valid)
    with cache.open_verified_session("listed-only", "2026-12-16") as verified:
        with pytest.raises(ArchiveIntegrityError, match="not listed"):
            verified.read_part("../outside", max_bytes=100)


def test_pinned_streaming_uses_bounded_chunks_and_keeps_directory_binding(tmp_path):
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    payload = b"0123456789abcdef"

    def fetch(stage):
        (stage / "ticks.bin").write_bytes(payload)
        (stage / "manifest.json").write_text(json.dumps({
            "version": 1, "session": "2026-12-16", "parts": [{
                "name": "ticks.bin", "bytes": len(payload),
                "sha256": hashlib.sha256(payload).hexdigest(),
            }],
        }))

    cache.resolve("stream-pinned", "2026-12-16", fetch)
    destination = io.BytesIO()
    with cache.open_verified_session("stream-pinned", "2026-12-16") as verified:
        assert verified.stream_part_to(
            "ticks.bin", destination=destination, max_bytes=32, chunk_bytes=3
        ) == len(payload)
        with pytest.raises(CacheBusy):
            cache.resolve("unrelated", "2026-12-16", fetch)
    assert destination.getvalue() == payload


def test_pinned_resume_rejects_prefix_mismatch_without_overwriting_prefix(tmp_path):
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    payload = b"0123456789abcdef"

    def fetch(stage):
        (stage / "ticks.bin").write_bytes(payload)
        (stage / "manifest.json").write_text(json.dumps({
            "version": 1, "session": "2026-12-16", "parts": [{
                "name": "ticks.bin", "bytes": len(payload),
                "sha256": hashlib.sha256(payload).hexdigest(),
            }],
        }))

    cache.resolve("resume-pinned", "2026-12-16", fetch)
    destination = io.BytesIO(b"wrong-prefix")
    with cache.open_verified_session("resume-pinned", "2026-12-16") as verified:
        with pytest.raises(ValueError, match="does not match"):
            verified.resume_part_to(
                "ticks.bin", destination=destination, max_bytes=32, chunk_bytes=2
            )
    assert destination.getvalue() == b"wrong-prefix"
