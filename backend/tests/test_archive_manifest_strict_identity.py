"""Reject ambiguous archive manifest identities before reading any parts."""
import json

import pytest

from app.backtesting.archive_integrity import ArchiveIntegrityError, parse_manifest


def manifest(**overrides):
    raw = {
        "version": 1,
        "session": "2026-12-18",
        "parts": [{
            "name": "events.jsonl",
            "bytes": 12,
            "sha256": "a" * 64,
        }],
    }
    raw.update(overrides)
    return json.dumps(raw).encode()


@pytest.mark.parametrize("version", [True, False, 1.0, "1", None, 2])
def test_manifest_rejects_noninteger_or_unsupported_versions(version):
    with pytest.raises(ArchiveIntegrityError):
        parse_manifest(manifest(version=version))


@pytest.mark.parametrize("session", [
    "2026-2-18", "2026-12-1", "2026-02-30", "2026-13-18",
])
def test_manifest_rejects_invalid_or_noncanonical_sessions(session):
    with pytest.raises(ArchiveIntegrityError):
        parse_manifest(manifest(session=session))


def test_canonical_manifest_still_accepted():
    result = parse_manifest(manifest())
    assert result.session == "2026-12-18"
    assert result.total_bytes == 12
