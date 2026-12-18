import pytest

from app.backtesting.archive_payload_probe import (
    PayloadProbeError, probe_payload, require_declared_source,
)


def test_sqlite_header_requires_explicit_source(tmp_path):
    file = tmp_path / "misleading.jsonl"
    file.write_bytes(b"SQLite format 3\x00" + b"0" * 100)
    result = probe_payload(file)
    assert result.kind == "sqlite"
    assert result.verified is False
    require_declared_source(result, "positioning_sqlite_journal")
    with pytest.raises(PayloadProbeError):
        require_declared_source(result, "vptx_accepted_mailbox")


def test_jsonl_candidate_not_verified(tmp_path):
    file = tmp_path / "payload.sqlite"
    file.write_text('{"event": "tick"}\n')
    result = probe_payload(file)
    assert result.kind == "jsonl_candidate"
    assert not result.verified
    require_declared_source(result, "vptx_accepted_mailbox")


def test_symlink_rejected(tmp_path):
    original = tmp_path / "original"
    original.write_text('{"x":1}\n')
    link = tmp_path / "link"
    link.symlink_to(original)
    with pytest.raises(PayloadProbeError):
        probe_payload(link)


def test_unknown_rejected(tmp_path):
    file = tmp_path / "unknown"
    file.write_bytes(b"not an archive")
    with pytest.raises(PayloadProbeError):
        require_declared_source(probe_payload(file), "positioning_sqlite_journal")
