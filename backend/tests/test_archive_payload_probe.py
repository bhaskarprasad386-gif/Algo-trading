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

def test_large_valid_jsonl_first_line_within_reader_limit(tmp_path):
    import json
    from app.backtesting.archive_payload_probe import probe_payload
    path = tmp_path / "large.jsonl"
    path.write_text(json.dumps({"payload": "x" * (128 * 1024)}) + "\n")
    assert probe_payload(path).kind == "jsonl_candidate"


def test_truncated_first_line_not_treated_as_jsonl(tmp_path):
    from app.backtesting.archive_payload_probe import probe_payload
    path = tmp_path / "truncated.jsonl"
    path.write_bytes(b'{"payload":"' + b"x" * (1024 * 1024) + b'"}\n')
    assert probe_payload(path).kind == "unknown"


def test_probe_default_handles_large_jsonl_without_override(tmp_path):
    import json
    from app.backtesting.archive_payload_probe import probe_payload
    path = tmp_path / "large.jsonl"
    path.write_bytes((json.dumps({"payload": "x" * 131072}) + "\n").encode())
    assert probe_payload(path).kind == "jsonl_candidate"
