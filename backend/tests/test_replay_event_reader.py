"""Offline event interchange format tests."""
import json
import pytest

from app.backtesting.replay_event_reader import ReplayFormatError, read_replay_events


def row(session, ns, instrument="NIFTY"):
    return {"session": session, "timestamp_ns": ns,
            "instrument": instrument, "payload": {"price": 100}}


def write(tmp_path, rows):
    path = tmp_path / "events.jsonl"
    path.write_text("".join(json.dumps(r) + "\n" for r in rows))
    return path


def test_multiple_days_ordered(tmp_path):
    path = write(tmp_path, [row("2026-12-16", 10), row("2026-12-17", 1)])
    result = list(read_replay_events(path))
    assert len(result) == 2
    assert result[-1].session == "2026-12-17"


def test_out_of_order_rejected(tmp_path):
    path = write(tmp_path, [row("2026-12-17", 2), row("2026-12-17", 1)])
    with pytest.raises(ReplayFormatError, match="out-of-order"):
        list(read_replay_events(path))


def test_event_limit_enforced(tmp_path):
    path = write(tmp_path, [row("2026-12-16", 1), row("2026-12-16", 2)])
    with pytest.raises(ReplayFormatError, match="limit"):
        list(read_replay_events(path, max_events=1))


def test_invalid_schema_rejected(tmp_path):
    path = write(tmp_path, [{"session": "2026-12-16"}])
    with pytest.raises(ReplayFormatError, match="schema"):
        list(read_replay_events(path))


def test_symlink_rejected(tmp_path):
    path = write(tmp_path, [row("2026-12-16", 1)])
    link = tmp_path / "link"
    link.symlink_to(path)
    with pytest.raises(ReplayFormatError, match="unsafe"):
        list(read_replay_events(link))
