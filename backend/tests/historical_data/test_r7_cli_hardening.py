"""R7 CLI validation: invalid requests must fail before disk or remote access."""
import sys
import pytest
from app.historical_data import operations as ops


@pytest.mark.parametrize("start,end,limit", [
    ("2026-12-18", "2026-12-16", "10"),
    ("2026-02-30", "2026-03-01", "10"),
    ("2026-12-16", "2026-13-01", "10"),
    ("2026-12-16T00:00:00", "2026-12-18", "10"),
    ("2026-12-16", "2026-12-18", "0"),
    ("2026-12-16", "2026-12-18", "-1"),
])
def test_invalid_cli_rejected_before_state_creation(
    tmp_path, monkeypatch, start, end, limit
):
    state = tmp_path / "should-not-exist"
    monkeypatch.setattr(sys, "argv", [
        "ops", "certify", "--state", str(state),
        "--backup-unit", "archive.service",
        "--start", start, "--end", end, "--limit", limit,
    ])
    with pytest.raises(SystemExit) as exc:
        ops.main()
    assert exc.value.code == 2
    assert not state.exists()
