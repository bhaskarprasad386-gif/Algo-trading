"""R6: offline fail-closed qualification of the historical operations entrypoint.

These tests never access the broker, Drive, systemd or Telegram.
"""
import json
import sys
from datetime import date
from types import SimpleNamespace

import pytest

from app.historical_data import operations as ops


@pytest.mark.parametrize(
    "summary,expected",
    [
        ({"READY": 1}, 0),
        ({"PARTIAL": 1}, 2),
        ({"UNAVAILABLE": 1}, 2),
        ({"REVIEW": 1}, 2),
        ({"missing": 1}, 2),
        ({"unassigned": 1}, 2),
        ({"error": "UNRECOGNIZED_ERROR"}, 1),
        ({"error": "RANGE_INTEGRITY_FAILURE"}, 1),
        ({"error": "DRIVE_TIMEOUT"}, 75),
        ({"pending": 1}, 2),
        ({"PENDING": 1}, 75),
        ({"error": "DOWNLOAD_LIMIT_EXCEEDED"}, 75),
    ],
)
def test_certification_exit_codes_fail_closed(
    tmp_path, monkeypatch, capsys, summary, expected
):
    monkeypatch.setattr(
        sys, "argv",
        ["ops", "certify", "--state", str(tmp_path),
         "--backup-unit", "archive.service",
         "--start", "2026-12-16", "--end", "2026-12-18",
         "--max-download-bytes", "0"],
    )
    monkeypatch.setattr(
        ops, "datetime",
        SimpleNamespace(now=lambda tz: SimpleNamespace(
            hour=5, date=lambda: date(2026, 12, 20))),
    )
    monkeypatch.setattr(ops, "SystemdBackupIdleGuard",
                        lambda units: lambda: True)
    monkeypatch.setattr(
        ops.shutil, "disk_usage",
        lambda path: SimpleNamespace(free=10**12),
    )
    monkeypatch.setattr(ops, "execute",
                        lambda args, guard: ({"synthetic": True}, summary))
    monkeypatch.delenv("HISTORY_OPS_ENABLED", raising=False)

    assert ops.main() == expected
    result = json.loads(capsys.readouterr().out)
    assert result["delivery"] == "DISABLED"
    assert result["summary"]["range"] == ["2026-12-16", "2026-12-18"]


def test_failed_backup_blocks_historical_work(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(
        sys, "argv",
        ["ops", "inventory", "--state", str(tmp_path),
         "--backup-unit", "archive.service",
         "--start", "2026-12-16", "--end", "2026-12-18"],
    )
    monkeypatch.setattr(
        ops, "datetime",
        SimpleNamespace(now=lambda tz: SimpleNamespace(
            hour=5, date=lambda: date(2026, 12, 20))),
    )
    monkeypatch.setattr(ops, "SystemdBackupIdleGuard",
                        lambda units: lambda: False)
    monkeypatch.setattr(ops, "backup_health",
                        lambda units: {"archive.service": "failed"})
    monkeypatch.setattr(
        ops, "execute",
        lambda *args: pytest.fail("historical I/O must not start"),
    )
    monkeypatch.delenv("HISTORY_OPS_ENABLED", raising=False)

    assert ops.main() == 2
    result = json.loads(capsys.readouterr().out)
    assert result["summary"]["error"] == "BACKUP_OR_TIME_GUARD"
    assert result["summary"]["failed_backup_units"] == ["archive.service"]


@pytest.mark.parametrize("action", ["inventory", "certify"])
def test_read_actions_allowed_after_eight_when_backups_idle(
    tmp_path, monkeypatch, capsys, action
):
    monkeypatch.setattr(
        sys, "argv",
        ["ops", action, "--state", str(tmp_path),
         "--backup-unit", "archive.service",
         "--start", "2026-12-16", "--end", "2026-12-18"],
    )
    monkeypatch.setattr(
        ops, "datetime",
        SimpleNamespace(now=lambda tz: SimpleNamespace(
            hour=16, date=lambda: date(2026, 12, 20))),
    )
    monkeypatch.setattr(ops, "SystemdBackupIdleGuard",
                        lambda units: lambda: True)
    monkeypatch.setattr(
        ops.shutil, "disk_usage",
        lambda path: SimpleNamespace(free=10**12),
    )
    monkeypatch.setattr(
        ops, "execute",
        lambda args, guard: ({"ok": True}, {"READY": 1}),
    )
    monkeypatch.delenv("HISTORY_OPS_ENABLED", raising=False)
    assert ops.main() == 0
    assert json.loads(capsys.readouterr().out)["report"]["ok"] is True


def test_publish_still_blocked_after_eight(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(
        sys, "argv",
        ["ops", "publish", "--state", str(tmp_path),
         "--backup-unit", "archive.service"],
    )
    monkeypatch.setattr(
        ops, "datetime",
        SimpleNamespace(now=lambda tz: SimpleNamespace(
            hour=16, date=lambda: date(2026, 12, 20))),
    )
    monkeypatch.setattr(ops, "SystemdBackupIdleGuard",
                        lambda units: lambda: True)
    monkeypatch.setattr(
        ops, "execute",
        lambda *args: pytest.fail("publish must not start after 08 IST"),
    )
    monkeypatch.delenv("HISTORY_OPS_ENABLED", raising=False)
    assert ops.main() == 75
    assert json.loads(capsys.readouterr().out)["summary"]["error"] == "BACKUP_OR_TIME_GUARD"
