"""Unit tests for the read-only backup-idle guard."""
import subprocess
import pytest

from app.backtesting.systemd_backup_guard import SystemdBackupIdleGuard


def guard_with(stdout, *, returncode=0):
    calls = []
    def runner(cmd, **kwargs):
        calls.append(cmd)
        return subprocess.CompletedProcess(cmd, returncode, stdout=stdout, stderr="")
    return SystemdBackupIdleGuard(("algo-backup.service",), runner=runner), calls


def test_idle_allows_replay():
    guard, calls = guard_with("LoadState=loaded\nActiveState=inactive\nSubState=dead\nJob=0\n")
    assert guard() is True
    assert calls[0][:2] == ["systemctl", "show"]


@pytest.mark.parametrize("status", [
    "LoadState=loaded\nActiveState=active\nSubState=running\nJob=0\n",
    "LoadState=loaded\nActiveState=activating\nSubState=start\nJob=0\n",
    "LoadState=loaded\nActiveState=inactive\nSubState=dead\nJob=42\n",
    "LoadState=not-found\nActiveState=inactive\nSubState=dead\nJob=0\n",
    "LoadState=loaded\nActiveState=inactive\nSubState=dead\n",
    "garbled",
])
def test_uncertain_or_busy_blocks(status):
    guard, _ = guard_with(status)
    assert guard() is False


def test_command_failure_blocks():
    guard, _ = guard_with("", returncode=1)
    assert guard() is False


def test_missing_units_rejected():
    with pytest.raises(ValueError):
        SystemdBackupIdleGuard(())


def test_multiple_services_all_must_be_idle():
    outputs = iter([
        "LoadState=loaded\nActiveState=inactive\nSubState=dead\nJob=0\n",
        "LoadState=loaded\nActiveState=active\nSubState=running\nJob=0\n",
    ])
    def runner(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 0, stdout=next(outputs), stderr="")
    guard = SystemdBackupIdleGuard(("backup-one.service", "backup-two.service"), runner=runner)
    assert guard() is False
