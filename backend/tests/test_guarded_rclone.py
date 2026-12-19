"""Subprocess cancellation regression tests without invoking rclone."""
import subprocess

import pytest

from app.backtesting import guarded_rclone


class FakeProcess:
    pid = 12345
    def __init__(self):
        self.alive = True
    def poll(self):
        return None if self.alive else 0
    def wait(self, timeout=None):
        self.alive = False
        return 0


def test_active_backup_cancels_running_transfer(monkeypatch):
    proc = FakeProcess()
    signals = []
    checks = iter([True, False])
    monkeypatch.setattr(guarded_rclone.subprocess, "Popen", lambda *a, **kw: proc)
    monkeypatch.setattr(guarded_rclone.os, "killpg", lambda pid, sig: signals.append((pid, sig)))
    with pytest.raises(guarded_rclone.TransferDeferred):
        guarded_rclone.guarded_copyto("gdrive:archive/day/part", "/tmp/stage/part",
                                      guard=lambda: next(checks))
    assert signals and signals[0][0] == proc.pid


def test_backup_busy_before_start_never_spawns(monkeypatch):
    monkeypatch.setattr(guarded_rclone.subprocess, "Popen",
                        lambda *a, **kw: pytest.fail("must not spawn"))
    with pytest.raises(guarded_rclone.TransferDeferred):
        guarded_rclone.guarded_copyto("remote:file", "/tmp/part", guard=lambda: False)


def test_nonzero_transfer_fails(monkeypatch):
    class Failed:
        def poll(self):
            return 23
    monkeypatch.setattr(guarded_rclone.subprocess, "Popen", lambda *a, **kw: Failed())
    with pytest.raises(guarded_rclone.TransferFailed):
        guarded_rclone.guarded_copyto("remote:file", "/tmp/part", guard=lambda: True)
