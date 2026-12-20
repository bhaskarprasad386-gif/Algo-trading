"""Fail-closed, read-only systemd backup guard for historical replay.

This module never starts, stops or changes a systemd unit. The operator must
configure the actual backup units observed on the VPS; guessing is unsafe.
"""
from __future__ import annotations

from dataclasses import dataclass
import re
import subprocess
from typing import Callable

_UNIT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.@-]{0,127}\.service\Z")


@dataclass(frozen=True)
class BackupGuardResult:
    safe: bool
    reason: str


class SystemdBackupIdleGuard:
    """Only allow replay if every configured backup service is inactive.

    Fail closed for absent configuration, unknown units, timeouts, errors,
    and unexpected systemctl output. Timers may remain enabled; only active
    service jobs block replay. Configure all relevant backup services.
    """

    def __init__(self, units: tuple[str, ...], *,
                 runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
                 timeout_seconds: int = 5):
        if not units or any(not isinstance(u, str) or not _UNIT.fullmatch(u) for u in units):
            raise ValueError("explicit valid backup .service units required")
        if len(set(units)) != len(units):
            raise ValueError("duplicate backup units")
        if type(timeout_seconds) is not int or timeout_seconds < 1:
            raise ValueError("invalid timeout")
        self.units = units
        self.runner = runner
        self.timeout_seconds = timeout_seconds

    def inspect(self) -> BackupGuardResult:
        for unit in self.units:
            try:
                proc = self.runner(
                    ["systemctl", "show", unit, "--all",
                     "--property=LoadState,ActiveState,SubState,Job"],
                    check=False, capture_output=True, text=True,
                    timeout=self.timeout_seconds)
            except (OSError, subprocess.TimeoutExpired):
                return BackupGuardResult(False, f"cannot inspect {unit}")
            if proc.returncode != 0:
                return BackupGuardResult(False, f"systemctl error for {unit}")
            fields = {}
            for line in proc.stdout.splitlines():
                if "=" not in line:
                    return BackupGuardResult(False, f"malformed status for {unit}")
                key, value = line.split("=", 1)
                if key in fields:
                    return BackupGuardResult(False, f"duplicate status for {unit}")
                fields[key] = value
            if set(fields) != {"LoadState", "ActiveState", "SubState", "Job"}:
                return BackupGuardResult(False, f"incomplete status for {unit}")
            if fields["LoadState"] != "loaded":
                return BackupGuardResult(False, f"unit not loaded: {unit}")
            if fields["ActiveState"] != "inactive" or fields["SubState"] != "dead":
                return BackupGuardResult(False, f"backup not idle: {unit}")
            if fields["Job"] not in {"", "0"}:
                return BackupGuardResult(False, f"backup job queued: {unit}")
        return BackupGuardResult(True, "all configured backup services idle")

    def __call__(self) -> bool:
        return self.inspect().safe

