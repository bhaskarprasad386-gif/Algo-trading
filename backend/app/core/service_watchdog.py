"""Minimal sd_notify client for opt-in external consumer processes.

No background heartbeat thread. The consumer calls pulse only after a full
iteration (read/materialize/checkpoint or controlled retry) returns. A hang
therefore stops notifications to the independent systemd watchdog.
"""
from __future__ import annotations

import os
import socket
from time import monotonic


class ServiceWatchdog:
    def __init__(self, environ=None):
        env = os.environ if environ is None else environ
        address = env.get("NOTIFY_SOCKET", "")
        self._address = None
        self._interval = None
        self._next_pulse = 0.
        if address.startswith("@") and len(address) > 1:
            self._address = "\0" + address[1:]
        elif address.startswith("/"):
            self._address = address
        try:
            usec = int(env.get("WATCHDOG_USEC", "0"))
            target = int(env.get("WATCHDOG_PID", str(os.getpid())))
            if target == os.getpid() and 1_000_000 <= usec <= 3_600_000_000:
                self._interval = usec / 3_000_000.
        except (ValueError, OverflowError):
            pass

    def _notify(self, message):
        if self._address is None:
            return False
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM | socket.SOCK_NONBLOCK) as client:
                client.sendto(message, self._address)
            return True
        except (OSError, ValueError):
            return False

    def ready(self) -> bool:
        return self._notify(b"READY=1")

    def pulse(self) -> bool:
        if self._interval is None or monotonic() < self._next_pulse:
            return False
        sent = self._notify(b"WATCHDOG=1")
        if sent:
            self._next_pulse = monotonic() + self._interval
        return sent

    def stopping(self) -> None:
        self._notify(b"STOPPING=1")
