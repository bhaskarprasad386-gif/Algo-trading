"""Best-effort producer adapter for the isolated analytics Unix ingress.

This adapter is intentionally opt-in and is not wired to Shared Runner or the
IV scanner. A caller must explicitly own and invoke it. All failures are
converted to a rejected analytics submission and never propagated to the
market-data producer.
"""
from __future__ import annotations

from typing import Any

from app.analytics.unix_ipc import UnixAnalyticsClient


class BestEffortAnalyticsProducer:
    """One-way, no-retry producer facade with failure-isolated accounting."""

    def __init__(self, client: UnixAnalyticsClient) -> None:
        if not isinstance(client, UnixAnalyticsClient):
            raise TypeError("client must be a UnixAnalyticsClient")
        self._client = client
        self._submitted = 0
        self._rejected = 0
        self._errors = 0

    def submit(self, payload: dict[str, Any]) -> bool:
        """Attempt one bounded IPC submission; never wait for worker/results."""
        try:
            job_id = self._client.submit(payload)
        except Exception:
            self._errors += 1
            self._rejected += 1
            return False
        if job_id is None:
            self._rejected += 1
            return False
        self._submitted += 1
        return True

    def snapshot(self) -> dict[str, int]:
        # Monotonic counters only; no locks, callbacks, I/O or DB access.
        return {
            "submitted": self._submitted,
            "rejected": self._rejected,
            "errors": self._errors,
        }
