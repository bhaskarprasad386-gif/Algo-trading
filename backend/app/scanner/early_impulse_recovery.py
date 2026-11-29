"""Cancellation-safe execution for Early Impulse's local recovery worker."""
from __future__ import annotations

import asyncio
from typing import Any


async def run_recovery_attempt(adapter: Any) -> Any:
    """Wait for a started recovery thread to finish before propagating cancellation.

    Cancelling an asyncio task awaiting to_thread() does not stop its worker
    thread. Shield the worker and join it on cancellation so application
    shutdown cannot race adapter.stop()/local-feed.close() against a late
    consumer start.
    """
    worker = asyncio.create_task(asyncio.to_thread(adapter.recover, 1))
    try:
        return await asyncio.shield(worker)
    except asyncio.CancelledError:
        # The worker is bounded to one local lifecycle attempt and performs no
        # broker/network I/O. Do not let shutdown proceed until it has exited.
        try:
            await worker
        except Exception:
            # Preserve cancellation as the supervisor's terminal outcome;
            # its normal exception path is no longer running during shutdown.
            pass
        raise
