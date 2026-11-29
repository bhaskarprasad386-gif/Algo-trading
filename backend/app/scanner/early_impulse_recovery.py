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
        # A second cancel request must not abandon the worker either. Shield it
        # repeatedly until its bounded lifecycle attempt has actually exited.
        while not worker.done():
            try:
                await asyncio.shield(worker)
            except asyncio.CancelledError:
                continue
        try:
            worker.result()
        except Exception:
            # Preserve cancellation as the supervisor's terminal outcome;
            # its normal exception path is no longer running during shutdown.
            pass
        raise



async def run_universe_reconcile(adapter: Any) -> Any:
    """Join supervised contract-rollover reconciliation on cancellation."""
    worker = asyncio.create_task(asyncio.to_thread(adapter.reconcile_active_universe))
    try:
        return await asyncio.shield(worker)
    except asyncio.CancelledError:
        while not worker.done():
            try:
                await asyncio.shield(worker)
            except asyncio.CancelledError:
                continue
        try:
            worker.result()
        except Exception:
            pass
        raise
