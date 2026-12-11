"""Run blocking network work without tying shutdown to asyncio's default executor.

Requests cannot be force-cancelled safely once a socket read is in progress.
A dedicated daemon thread lets the ASGI event loop cancel its await immediately;
the worker is data-fetch-only and is terminated by process exit if its socket
never returns. Direct callers must not create feeds, runners, or mutate runtime state
inside the worker function. Lifecycle mutation must use run_owned_blocking,
which retains ownership until completion.
"""
from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable
from contextvars import copy_context
from typing import Any, TypeVar

T = TypeVar("T")


async def run_blocking_daemon(
    function: Callable[..., T],
    *args: Any,
    thread_name: str = "blocking-network-fetch",
) -> T:
    """Run a blocking data operation in a daemon thread and await its result.

    Cancelling the coroutine does not pretend to cancel the underlying HTTP
    request; it only detaches the awaiter. The daemon worker cannot hold up
    asyncio's default-executor shutdown or the process shutdown.
    """
    loop = asyncio.get_running_loop()
    context = copy_context()
    result_future: asyncio.Future[T] = loop.create_future()

    def publish_result(value: T) -> None:
        if not result_future.done():
            result_future.set_result(value)

    def publish_error(error: BaseException) -> None:
        if not result_future.done():
            result_future.set_exception(error)

    def worker() -> None:
        try:
            value = context.run(function, *args)
        except BaseException as error:
            try:
                loop.call_soon_threadsafe(publish_error, error)
            except RuntimeError:
                # The event loop has already closed during process shutdown.
                pass
        else:
            try:
                loop.call_soon_threadsafe(publish_result, value)
            except RuntimeError:
                pass

    thread = threading.Thread(target=worker, name=thread_name, daemon=True)
    thread.start()
    return await result_future


async def run_owned_blocking(function, *args, thread_name: str = "owned-runtime-operation"):
    """Independent offload for serialized lifecycle mutation.

    The caller owns a single operation and must await it through cancellation.
    No API pool or default asyncio executor is involved. Even repeated
    cancellation cannot detach a mutating thread from its owner. A process
    stop remains the ultimate fence for a truly unreturning operation.
    """
    operation = asyncio.create_task(run_blocking_daemon(function, *args, thread_name=thread_name))
    cancelled = False
    while True:
        try:
            value = await asyncio.shield(operation)
        except asyncio.CancelledError:
            if operation.cancelled():
                raise
            cancelled = True
            continue
        except BaseException:
            if cancelled:
                raise asyncio.CancelledError
            raise
        if cancelled:
            raise asyncio.CancelledError
        return value
