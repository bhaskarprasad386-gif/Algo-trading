"""No-queue read-only offloads with cancellation-safe worker capacity.

A timeout detaches the caller, NOT the running system call. A stuck read
retains its slot until actual exit, preventing thread multiplication.
"""
from __future__ import annotations

import asyncio
from contextvars import copy_context
from functools import partial
from math import isfinite
from threading import Lock, Thread


class ReadExecutorBusy(RuntimeError):
    pass


class ReadExecutorTimeout(TimeoutError):
    pass


class BoundedReadExecutor:
    def __init__(self, name: str, capacity: int):
        if not name or type(capacity) is not int or not 1 <= capacity <= 16:
            raise ValueError("bounded executor requires name and capacity 1..16")
        self.name, self.capacity = name, capacity
        self._lock = Lock()
        self._active = self._peak = self._accepted = self._rejected = 0
        self._timeouts = self._cancelled = self._completed = self._failed = 0

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "capacity": self.capacity, "active": self._active, "peak": self._peak,
                "accepted": self._accepted, "rejected": self._rejected,
                "timeouts": self._timeouts, "cancelled_awaiters": self._cancelled,
                "completed": self._completed, "failed": self._failed,
            }

    async def run(self, function, *args, timeout: float, **kwargs):
        if type(timeout) not in (int, float) or not isfinite(timeout) or timeout <= 0:
            raise ValueError("positive finite read deadline required")
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        work = copy_context()
        call = partial(function, *args, **kwargs)
        with self._lock:
            if self._active >= self.capacity:
                self._rejected += 1
                raise ReadExecutorBusy(f"{self.name} capacity exhausted")
            self._active += 1
            self._accepted += 1
            self._peak = max(self._peak, self._active)

        def publish(value, error):
            if not future.done():
                if error is None:
                    future.set_result(value)
                else:
                    future.set_exception(error)

        def worker():
            value, error = None, None
            try:
                value = work.run(call)
            except BaseException as exc:
                error = exc
            finally:
                with self._lock:
                    self._active -= 1
                    self._completed += 1
                    self._failed += int(error is not None)
                try:
                    loop.call_soon_threadsafe(publish, value, error)
                except RuntimeError:
                    pass

        try:
            Thread(target=worker, daemon=True, name=f"read-{self.name}").start()
        except BaseException:
            with self._lock:
                self._active -= 1
                self._failed += 1
            raise
        try:
            # Do not confuse a worker-raised TimeoutError with an await deadline.
            done, _ = await asyncio.wait({future}, timeout=timeout)
            if not done:
                future.cancel()
                with self._lock:
                    self._timeouts += 1
                raise ReadExecutorTimeout(f"{self.name} read deadline exceeded")
            return future.result()
        except asyncio.CancelledError:
            future.cancel()
            with self._lock:
                self._cancelled += 1
            raise
