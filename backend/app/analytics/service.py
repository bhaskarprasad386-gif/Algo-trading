"""Dedicated Unix-socket analytics service prototype.

Run this module as a separate, unprivileged systemd service. It accepts
versioned one-way IPC packets, admits them to a bounded in-process queue, and
executes one configured pure-Python handler thread. It is intentionally not
connected to Shared Runner, IV runtime, scanner state, or any database.
"""
from __future__ import annotations

import importlib
import logging
import math
import os
import signal
import threading
import time
from typing import Any, Callable

from app.analytics.unix_ipc import BoundedUnixAnalyticsIngress, UnixAnalyticsServer

LOGGER = logging.getLogger("analytics.service")


def _required_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"{name} must be configured")
    return value


def _int_env(name: str, default: str, *, minimum: int = 1, base: int = 10) -> int:
    raw = os.environ.get(name, default).strip()
    try:
        value = int(raw, base)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}")
    return value


def resolve_handler(spec: str) -> Callable[[dict[str, Any]], Any]:
    module_name, separator, attribute = spec.rpartition(":")
    if not separator or not module_name or not attribute:
        raise ValueError("ANALYTICS_HANDLER must use 'module:callable' syntax")
    handler = getattr(importlib.import_module(module_name), attribute)
    if not callable(handler):
        raise TypeError("configured analytics handler is not callable")
    return handler


class AnalyticsUnixService:
    """Bounded one-way ingress and one isolated-service worker thread."""

    def __init__(
        self,
        server: UnixAnalyticsServer,
        handler: Callable[[dict[str, Any]], Any],
        *,
        queue_capacity: int = 256,
        shutdown_timeout_seconds: float = 10.0,
    ) -> None:
        if not callable(handler):
            raise TypeError("handler must be callable")
        if isinstance(queue_capacity, bool) or not isinstance(queue_capacity, int) or queue_capacity < 1:
            raise ValueError("queue_capacity must be a positive integer")
        if (
            isinstance(shutdown_timeout_seconds, bool)
            or not isinstance(shutdown_timeout_seconds, (int, float))
            or not math.isfinite(shutdown_timeout_seconds)
            or shutdown_timeout_seconds <= 0
        ):
            raise ValueError("shutdown_timeout_seconds must be finite and positive")
        self.server = server
        self.handler = handler
        self.ingress = BoundedUnixAnalyticsIngress(server, queue_capacity=queue_capacity)
        self.shutdown_timeout_seconds = float(shutdown_timeout_seconds)
        self._processed = 0
        self._handler_failures = 0
        self._handler_duration_ns_total = 0
        self._handler_duration_ns_max = 0
        self._stats_lock = threading.Lock()

    def snapshot(self) -> dict[str, int]:
        with self._stats_lock:
            worker = {
                "processed": self._processed,
                "handler_failures": self._handler_failures,
                "handler_duration_ns_total": self._handler_duration_ns_total,
                "handler_duration_ns_max": self._handler_duration_ns_max,
            }
        return {**self.ingress.snapshot(), **worker}

    def _run_worker(self, stop_event: threading.Event) -> None:
        while not stop_event.is_set() or self.ingress.snapshot()["queue_depth"] > 0:
            message = self.ingress.get_nowait()
            if message is None:
                stop_event.wait(0.01)
                continue
            started_ns = time.perf_counter_ns()
            failed = False
            try:
                # Handler output is deliberately not returned to the producer or
                # persisted. This milestone validates isolated execution only.
                self.handler(message["payload"])
            except BaseException as exc:
                failed = True
                LOGGER.error("analytics handler failed: %s", type(exc).__name__)
            finally:
                elapsed_ns = max(0, time.perf_counter_ns() - started_ns)
                with self._stats_lock:
                    self._handler_duration_ns_total += elapsed_ns
                    self._handler_duration_ns_max = max(
                        self._handler_duration_ns_max, elapsed_ns
                    )
                    if failed:
                        self._handler_failures += 1
                    else:
                        self._processed += 1

    def serve(self, stop_event: threading.Event) -> bool:
        """Serve until SIGTERM/stop; return False if graceful drain times out."""
        self.server.open()
        worker = threading.Thread(
            target=self._run_worker,
            args=(stop_event,),
            name="analytics-handler",
            daemon=True,
        )
        worker.start()
        LOGGER.info("analytics Unix service started")
        try:
            while not stop_event.is_set():
                message = self.server.receive_one(timeout_seconds=0.05)
                if message is None:
                    continue
                outcome = self.ingress.admit_message(message)
                if outcome == "rejected_full":
                    LOGGER.warning("analytics ingress queue full; packet rejected")
                elif outcome != "admitted":
                    LOGGER.warning("analytics ingress rejected malformed packet")
        finally:
            self.server.close()
            stop_event.set()
            worker.join(timeout=self.shutdown_timeout_seconds)
        drained = not worker.is_alive()
        if not drained:
            LOGGER.error("analytics worker did not drain before shutdown deadline")
        LOGGER.info("analytics Unix service stopped: %s", self.snapshot())
        return drained


def build_service_from_environment() -> AnalyticsUnixService:
    socket_path = _required_env("ANALYTICS_SOCKET_PATH")
    handler = resolve_handler(_required_env("ANALYTICS_HANDLER"))
    allowed_uid_raw = _required_env("ANALYTICS_ALLOWED_CLIENT_UID")
    try:
        allowed_uid = int(allowed_uid_raw, 10)
    except ValueError as exc:
        raise ValueError("ANALYTICS_ALLOWED_CLIENT_UID must be a non-negative integer") from exc
    if allowed_uid < 0:
        raise ValueError("ANALYTICS_ALLOWED_CLIENT_UID must be a non-negative integer")
    max_message_bytes = _int_env("ANALYTICS_MAX_MESSAGE_BYTES", "262144", minimum=128)
    queue_capacity = _int_env("ANALYTICS_QUEUE_CAPACITY", "256", minimum=1)
    socket_mode = _int_env("ANALYTICS_SOCKET_MODE", "660", minimum=0, base=8)
    shutdown_timeout = float(os.environ.get("ANALYTICS_SHUTDOWN_TIMEOUT_SECONDS", "10"))
    if not math.isfinite(shutdown_timeout) or shutdown_timeout <= 0:
        raise ValueError("ANALYTICS_SHUTDOWN_TIMEOUT_SECONDS must be finite and positive")
    server = UnixAnalyticsServer(
        socket_path,
        allowed_client_uid=allowed_uid,
        max_message_bytes=max_message_bytes,
        socket_mode=socket_mode,
    )
    return AnalyticsUnixService(
        server,
        handler,
        queue_capacity=queue_capacity,
        shutdown_timeout_seconds=shutdown_timeout,
    )


def main() -> int:
    logging.basicConfig(
        level=os.environ.get("ANALYTICS_LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    try:
        service = build_service_from_environment()
    except Exception as exc:
        LOGGER.error("analytics service configuration failed: %s", exc)
        return 2

    stop_event = threading.Event()

    def request_stop(_signum: int, _frame: Any) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    return 0 if service.serve(stop_event) else 1


if __name__ == "__main__":
    raise SystemExit(main())
