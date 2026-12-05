"""Dedicated Unix-socket analytics service backed by a supervised child process.

The service is the sole production ingress/security boundary. The supervisor's
bounded process queue is the sole application admission queue; no handler thread
or second in-process work queue is used. This module is intentionally not wired
to Shared Runner, IV runtime, scanner state, or a database.
"""
from __future__ import annotations

import logging
import math
import os
import signal
import threading
import time
from typing import Any

from app.analytics.isolated_process_supervisor import (
    AnalyticsProcessBudget,
    IsolatedAnalyticsProcessSupervisor,
    _prepare_cgroup_v2_delegation,
)
from app.analytics.unix_ipc import UnixAnalyticsServer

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


class AnalyticsUnixService:
    """One-way AF_UNIX ingress feeding one bounded supervised worker queue."""

    def __init__(
        self,
        server: UnixAnalyticsServer,
        supervisor: IsolatedAnalyticsProcessSupervisor,
        *,
        shutdown_timeout_seconds: float = 10.0,
        recovery_poll_seconds: float = 0.1,
    ) -> None:
        if not isinstance(supervisor, IsolatedAnalyticsProcessSupervisor):
            raise TypeError("supervisor must be an IsolatedAnalyticsProcessSupervisor")
        for name, value in (
            ("shutdown_timeout_seconds", shutdown_timeout_seconds),
            ("recovery_poll_seconds", recovery_poll_seconds),
        ):
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
                or value <= 0
            ):
                raise ValueError(f"{name} must be finite and positive")
        self.server = server
        self.supervisor = supervisor
        self.shutdown_timeout_seconds = float(shutdown_timeout_seconds)
        self.recovery_poll_seconds = float(recovery_poll_seconds)
        self._received = 0
        self._admitted = 0
        self._rejected = 0
        self._results_ok = 0
        self._results_failed = 0
        self._results_unknown = 0
        self._recovery_errors = 0
        self._admission_errors = 0
        self._result_protocol_errors = 0
        self._result_poll_errors = 0
        self._stats_lock = threading.Lock()

    def snapshot(self) -> dict[str, Any]:
        with self._stats_lock:
            stats = {
                "received": self._received,
                "admitted": self._admitted,
                "rejected": self._rejected,
                "results_ok": self._results_ok,
                "results_failed": self._results_failed,
                "results_unknown": self._results_unknown,
                "recovery_errors": self._recovery_errors,
                "admission_errors": self._admission_errors,
                "result_protocol_errors": self._result_protocol_errors,
                "result_poll_errors": self._result_poll_errors,
            }
        return {**stats, "supervisor": self.supervisor.snapshot()}

    def _drain_results(self) -> None:
        try:
            results = self.supervisor.poll_results(limit=256)
        except Exception as exc:
            # Result IPC is part of the isolated analytics boundary. A broken
            # result channel must not terminate the ingress loop or propagate
            # into any producer-facing path; recovery remains supervisor-owned.
            with self._stats_lock:
                self._result_poll_errors += 1
            LOGGER.error(
                "analytics result polling failed; ingress remains available: %s",
                type(exc).__name__,
            )
            return
        if not results:
            return
        if not isinstance(results, (list, tuple)):
            with self._stats_lock:
                self._result_protocol_errors += 1
            LOGGER.error("analytics result polling returned a non-sequence envelope")
            return
        with self._stats_lock:
            for result in results:
                if not isinstance(result, dict):
                    self._result_protocol_errors += 1
                    continue
                if result.get("accepted_job") is False:
                    # A foreign/malformed worker envelope is a protocol fault,
                    # not a terminal outcome for any job admitted by this
                    # service. Keep it out of accepted-job result accounting.
                    self._result_protocol_errors += 1
                    continue
                if result.get("ok") is True:
                    self._results_ok += 1
                else:
                    self._results_failed += 1
                    if result.get("outcome") == "unknown":
                        self._results_unknown += 1

    def serve(self, stop_event: threading.Event) -> bool:
        """Serve until stop; worker failures are contained/recovered in isolation."""
        if self.supervisor.cgroup_path:
            _prepare_cgroup_v2_delegation(self.supervisor.cgroup_path)
        elif self.supervisor.require_cgroup:
            raise RuntimeError("analytics cgroup-v2 isolation is required but no worker cgroup is configured")
        if not self.supervisor.start():
            raise RuntimeError("analytics supervisor is disabled or could not start")
        try:
            self.server.open()
        except Exception:
            self.supervisor.stop(timeout=self.shutdown_timeout_seconds)
            raise
        LOGGER.info("analytics Unix service started")
        last_recovery = 0.0
        try:
            while not stop_event.is_set():
                message = self.server.receive_one(timeout_seconds=0.05)
                if message is not None:
                    with self._stats_lock:
                        self._received += 1
                    admission_error = False
                    try:
                        # The supervisor's bounded queue is the only application
                        # queue. Full/unhealthy means best-effort analytics loss.
                        job_id = self.supervisor.submit(message["payload"])
                    except (TypeError, ValueError):
                        # Invalid/unserializable client payloads are ordinary
                        # rejections and do not count as service faults.
                        job_id = None
                    except Exception as exc:
                        # IPC/queue failures are contained at the analytics
                        # boundary. They must not terminate the ingress loop or
                        # propagate back into any market-data producer.
                        LOGGER.error(
                            "analytics admission failed; rejecting best-effort job: %s",
                            type(exc).__name__,
                        )
                        job_id = None
                        admission_error = True
                    with self._stats_lock:
                        if job_id is None:
                            self._rejected += 1
                            if admission_error:
                                self._admission_errors += 1
                        else:
                            self._admitted += 1
                self._drain_results()
                now = time.monotonic()
                if now - last_recovery >= self.recovery_poll_seconds:
                    try:
                        self.supervisor.recover_if_needed()
                    except Exception as exc:
                        # A failed isolated-worker restart must not terminate the
                        # Unix ingress loop. The supervisor has already consumed
                        # its bounded restart attempt; subsequent submissions are
                        # rejected while the worker remains unavailable.
                        with self._stats_lock:
                            self._recovery_errors += 1
                        LOGGER.error(
                            "analytics worker recovery failed; ingress remains available in reject-only mode: %s",
                            type(exc).__name__,
                        )
                        # recover_if_needed() fences unresolved jobs before it
                        # attempts the restart. If startup then fails, drain
                        # those terminal unknown outcomes in this same cycle;
                        # otherwise callers can observe a transient zero count
                        # until the next ingress poll despite the job being fenced.
                        self._drain_results()
                    finally:
                        last_recovery = now
        finally:
            self.server.close()
            self.supervisor.stop(timeout=self.shutdown_timeout_seconds)
            # stop() preserves completed and unknown terminal outcomes.
            self._drain_results()
        LOGGER.info("analytics Unix service stopped: %s", self.snapshot())
        return True


def _bool_env(name: str, default: str) -> bool:
    raw = os.environ.get(name, default).strip().lower()
    if raw in {"1", "true", "yes"}:
        return True
    if raw in {"0", "false", "no"}:
        return False
    raise ValueError(f"{name} must be one of: true/false, yes/no, 1/0")


def build_service_from_environment() -> AnalyticsUnixService:
    socket_path = _required_env("ANALYTICS_SOCKET_PATH")
    handler_path = _required_env("ANALYTICS_HANDLER")
    allowed_uid_raw = _required_env("ANALYTICS_ALLOWED_CLIENT_UID")
    try:
        allowed_uid = int(allowed_uid_raw, 10)
    except ValueError as exc:
        raise ValueError("ANALYTICS_ALLOWED_CLIENT_UID must be a non-negative integer") from exc
    if allowed_uid < 0:
        raise ValueError("ANALYTICS_ALLOWED_CLIENT_UID must be a non-negative integer")
    allowed_client_cgroup = os.environ.get("ANALYTICS_ALLOWED_CLIENT_CGROUP", "").strip() or None
    if allowed_uid == 0 and not allowed_client_cgroup:
        raise ValueError(
            "ANALYTICS_ALLOWED_CLIENT_CGROUP is required when the producer UID is root"
        )

    max_message_bytes = _int_env("ANALYTICS_MAX_MESSAGE_BYTES", "262144", minimum=128)
    queue_capacity = _int_env("ANALYTICS_QUEUE_CAPACITY", "256", minimum=1)
    result_capacity = _int_env("ANALYTICS_RESULT_CAPACITY", "256", minimum=1)
    max_payload_bytes = _int_env("ANALYTICS_MAX_PAYLOAD_BYTES", str(max_message_bytes), minimum=1)
    max_result_bytes = _int_env("ANALYTICS_MAX_RESULT_BYTES", "262144", minimum=512)
    memory_limit_bytes = _int_env("ANALYTICS_MEMORY_LIMIT_BYTES", str(512 * 1024 * 1024), minimum=1)
    cpu_time_limit_seconds = _int_env("ANALYTICS_CPU_TIME_LIMIT_SECONDS", "30", minimum=1)
    restart_limit = _int_env("ANALYTICS_RESTART_LIMIT", "3", minimum=0)
    socket_mode = _int_env("ANALYTICS_SOCKET_MODE", "660", minimum=0, base=8)
    shutdown_timeout = float(os.environ.get("ANALYTICS_SHUTDOWN_TIMEOUT_SECONDS", "10"))
    if not math.isfinite(shutdown_timeout) or shutdown_timeout <= 0:
        raise ValueError("ANALYTICS_SHUTDOWN_TIMEOUT_SECONDS must be finite and positive")

    cgroup_path = os.environ.get("ANALYTICS_CGROUP_PATH", "").strip() or None
    require_cgroup = _bool_env("ANALYTICS_REQUIRE_CGROUP", "true")
    budget = AnalyticsProcessBudget(
        queue_capacity=queue_capacity,
        result_capacity=result_capacity,
        memory_limit_bytes=memory_limit_bytes,
        cpu_time_limit_seconds=cpu_time_limit_seconds,
        restart_limit=restart_limit,
        shutdown_timeout_seconds=shutdown_timeout,
        max_payload_bytes=max_payload_bytes,
        max_result_bytes=max_result_bytes,
    )
    supervisor = IsolatedAnalyticsProcessSupervisor(
        handler_path,
        budget=budget,
        enabled=True,
        cgroup_path=cgroup_path,
        require_cgroup=require_cgroup,
        cpu_quota_us=_int_env("ANALYTICS_CPU_QUOTA_US", "50000", minimum=1),
        cpu_period_us=_int_env("ANALYTICS_CPU_PERIOD_US", "100000", minimum=1),
    )
    server = UnixAnalyticsServer(
        socket_path,
        allowed_client_uid=allowed_uid,
        allowed_client_cgroup=allowed_client_cgroup,
        max_message_bytes=max_message_bytes,
        socket_mode=socket_mode,
    )
    return AnalyticsUnixService(
        server,
        supervisor,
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
    try:
        service.serve(stop_event)
    except Exception as exc:
        LOGGER.error("analytics service failed: %s", type(exc).__name__)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
