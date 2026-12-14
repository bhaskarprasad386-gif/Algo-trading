"""Minimal Linux AF_UNIX/SOCK_SEQPACKET transport for isolated analytics.

Result delivery is opt-in for the IV runtime; the Shared Runner never uses IPC.
Version 1 remains a non-blocking one-way producer; version 2 adds optional,
bounded result lookup for a dedicated off-feed consumer thread. A dedicated
service identity owns the server; both peers verify SO_PEERCRED.
"""
from __future__ import annotations

import errno
import json
import math
import os
import select
import socket
import stat
import struct
import uuid
from pathlib import Path, PurePosixPath
from typing import Any, Callable

_PROTOCOL_VERSION = 1
_RESULT_PROTOCOL_VERSION = 2
_PEERCRED = struct.Struct("3i")
_PEERPIDFD = getattr(socket, "SO_PEERPIDFD", 77)  # Linux 6.5+


def _require_linux_seqpacket() -> None:
    if not hasattr(socket, "SOCK_SEQPACKET") or not hasattr(socket, "SO_PEERCRED"):
        raise RuntimeError("analytics IPC requires Linux AF_UNIX SOCK_SEQPACKET and SO_PEERCRED")


def _reject_non_finite_json_constant(value: str) -> None:
    raise ValueError(f"non-finite JSON number is forbidden: {value}")


def _peer_credentials(sock: socket.socket) -> tuple[int, int, int]:
    raw = sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, _PEERCRED.size)
    if len(raw) != _PEERCRED.size:
        raise RuntimeError("kernel returned malformed AF_UNIX peer credentials")
    return _PEERCRED.unpack(raw)


def _valid_cgroup_path(value: str) -> bool:
    if not isinstance(value, str) or not value.startswith("/") or value == "/":
        return False
    parsed = PurePosixPath(value)
    return parsed.as_posix() == value and ".." not in parsed.parts


def _peer_in_allowed_cgroup(
    connection: socket.socket, pid: int, expected_cgroup: str
) -> bool:
    """Verify exact cgroup membership while a kernel pidfd pins peer process identity.

    SO_PEERPIDFD is available on Linux 6.5+. If the kernel does not support it,
    producer admission fails closed rather than risking a PID-reuse authorization race.
    """
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return False
    try:
        raw_pidfd = connection.getsockopt(socket.SOL_SOCKET, _PEERPIDFD, struct.calcsize("i"))
        if len(raw_pidfd) != struct.calcsize("i"):
            return False
        peer_pidfd = struct.unpack("i", raw_pidfd)[0]
    except OSError:
        return False
    if peer_pidfd < 0:
        return False
    try:
        poller = select.poll()
        poller.register(peer_pidfd, select.POLLIN | select.POLLHUP | select.POLLERR)
        if poller.poll(0):
            return False
        try:
            lines = Path(f"/proc/{pid}/cgroup").read_text(encoding="ascii").splitlines()
        except (OSError, UnicodeError):
            return False
        memberships = [line[3:] for line in lines if line.startswith("0::")]
        if len(memberships) != 1 or memberships[0] != expected_cgroup:
            return False
        # A pidfd becomes readable when its process exits; check again after /proc.
        return not poller.poll(0)
    finally:
        os.close(peer_pidfd)


class UnixAnalyticsClient:
    """Non-blocking submitter with optional bounded off-feed result retrieval."""

    def __init__(
        self,
        socket_path: str,
        *,
        expected_server_uid: int,
        max_message_bytes: int = 256 * 1024,
    ) -> None:
        _require_linux_seqpacket()
        if not isinstance(expected_server_uid, int) or isinstance(expected_server_uid, bool) or expected_server_uid < 0:
            raise ValueError("expected_server_uid must be a non-negative integer")
        if not isinstance(max_message_bytes, int) or isinstance(max_message_bytes, bool) or max_message_bytes < 128:
            raise ValueError("max_message_bytes must be at least 128")
        self.socket_path = str(socket_path)
        self.expected_server_uid = expected_server_uid
        self.max_message_bytes = max_message_bytes

    def submit(self, payload: dict[str, Any], *, job_id: str | None = None) -> str | None:
        """Legacy one-way submission; no result is retained."""
        return self._submit(payload, job_id=job_id, result_requested=False)

    def submit_with_result(self, payload: dict[str, Any], *, job_id: str | None = None) -> str | None:
        """Opt-in result protocol; admission remains non-blocking."""
        return self._submit(payload, job_id=job_id, result_requested=True)

    def _submit(self, payload: dict[str, Any], *, job_id: str | None, result_requested: bool) -> str | None:
        """Return a job id only when a complete packet is accepted by the kernel.

        No connect/send wait, retry, response wait, or queue wait is performed.
        Callers must treat None as an analytics-only rejection.
        """
        if not isinstance(payload, dict):
            raise TypeError("analytics payload must be a dictionary")
        identifier = job_id or uuid.uuid4().hex
        if not isinstance(identifier, str) or not identifier or len(identifier) > 64:
            raise ValueError("job_id must be a non-empty string of at most 64 characters")
        try:
            message = {"version": _RESULT_PROTOCOL_VERSION if result_requested else _PROTOCOL_VERSION,
                       "job_id": identifier, "payload": payload}
            if result_requested:
                message["operation"] = "submit"
            packet = json.dumps(
                message,
                allow_nan=False,
                separators=(",", ":"),
            ).encode("utf-8")
        except (TypeError, ValueError) as exc:
            raise ValueError("analytics IPC payload must contain finite JSON values only") from exc
        if len(packet) > self.max_message_bytes:
            raise ValueError("analytics IPC message exceeds max_message_bytes")

        client = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        try:
            client.setblocking(False)
            result = client.connect_ex(self.socket_path)
            if result != 0:
                # EINPROGRESS/EAGAIN are intentionally rejected rather than polled.
                return None
            _pid, uid, _gid = _peer_credentials(client)
            if uid != self.expected_server_uid:
                return None
            try:
                sent = client.send(packet)
            except (BlockingIOError, InterruptedError, BrokenPipeError, ConnectionRefusedError):
                return None
            return identifier if sent == len(packet) else None
        except OSError as exc:
            if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EINPROGRESS, errno.ENOENT, errno.ECONNREFUSED):
                return None
            raise
        finally:
            client.close()


    def request_result(self, job_id: str, *, timeout_seconds: float = 0.2) -> dict[str, Any] | None:
        """Read one bounded response on a dedicated off-feed analytics thread.

        No broker/DB/network I/O; AF_UNIX only. A timeout/old server is
        indistinguishable from unavailable results and never a successful job.
        """
        if not isinstance(job_id, str) or not 1 <= len(job_id) <= 64:
            raise ValueError("invalid result job id")
        if not isinstance(timeout_seconds, (int, float)) or isinstance(timeout_seconds, bool) or not 0 < timeout_seconds <= 0.5:
            raise ValueError("result request timeout must be between 0 and 0.5 seconds")
        packet = json.dumps({"version": _RESULT_PROTOCOL_VERSION, "operation": "result",
                             "job_id": job_id}, separators=(",", ":")).encode()
        client = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        try:
            client.settimeout(timeout_seconds)
            client.connect(self.socket_path)
            _pid, uid, _gid = _peer_credentials(client)
            if uid != self.expected_server_uid or client.send(packet) != len(packet):
                return None
            raw, _ancillary, flags, _address = client.recvmsg(self.max_message_bytes + 1)
            if flags & getattr(socket, "MSG_TRUNC", 0) or len(raw) > self.max_message_bytes:
                return None
            response = json.loads(raw.decode("utf-8"), parse_constant=_reject_non_finite_json_constant)
            if (not isinstance(response, dict) or type(response.get("version")) is not int
                    or response.get("version") != _RESULT_PROTOCOL_VERSION
                    or response.get("job_id") != job_id
                    or not isinstance(response.get("status"), str)
                    or response.get("status") not in {"PENDING", "UNKNOWN", "READY", "FAILED", "REJECTED"}):
                return None
            return response
        except (OSError, ValueError, UnicodeError):
            return None
        finally:
            client.close()


class UnixAnalyticsServer:
    """Bounded-message receiver with mandatory peer UID verification."""

    def __init__(
        self,
        socket_path: str,
        *,
        allowed_client_uid: int,
        allowed_client_cgroup: str | None = None,
        max_message_bytes: int = 256 * 1024,
        socket_mode: int = 0o660,
    ) -> None:
        _require_linux_seqpacket()
        if not isinstance(allowed_client_uid, int) or isinstance(allowed_client_uid, bool) or allowed_client_uid < 0:
            raise ValueError("allowed_client_uid must be a non-negative integer")
        if not isinstance(max_message_bytes, int) or isinstance(max_message_bytes, bool) or max_message_bytes < 128:
            raise ValueError("max_message_bytes must be at least 128")
        if (
            isinstance(socket_mode, bool)
            or not isinstance(socket_mode, int)
            or socket_mode < 0
            or socket_mode & ~0o777
        ):
            raise ValueError("socket_mode must be an integer containing only permission bits")
        if allowed_client_cgroup is not None and not _valid_cgroup_path(allowed_client_cgroup):
            raise ValueError("allowed_client_cgroup must be a normalized absolute cgroup-v2 path")
        self.socket_path = Path(socket_path)
        self.allowed_client_uid = allowed_client_uid
        self.allowed_client_cgroup = allowed_client_cgroup
        self.max_message_bytes = max_message_bytes
        self.socket_mode = socket_mode
        self._socket: socket.socket | None = None
        self._socket_identity: tuple[int, int] | None = None

    def open(self, *, backlog: int = 64) -> None:
        if isinstance(backlog, bool) or not isinstance(backlog, int) or backlog < 1:
            raise ValueError("backlog must be a positive integer")
        if self._socket is not None:
            raise RuntimeError("analytics IPC server is already open")
        try:
            directory_info = os.lstat(self.socket_path.parent)
        except OSError as exc:
            raise RuntimeError("analytics IPC parent directory is unavailable") from exc
        directory_mode = stat.S_IMODE(directory_info.st_mode)
        if (
            not stat.S_ISDIR(directory_info.st_mode)
            or directory_info.st_uid != os.geteuid()
            or directory_mode & 0o022
        ):
            raise PermissionError(
                "analytics IPC parent directory must be a real directory owned by "
                "the service UID and must not be group/other writable"
            )
        if self.socket_path.exists() or self.socket_path.is_symlink():
            raise FileExistsError(f"refusing to replace existing analytics IPC path: {self.socket_path}")
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        try:
            listener.bind(str(self.socket_path))
            os.chmod(self.socket_path, self.socket_mode, follow_symlinks=False)
            info = os.lstat(self.socket_path)
            if not stat.S_ISSOCK(info.st_mode):
                raise RuntimeError("analytics IPC path is not a socket")
            listener.listen(backlog)
            self._socket_identity = (info.st_dev, info.st_ino)
            self._socket = listener
        except Exception:
            listener.close()
            try:
                if self.socket_path.is_socket():
                    self.socket_path.unlink()
            except OSError:
                pass
            raise

    def receive_one(
        self, *, timeout_seconds: float = 0.05,
        result_reader: Callable[[str], dict[str, Any]] | None = None,
    ) -> dict[str, Any] | None:
        """Receive at most one packet; timeout/invalid peer/message returns None."""
        listener = self._socket
        if listener is None:
            raise RuntimeError("analytics IPC server is not open")
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(float(timeout_seconds))
            or timeout_seconds < 0
        ):
            raise ValueError("timeout_seconds must be finite and non-negative")
        listener.settimeout(timeout_seconds)
        try:
            connection, _address = listener.accept()
        except (TimeoutError, BlockingIOError):
            # A zero timeout is a valid non-blocking poll, not a service error.
            return None
        try:
            peer_pid, uid, _gid = _peer_credentials(connection)
            if uid != self.allowed_client_uid:
                return None
            if (
                self.allowed_client_cgroup is not None
                and not _peer_in_allowed_cgroup(connection, peer_pid, self.allowed_client_cgroup)
            ):
                return None
            connection.settimeout(timeout_seconds)
            packet, _ancillary, flags, _address = connection.recvmsg(self.max_message_bytes + 1)
            if flags & getattr(socket, "MSG_TRUNC", 0) or len(packet) > self.max_message_bytes:
                return None
            try:
                message = json.loads(
                    packet.decode("utf-8"),
                    parse_constant=_reject_non_finite_json_constant,
                )
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
                return None
            if not isinstance(message, dict):
                return None
            version = message.get("version")
            if isinstance(version, bool) or not isinstance(version, int):
                return None
            job_id = message.get("job_id")
            if not isinstance(job_id, str) or not 1 <= len(job_id) <= 64:
                return None
            if version == _PROTOCOL_VERSION:
                if set(message) != {"version", "job_id", "payload"} or not isinstance(message.get("payload"), dict):
                    return None
                return message
            if version != _RESULT_PROTOCOL_VERSION or result_reader is None:
                return None
            if message.get("operation") == "submit":
                if set(message) != {"version", "job_id", "operation", "payload"} or not isinstance(message.get("payload"), dict):
                    return None
                return message
            if message.get("operation") != "result" or set(message) != {"version", "job_id", "operation"}:
                return None
            # Returning cached results never waits for the worker. The same
            # authenticated peer policy applies to both protocol versions.
            response = {"version": _RESULT_PROTOCOL_VERSION, "job_id": job_id, **result_reader(job_id)}
            encoded = json.dumps(response, allow_nan=False, separators=(",", ":")).encode()
            if len(encoded) > self.max_message_bytes:
                encoded = json.dumps({"version": _RESULT_PROTOCOL_VERSION, "job_id": job_id,
                                      "status": "FAILED"}, separators=(",", ":")).encode()
            connection.setblocking(False)
            connection.send(encoded)
            return None
        except (TimeoutError, OSError):
            return None
        finally:
            connection.close()

    def close(self) -> None:
        listener, self._socket = self._socket, None
        if listener is not None:
            listener.close()
        identity = self._socket_identity
        self._socket_identity = None
        if identity is not None:
            try:
                info = os.lstat(self.socket_path)
                if stat.S_ISSOCK(info.st_mode) and (info.st_dev, info.st_ino) == identity:
                    self.socket_path.unlink()
            except FileNotFoundError:
                pass
