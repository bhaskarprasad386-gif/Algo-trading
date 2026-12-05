"""Minimal Linux AF_UNIX/SOCK_SEQPACKET transport for isolated analytics.

This is an opt-in prototype only: it is not wired to Shared Runner or IV runtime.
The producer path is non-blocking and one-way. A dedicated service identity must
own the server; both peers verify SO_PEERCRED before accepting data.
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
from typing import Any

_PROTOCOL_VERSION = 1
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
    """One-way non-blocking submitter; any local congestion is analytics-only loss."""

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
            packet = json.dumps(
                {"version": _PROTOCOL_VERSION, "job_id": identifier, "payload": payload},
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

    def receive_one(self, *, timeout_seconds: float = 0.05) -> dict[str, Any] | None:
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
            if not isinstance(message, dict) or set(message) != {"version", "job_id", "payload"}:
                return None
            version = message.get("version")
            if isinstance(version, bool) or not isinstance(version, int) or version != _PROTOCOL_VERSION:
                return None
            if not isinstance(message.get("job_id"), str) or not 1 <= len(message["job_id"]) <= 64:
                return None
            if not isinstance(message.get("payload"), dict):
                return None
            return message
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
