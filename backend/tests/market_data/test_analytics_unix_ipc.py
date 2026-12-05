import os
import socket
import struct
import threading

import pytest

from app.analytics.unix_ipc import (
    UnixAnalyticsClient,
    UnixAnalyticsServer,
    _peer_in_allowed_cgroup,
)


pytestmark = pytest.mark.skipif(
    not hasattr(socket, "SOCK_SEQPACKET") or not hasattr(socket, "SO_PEERCRED"),
    reason="Linux AF_UNIX SOCK_SEQPACKET/SO_PEERCRED required",
)


def test_unix_ipc_round_trip_checks_peer_identity_and_versioned_payload(tmp_path):
    path = tmp_path / "analytics.sock"
    server = UnixAnalyticsServer(
        str(path),
        allowed_client_uid=os.getuid(),
        max_message_bytes=4096,
    )
    server.open()
    client = UnixAnalyticsClient(
        str(path),
        expected_server_uid=os.getuid(),
        max_message_bytes=4096,
    )
    received = []

    thread = threading.Thread(
        target=lambda: received.append(server.receive_one(timeout_seconds=1)),
        daemon=True,
    )
    thread.start()
    job_id = client.submit({"underlying": "NIFTY", "sequence": 7}, job_id="job-7")
    thread.join(timeout=2)
    try:
        assert job_id == "job-7"
        assert received == [{
            "version": 1,
            "job_id": "job-7",
            "payload": {"underlying": "NIFTY", "sequence": 7},
        }]
        assert path.exists()
        assert (path.stat().st_mode & 0o777) == 0o660
    finally:
        server.close()
    assert not path.exists()


def test_unix_ipc_refuses_to_replace_existing_socket_path(tmp_path):
    path = tmp_path / "analytics.sock"
    server = UnixAnalyticsServer(str(path), allowed_client_uid=os.getuid())
    server.open()
    second = UnixAnalyticsServer(str(path), allowed_client_uid=os.getuid())
    try:
        with pytest.raises(FileExistsError):
            second.open()
    finally:
        second.close()
        server.close()


def test_unix_ipc_client_rejects_wrong_server_uid_without_sending(tmp_path):
    path = tmp_path / "analytics.sock"
    server = UnixAnalyticsServer(str(path), allowed_client_uid=os.getuid())
    server.open()
    client = UnixAnalyticsClient(
        str(path),
        expected_server_uid=os.getuid() + 1,
        max_message_bytes=4096,
    )
    try:
        assert client.submit({"x": 1}) is None
        assert server.receive_one(timeout_seconds=0.02) is None
    finally:
        server.close()


def test_unix_ipc_client_rejects_oversized_payload_before_connect(tmp_path):
    client = UnixAnalyticsClient(
        str(tmp_path / "missing.sock"),
        expected_server_uid=os.getuid(),
        max_message_bytes=128,
    )
    with pytest.raises(ValueError, match="exceeds"):
        client.submit({"blob": "x" * 256})


def test_unix_ipc_client_rejects_non_json_payload_values(tmp_path):
    client = UnixAnalyticsClient(
        str(tmp_path / "missing.sock"),
        expected_server_uid=os.getuid(),
    )
    with pytest.raises(ValueError):
        client.submit({"not_json": object()})


def test_unix_ipc_server_rejects_wrong_client_uid(tmp_path):
    path = tmp_path / "analytics.sock"
    server = UnixAnalyticsServer(str(path), allowed_client_uid=os.getuid() + 1)
    server.open()
    client = UnixAnalyticsClient(str(path), expected_server_uid=os.getuid())
    received = []
    thread = threading.Thread(
        target=lambda: received.append(server.receive_one(timeout_seconds=1)),
        daemon=True,
    )
    thread.start()
    try:
        # Server identity passes; receiver-side identity check rejects packet.
        assert client.submit({"must_not_arrive": True}) is not None
        thread.join(timeout=2)
        assert received == [None]
    finally:
        server.close()


def test_unix_ipc_server_does_not_unlink_replacement_path(tmp_path):
    path = tmp_path / "analytics.sock"
    server = UnixAnalyticsServer(str(path), allowed_client_uid=os.getuid())
    server.open()
    server.close()
    # A replacement regular file is not owned by the old socket instance.
    path.write_text("replacement")
    server.close()
    assert path.read_text() == "replacement"



@pytest.mark.parametrize(
    "packet",
    [
        b'{"version":1,"job_id":"nan","payload":{"x":NaN}}',
        b'{"version":1,"job_id":"inf","payload":{"x":Infinity}}',
        b'{"version":true,"job_id":"bool-version","payload":{"x":1}}',
    ],
)
def test_unix_ipc_server_rejects_non_finite_json_and_boolean_protocol_version(tmp_path, packet):
    path = tmp_path / "analytics.sock"
    server = UnixAnalyticsServer(str(path), allowed_client_uid=os.getuid(), max_message_bytes=4096)
    server.open()
    received = []
    thread = threading.Thread(
        target=lambda: received.append(server.receive_one(timeout_seconds=1)),
        daemon=True,
    )
    thread.start()
    client = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    try:
        client.connect(str(path))
        assert client.send(packet) == len(packet)
        thread.join(timeout=2)
        assert received == [None]
    finally:
        client.close()
        server.close()



def test_server_rejects_group_writable_socket_directory(tmp_path):
    import os
    import pytest

    socket_path = tmp_path / "analytics.sock"
    server = UnixAnalyticsServer(str(socket_path), allowed_client_uid=os.getuid())
    os.chmod(tmp_path, 0o770)

    with pytest.raises(PermissionError, match="must not be group/other writable"):
        server.open()

    assert not socket_path.exists()


def test_server_accepts_service_owned_non_group_writable_socket_directory(tmp_path):
    import os

    socket_path = tmp_path / "analytics.sock"
    server = UnixAnalyticsServer(str(socket_path), allowed_client_uid=os.getuid())
    os.chmod(tmp_path, 0o750)
    try:
        server.open()
        assert socket_path.is_socket()
    finally:
        server.close()


@pytest.mark.parametrize("backlog", [0, -1, True, 1.5])
def test_unix_ipc_server_rejects_invalid_backlog_before_binding(tmp_path, backlog):
    path = tmp_path / "analytics.sock"
    server = UnixAnalyticsServer(str(path), allowed_client_uid=os.getuid())
    with pytest.raises(ValueError, match="backlog must be a positive integer"):
        server.open(backlog=backlog)
    assert not path.exists()


@pytest.mark.parametrize("timeout", [-0.1, float("nan"), float("inf"), True, "0.1"])
def test_unix_ipc_server_rejects_invalid_receive_timeout(tmp_path, timeout):
    path = tmp_path / "analytics.sock"
    server = UnixAnalyticsServer(str(path), allowed_client_uid=os.getuid())
    server.open()
    try:
        with pytest.raises(ValueError, match="timeout_seconds must be finite and non-negative"):
            server.receive_one(timeout_seconds=timeout)
    finally:
        server.close()


@pytest.mark.parametrize("socket_mode", [True, -1, 0o1000, "0o660"])
def test_unix_ipc_server_rejects_invalid_socket_mode(tmp_path, socket_mode):
    with pytest.raises(ValueError, match="socket_mode must be an integer"):
        UnixAnalyticsServer(
            str(tmp_path / "analytics.sock"),
            allowed_client_uid=os.getuid(),
            socket_mode=socket_mode,
        )


def test_unix_ipc_server_zero_timeout_is_a_nonblocking_poll(tmp_path):
    path = tmp_path / "analytics.sock"
    server = UnixAnalyticsServer(str(path), allowed_client_uid=os.getuid())
    server.open()
    try:
        assert server.receive_one(timeout_seconds=0) is None
    finally:
        server.close()



def _current_unified_cgroup():
    lines = open(f"/proc/{os.getpid()}/cgroup", encoding="ascii").read().splitlines()
    matches = [line[3:] for line in lines if line.startswith("0::")]
    assert len(matches) == 1
    return matches[0]


def test_unix_ipc_accepts_peer_only_from_exact_configured_cgroup(tmp_path):
    path = tmp_path / "analytics.sock"
    server = UnixAnalyticsServer(
        str(path),
        allowed_client_uid=os.getuid(),
        allowed_client_cgroup=_current_unified_cgroup(),
        max_message_bytes=4096,
    )
    server.open()
    client = UnixAnalyticsClient(str(path), expected_server_uid=os.getuid(), max_message_bytes=4096)
    received = []
    thread = threading.Thread(target=lambda: received.append(server.receive_one(timeout_seconds=1)), daemon=True)
    thread.start()
    try:
        assert client.submit({"scope": "exact-cgroup"}) is not None
        thread.join(timeout=2)
        assert len(received) == 1 and received[0]["payload"] == {"scope": "exact-cgroup"}
    finally:
        server.close()


def test_unix_ipc_rejects_same_uid_peer_from_wrong_cgroup(tmp_path):
    path = tmp_path / "analytics.sock"
    server = UnixAnalyticsServer(
        str(path),
        allowed_client_uid=os.getuid(),
        allowed_client_cgroup=_current_unified_cgroup() + "/not-authorized",
        max_message_bytes=4096,
    )
    server.open()
    client = UnixAnalyticsClient(str(path), expected_server_uid=os.getuid(), max_message_bytes=4096)
    received = []
    thread = threading.Thread(target=lambda: received.append(server.receive_one(timeout_seconds=1)), daemon=True)
    thread.start()
    try:
        assert client.submit({"must_not_be_admitted": True}) is not None
        thread.join(timeout=2)
        assert received == [None]
    finally:
        server.close()


@pytest.mark.parametrize("cgroup", ["relative/path", "/", "/system.slice/../other", "/system.slice//unit"])
def test_unix_ipc_rejects_noncanonical_producer_cgroup(cgroup, tmp_path):
    with pytest.raises(ValueError, match="normalized absolute cgroup-v2 path"):
        UnixAnalyticsServer(
            str(tmp_path / "analytics.sock"),
            allowed_client_uid=os.getuid(),
            allowed_client_cgroup=cgroup,
        )



@pytest.mark.skipif(not hasattr(os, "pidfd_open"), reason="Linux pidfd support required")
def test_peer_cgroup_check_pins_pidfd_and_closes_it_on_success_and_mismatch():
    class PinnedPeer:
        def __init__(self, fd):
            self.fd = fd

        def getsockopt(self, _level, _option, _length):
            return struct.pack("i", self.fd)

    current = _current_unified_cgroup()
    for expected, accepted in ((current, True), (current + "/wrong", False)):
        peer_fd = os.pidfd_open(os.getpid())
        assert _peer_in_allowed_cgroup(PinnedPeer(peer_fd), os.getpid(), expected) is accepted
        with pytest.raises(OSError):
            os.fstat(peer_fd)


def test_peer_cgroup_check_fails_closed_when_kernel_pidfd_option_is_unavailable():
    class UnsupportedPeer:
        def getsockopt(self, _level, _option, _length):
            raise OSError("SO_PEERPIDFD unavailable")

    assert not _peer_in_allowed_cgroup(
        UnsupportedPeer(), os.getpid(), _current_unified_cgroup()
    )
