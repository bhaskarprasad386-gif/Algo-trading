import os
import socket
import threading
import time

import pytest

from app.analytics.unix_ipc import BoundedUnixAnalyticsIngress, UnixAnalyticsClient, UnixAnalyticsServer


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



def test_unix_ipc_ingress_queue_is_bounded_and_rejects_without_waiting(tmp_path):
    path = tmp_path / "analytics.sock"
    server = UnixAnalyticsServer(str(path), allowed_client_uid=os.getuid())
    server.open()
    ingress = BoundedUnixAnalyticsIngress(server, queue_capacity=1)
    client = UnixAnalyticsClient(str(path), expected_server_uid=os.getuid())
    try:
        first = client.submit({"n": 1})
        assert first is not None
        assert ingress.receive_and_admit(timeout_seconds=1) == "admitted"

        second = client.submit({"n": 2})
        assert second is not None
        started = time.monotonic()
        assert ingress.receive_and_admit(timeout_seconds=1) == "rejected_full"
        assert time.monotonic() - started < 0.1

        snapshot = ingress.snapshot()
        assert snapshot == {
            "queue_depth": 1,
            "queue_capacity": 1,
            "queue_high_watermark": 1,
            "received": 2,
            "admitted": 1,
            "rejected_full": 1,
            "rejected_invalid_or_timeout": 0,
        }
        assert ingress.get_nowait()["payload"] == {"n": 1}
        assert ingress.get_nowait() is None
    finally:
        server.close()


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
