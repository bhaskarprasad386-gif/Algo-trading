import os
import socket
from threading import Thread
import pytest
from app.scanner.early_impulse_history_service import HistoryServiceClient,serve_connection,_verify_peer
from tests.test_early_impulse_history_process import SETUP,events
from app.scanner.early_impulse_history_process import HistoryEngine


def listener(tmp_path):
    path=str(tmp_path/"history.sock")
    server=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
    server.bind(path)
    server.listen(1)
    errors=[]
    def work():
        try:
            with server.accept()[0] as conn:
                serve_connection(conn,allowed_uid=os.getuid())
        except Exception as exc:errors.append(exc)
        finally:server.close()
    thread=Thread(target=work,daemon=True)
    thread.start()
    return path,thread,errors


def test_service_transport_matches_detached_runner_and_retires(tmp_path):
    path,thread,errors=listener(tmp_path)
    client=HistoryServiceClient(path=path,expected_uid=os.getuid(),timeout=2.)
    local=HistoryEngine()
    try:
        assert client.request("setup",**SETUP)==local.setup(**SETUP)
        rows=events()[:12]
        import json
        assert client.request("consume",events=rows)==json.loads(json.dumps(local.consume(rows)))
        assert client.request("snapshot")==local.snapshot()
        assert not client.retirement_confirmed
    finally:
        client.close()
        thread.join(3)
    assert client.retirement_confirmed
    assert not thread.is_alive() and not errors


def test_peer_uid_mismatch_is_rejected():
    with socket.socketpair()[0] as left:
        with pytest.raises(PermissionError):
            _verify_peer(left,os.getuid()+1)


def test_fault_cannot_reconnect_or_claim_retirement(tmp_path):
    path,thread,errors=listener(tmp_path)
    client=HistoryServiceClient(path=path,expected_uid=os.getuid(),timeout=2.)
    try:
        client.request("setup",**SETUP)
        with pytest.raises(RuntimeError,match="fenced"):
            client.request("consume",events=events()[1:2])
        with pytest.raises(RuntimeError,match="fenced"):
            client.request("setup",**SETUP)
    finally:
        client.close()
        thread.join(3)
    assert not client.retirement_confirmed
    assert not thread.is_alive() and not errors
