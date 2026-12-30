"""Regression coverage for websocket-client's disconnected abort behavior."""
import socket
from threading import Event, Thread

from app.market_data.websocket import MarketDataWebSocket


def test_disconnected_abort_requires_descriptor_shutdown():
    entered = Event()
    released = Event()
    calls = []

    class RawSocket:
        def shutdown(self, how):
            calls.append(("tcp_shutdown", how))
            released.set()

    class LowLevelSocket:
        connected = False

        def __init__(self):
            self.sock = RawSocket()

        def abort(self):
            # Mirrors websocket-client: abort is a no-op when disconnected.
            if self.connected:
                self.sock.shutdown(socket.SHUT_RDWR)

        def shutdown(self):
            calls.append(("wrapper_shutdown", None))

    low = LowLevelSocket()

    class SDKSocket:
        wsapp = type("App", (), {"sock": low})()

        def close_connection(self):
            return None

    def blocked_reader():
        entered.set()
        released.wait(timeout=12)

    worker = Thread(target=blocked_reader, daemon=True)
    worker.start()
    assert entered.wait(timeout=2)

    ws = MarketDataWebSocket.__new__(MarketDataWebSocket)
    from threading import Lock

    ws._lock = Lock()
    ws._stopping = False
    ws._lifecycle_generation = 0
    ws._connected = True
    ws._connecting = False
    ws.websocket = SDKSocket()
    ws._transport_thread = worker
    ws._transport_close_timed_out = False

    ws.close()
    worker.join(timeout=2)

    assert not worker.is_alive()
    assert ("tcp_shutdown", socket.SHUT_RDWR) in calls
    assert ws._transport_close_timed_out is False
