"""Regression tests for measured-window accounting and isolated HTTP load."""
import asyncio
import multiprocessing
from time import monotonic, sleep
import unittest

from benchmarks.shared_index_http_pressure import (
    COUNTER_COUNT, api_pressure_client, freeze_ingress, record_response, serve_pressure_app,
)


def fixture_server(port, ready, stop, counters):
    from fastapi import FastAPI

    app = FastAPI()
    app.state.projection_cpu_budget = None

    @app.get("/api/v1/market-data/external/latest")
    async def latest():
        return {"live_orders": "OFF", "records": list(range(52))}

    @app.get("/health/live")
    async def health():
        return {"status": "ok"}

    asyncio.run(serve_pressure_app(app, port, ready, stop, counters))


class TestHTTPPressure(unittest.TestCase):
    def test_ingress_excludes_startup_and_freezes_before_drain(self):
        ctx = multiprocessing.get_context("spawn")
        counters = ctx.Array("q", COUNTER_COUNT)
        window = ctx.Value("d", 0.)
        record_response(counters, window, 1., 0, complete=True)
        start = monotonic() - 1.
        window.value = start
        record_response(counters, window, start - .1, 0, complete=True)
        record_response(counters, window, start, 0, complete=True)
        record_response(counters, window, start + .1, 0)
        record_response(counters, window, start + .2, 2)
        record_response(counters, window, start + .3, 3)
        frozen, elapsed = freeze_ingress(counters, window)
        self.assertEqual(frozen[:4], (2, 1, 1, 1))
        self.assertGreaterEqual(elapsed, 1.)
        self.assertEqual(tuple(counters[:4]), (4, 3, 1, 1))
        record_response(counters, window, monotonic(), 0, complete=True)
        self.assertEqual(frozen[:4], (2, 1, 1, 1))
        self.assertEqual(tuple(counters[14:]), frozen[:4])
        self.assertEqual(window.value, 0.)
        with self.assertRaises(ValueError):
            freeze_ingress(counters, window)

    def test_real_loopback_spawned_server_and_client(self):
        ctx = multiprocessing.get_context("spawn")
        port, window = ctx.Value("i", 0), ctx.Value("d", 0.)
        counters = ctx.Array("q", COUNTER_COUNT)
        stop, server_ready, client_ready = ctx.Event(), ctx.Event(), ctx.Event()
        server = ctx.Process(target=fixture_server, args=(port, server_ready, stop, counters))
        client = None
        try:
            server.start()
            self.assertTrue(server_ready.wait(15))
            self.assertGreater(port.value, 0)
            client = ctx.Process(target=api_pressure_client,
                                 args=(port.value, client_ready, stop, counters, window))
            client.start()
            self.assertTrue(client_ready.wait(15))
            self.assertNotEqual(client.pid, server.pid)
            self.assertGreater(counters[0], 0)
            self.assertEqual(tuple(counters[14:]), (0, 0, 0, 0))
            window.value = monotonic()
            deadline = monotonic() + 5.
            while monotonic() < deadline and not (counters[14] > 0 and counters[17] > 0):
                sleep(.02)
            frozen, _ = freeze_ingress(counters, window)
            self.assertGreater(frozen[0], 0)
            self.assertEqual(frozen[0], frozen[1])
            self.assertEqual(frozen[2], 0)
            self.assertGreater(frozen[3], 0)
            self.assertTrue(server.is_alive() and client.is_alive())
        finally:
            stop.set()
            for process in (client, server):
                if process is None or process.pid is None:
                    continue
                process.join(8)
                if process.is_alive():
                    process.kill()
                    process.join(5)
                self.assertEqual(process.exitcode, 0)


if __name__ == "__main__":
    unittest.main()
