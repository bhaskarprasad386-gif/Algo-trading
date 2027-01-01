"""Focused service/release gate: no live-owner/recorder IPC, fail-closed proxy."""
from __future__ import annotations

import asyncio
from datetime import datetime
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import httpx
from fastapi import FastAPI

from app.vmi import proxy, scheduler, worker as worker_module
from app.vmi.contracts import SupportedInstrument, SupportedTimeframe
from app.vmi.data_quality import IST, SECOND_NS
from app.vmi.tape_cache import TapeCache, SPOT_KEYS
from app.vmi.worker import VMIWorker
from app.vmi.storage import VMIStore
from app.vmi.vision_provider import VisionProviderRouter, VisionRawResponse

ROOT = Path(__file__).resolve().parents[2]
NOW = int(datetime(2027, 1, 1, 10, 30, 15, tzinfo=IST).timestamp()) * SECOND_NS


def frame(now=NOW, *, generation="generation", enabled=True):
    return {
        "version": 1, "source": "SHARED_INDEX_RUNNER", "enabled": enabled,
        "generation": generation, "published_at_ms": now // 1_000_000,
        "tapes": {
            symbol: {"index": [
                {"key": key, "timestamp_ns": now - SECOND_NS,
                 "canonical_ns": now - SECOND_NS, "sequence": 1, "price": 25000,
                 "volume": 1234}
            ]} for symbol, key in SPOT_KEYS.items()
        },
    }


class TapeTests(unittest.TestCase):
    def test_atomic_snapshot_only_and_no_recorder_connection(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            tape = root / "tape.json"
            recorder = root / "recorder.sqlite3"
            # A locked recorder cannot delay or prevent the VMI cache.
            writer = sqlite3.connect(recorder)
            writer.execute("CREATE TABLE evidence(n)")
            writer.commit()
            writer.execute("BEGIN EXCLUSIVE")
            writer.execute("INSERT INTO evidence VALUES (1)")
            try:
                tape.write_text(json.dumps(frame()))
                real_connect = sqlite3.connect
                opened = []
                def trace(path, *args, **kwargs):
                    opened.append(Path(path))
                    return real_connect(path, *args, **kwargs)
                with patch("app.vmi.tape_cache.sqlite3.connect", side_effect=trace):
                    cache = TapeCache(root / "vmi.sqlite3", tape)
                try:
                    self.assertEqual(set(cache.refresh(NOW)), set(SPOT_KEYS))
                    cache.refresh(NOW)
                    tape.write_text(json.dumps(frame(generation="reconnect")))
                    cache.refresh(NOW)
                    for instrument in SupportedInstrument:
                        ticks, deriv = cache.load(instrument, SupportedTimeframe.M5, NOW)
                        self.assertEqual(len(ticks), 1)
                        self.assertIsNone(ticks[0].volume)
                        self.assertFalse(deriv.available)
                    self.assertEqual(opened, [root / "vmi.sqlite3"])
                    tape.write_text(json.dumps(frame(enabled=False)))
                    self.assertEqual(cache.refresh(NOW), {})
                    tape.write_text(json.dumps(frame(NOW - 8 * SECOND_NS)))
                    self.assertEqual(cache.refresh(NOW), {})
                finally:
                    cache.close()
                writer.commit()
                self.assertEqual(writer.execute("SELECT n FROM evidence").fetchone(), (1,))
            finally:
                writer.close()

    def test_worker_no_default_market_db_or_cache_fallback(self):
        worker = VMIWorker(store=None, vision_router=None)
        ticks, deriv = worker._load_market_ticks(SupportedInstrument.NIFTY, SupportedTimeframe.M5, NOW)
        self.assertEqual(ticks, [])
        self.assertFalse(deriv.available)


class SchedulerTests(unittest.IsolatedAsyncioTestCase):
    async def test_producer_defer_retry_dedup_closed_and_stale(self):
        class Store:
            def prune_expired(self, **kw):
                pass
        class Worker:
            store = Store()
            jobs = []
            def enqueue_auto(self, job):
                self.jobs.append(job)
                return True
        class Cache:
            calls = 0
            fresh = True
            def refresh(self, now):
                self.calls += 1
                return {symbol: now - SECOND_NS if self.fresh else now - 600 * SECOND_NS
                        for symbol in SPOT_KEYS}
        worker, cache = Worker(), Cache()
        service = scheduler.VMIScheduler(worker, cache)
        with patch.object(scheduler.settings, "VMI_ENABLED", True), \
             patch.object(scheduler.settings, "VMI_AUTO_ENABLED", True), \
             patch.object(scheduler, "read_system_pressure", return_value=(True, {})):
            await service.tick(NOW)
            self.assertEqual(cache.calls, 0)
            self.assertEqual(service.skip_reason, "SYSTEM_PRESSURE")
        with patch.object(scheduler.settings, "VMI_ENABLED", True), \
             patch.object(scheduler.settings, "VMI_AUTO_ENABLED", True), \
             patch.object(scheduler, "read_system_pressure", return_value=(False, {})):
            await service.tick(NOW)
            self.assertEqual(len(worker.jobs), 4)
            self.assertEqual({job.instrument.value for job in worker.jobs}, set(SPOT_KEYS))
            await service.tick(NOW + SECOND_NS)
            self.assertEqual(len(worker.jobs), 4)
            cache.fresh = False
            await service.tick(NOW + 300 * SECOND_NS)
            self.assertEqual(len(worker.jobs), 4)
            self.assertEqual(service.skip_reason, "NO_FRESH_TAPE")
            await service.tick(NOW + 8 * 3600 * SECOND_NS)
            self.assertEqual(service.skip_reason, "MARKET_CLOSED")
            self.assertEqual(len(worker.jobs), 4)


class EndToEndTests(unittest.IsolatedAsyncioTestCase):
    async def test_scheduler_to_validated_ai_records_both_symbols(self):
        class Provider:
            name = "gemini"
            model = "mock"
            async def analyze(self, request):
                return VisionRawResponse(
                    provider="gemini", model="mock", model_version="test",
                    payload={"summary": "Research-only structure observation.",
                             "bias": "NEUTRAL", "confidence_score": 0.5,
                             "uncertainty_notes": "Mock provider; no forecast.",
                             "pattern_candidates": [], "supporting_evidence": {}},
                    latency_ms=1,
                )
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            tape = root / "tape.json"
            now = int(datetime(2027, 1, 1, 12, 0, 15, tzinfo=IST).timestamp()) * SECOND_NS
            published = frame(now)
            # Exchange timestamps across 30 full 5m candles, no fabricated bars.
            for symbol, key in SPOT_KEYS.items():
                published["tapes"][symbol]["index"] = [
                    {"key": key, "timestamp_ns": now - i * 60 * SECOND_NS,
                     "canonical_ns": now - i * 60 * SECOND_NS, "sequence": i,
                     "price": 25000 + i * 0.1}
                    for i in range(160)
                ]
            tape.write_text(json.dumps(published))
            cache = TapeCache(root / "cache.sqlite3", tape)
            store = VMIStore(db_path=root / "results.sqlite3", upload_dir=root / "uploads",
                             chart_dir=root / "charts")
            worker = VMIWorker(store=store, vision_router=VisionProviderRouter(primary=Provider()),
                               tick_loader=cache.load)
            auto = scheduler.VMIScheduler(worker, cache)
            try:
                with patch.object(scheduler.settings, "VMI_ENABLED", True), \
                     patch.object(scheduler.settings, "VMI_AUTO_ENABLED", True), \
                     patch.object(scheduler.settings, "GEMINI_API_KEY", "mock-key-not-used"), \
                     patch.object(scheduler, "read_system_pressure", return_value=(False, {})), \
                     patch.object(worker_module, "read_system_pressure", return_value=(False, {})):
                    await auto.tick(now)
                    self.assertEqual(auto.enqueued, 4)
                    # Use a deterministic clock rather than real market time in
                    # the worker's chart calculation, not a patched provider.
                    original = worker.run_auto_analysis
                    async def anchored(**kw):
                        return await original(**kw, now_ns=now)
                    worker.run_auto_analysis = anchored
                    worker.start()
                    await asyncio.wait_for(worker._auto_queue.join(), timeout=15)
                    self.assertEqual(worker.status()["completed_auto_ai"], 2)
                    saved = store.list_analyses()
                    ai_results = [r for r in saved if r.provider.provider == "gemini"]
                    self.assertEqual({r.instrument for r in ai_results}, set(SupportedInstrument))
                    self.assertTrue(all(r.research_only for r in saved))
            finally:
                await worker.stop()
                store.close()
                cache.close()


class ProxyTests(unittest.IsolatedAsyncioTestCase):
    async def test_unavailable_service_never_falls_back_and_slots_released(self):
        app = FastAPI()
        app.include_router(proxy.router)
        with tempfile.TemporaryDirectory() as tmp, \
             patch.object(proxy, "VMI_SOCKET", str(Path(tmp) / "absent.sock")), \
             patch.object(proxy.settings, "VMI_ENABLED", True):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                res = await client.get("/api/v1/vmi/status")
                self.assertEqual(res.status_code, 503)
                self.assertEqual(proxy._inflight["GET"], 0)
                res = await client.get("/api/v1/vmi/not-an-endpoint")
                self.assertEqual(res.status_code, 404)
                res = await client.post("/api/v1/vmi/manual/upload",
                                        headers={"content-length": str(proxy.MAX_UPLOAD_BODY + 1)})
                self.assertEqual(res.status_code, 413)
                self.assertEqual(proxy._inflight["POST"], 0)

    async def test_proxy_forwards_authenticated_request_and_response(self):
        app = FastAPI()
        app.include_router(proxy.router)
        async def handle(req):
            self.assertEqual(req.url.path, "/api/v1/vmi/manual/upload")
            self.assertEqual(req.headers["authorization"], "Bearer mock")
            self.assertEqual(await req.aread(), b"mock multipart payload")
            return httpx.Response(200, json={"research_only": True})
        with patch.object(proxy.settings, "VMI_ENABLED", True), \
             patch.object(proxy.httpx, "AsyncHTTPTransport", return_value=httpx.MockTransport(handle)):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                res = await client.post("/api/v1/vmi/manual/upload",
                                        headers={"Authorization": "Bearer mock"},
                                        content=b"mock multipart payload")
                self.assertEqual(res.status_code, 200)
                self.assertEqual(res.json(), {"research_only": True})
                self.assertEqual(proxy._inflight["POST"], 0)

    async def test_proxy_success_uses_private_unix_socket(self):
        app = FastAPI()
        app.include_router(proxy.router)
        with tempfile.TemporaryDirectory() as tmp:
            sock = str(Path(tmp) / "vmi.sock")
            seen = []
            async def handle(reader, writer):
                try:
                    request = await reader.readuntil(b"\r\n\r\n")
                    seen.append(request)
                    body = b'{"isolated_service":true}'
                    writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                                 + b"Content-Length: " + str(len(body)).encode()
                                 + b"\r\nConnection: close\r\n\r\n" + body)
                    await writer.drain()
                finally:
                    writer.close()
                    await writer.wait_closed()
            try:
                server = await asyncio.start_unix_server(handle, path=sock)
            except PermissionError:
                self.skipTest("sandbox prohibits creating Unix sockets; exercise on CI/VPS")
            try:
                with patch.object(proxy, "VMI_SOCKET", sock), \
                     patch.object(proxy.settings, "VMI_ENABLED", True):
                    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                                 base_url="http://test") as client:
                        response = await client.get("/api/v1/vmi/status",
                                                    headers={"Authorization": "Bearer mock"})
                        self.assertEqual(response.status_code, 200)
                        self.assertEqual(response.json(), {"isolated_service": True})
                        self.assertIn(b"GET /api/v1/vmi/status", seen[0])
                        self.assertIn(b"authorization: bearer mock", seen[0].lower())
            finally:
                server.close()
                await server.wait_closed()

    async def test_capacity_never_waits_and_releases_on_cancel(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def holder():
            async with proxy._slot("POST"):
                entered.set()
                await release.wait()

        task = asyncio.create_task(holder())
        await entered.wait()
        try:
            from fastapi import HTTPException
            with self.assertRaises(HTTPException) as raised:
                async with proxy._slot("POST"):
                    self.fail("must fail immediately")
            self.assertEqual(raised.exception.status_code, 503)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self.assertEqual(proxy._inflight["POST"], 0)


class DeploymentTests(unittest.TestCase):
    def test_independent_cgroup_and_no_feed_lifespan_worker(self):
        main = (ROOT / "backend/app/main.py").read_text()
        self.assertIn("from app.vmi.proxy import router as vmi_router", main)
        self.assertNotIn("get_vmi_worker", main)
        self.assertNotIn("shutdown_vmi_runtime", main)
        unit = (ROOT / "deploy/algo-vmi.service").read_text()
        for line in ("DynamicUser=yes", "CPUQuota=25%", "MemoryMax=512M", "IOWeight=10",
                     "ProtectSystem=strict", "RuntimeDirectoryMode=0700",
                     "InaccessiblePaths=-/opt/Algo-Trading/backend/.env"):
            self.assertIn(line, unit)
        self.assertNotIn("PartOf=algo-trading", unit)
        self.assertNotIn("Requires=algo-trading", unit)
        self.assertIn("restart --no-block algo-vmi.service",
                      (ROOT / "deploy/bootstrap-vps.sh").read_text())
        self.assertIn("stop algo-vmi.service", (ROOT / "deploy/rollback-vps.sh").read_text())


if __name__ == "__main__":
    unittest.main()
