"""Read-only JSON HTTP responses use one immutable encoding per cache generation."""
import asyncio
import json
import threading
from datetime import datetime, timezone
from time import monotonic

import httpx
import pytest
from fastapi import FastAPI
from fastapi.encoders import jsonable_encoder

from app.core.snapshot_http_response import SnapshotResponsePlane
from app.market_data.dashboard_snapshot_cache import BoundedSnapshotCache, cached_snapshot


def test_wire_cache_preserves_schema_and_encodes_once(monkeypatch):
    cache = BoundedSnapshotCache(ttl_seconds=10, max_stale_seconds=20, encode_http=True)
    original = cache._encode_http_prefix
    calls = []
    encoder_threads = []
    data = {
        "datetime": datetime(2026, 12, 8, tzinfo=timezone.utc),
        "नमस्ते": {"values": [True, None, 10.5], "key": "x"},
        "_snapshot_cache": {"invalid": "source-overridden"},
    }

    def encode(value):
        calls.append(1)
        encoder_threads.append(threading.get_ident())
        return original(value)

    monkeypatch.setattr(cache, "_encode_http_prefix", encode)
    wire = json.loads(cache.get_http_body(lambda: data))
    python_value = cache.get(lambda: pytest.fail("unexpected refresh"))
    assert set(wire) == set(python_value)
    wire.pop("_snapshot_cache")
    python_value.pop("_snapshot_cache")
    assert wire == jsonable_encoder(python_value)
    # Mutating either the factory source or a returned Python copy cannot
    # change the frozen bytes or the next Python snapshot.
    data["नमस्ते"]["values"].append(99)
    python_value["नमस्ते"]["values"].append(88)
    for _ in range(25):
        response = json.loads(cache.get_http_body(lambda: pytest.fail("unexpected refresh")))
        assert response["नमस्ते"]["values"] == [True, None, 10.5]
        assert response["_snapshot_cache"]["refresh_count"] == 1
    assert calls == [1]
    assert encoder_threads[0] != threading.get_ident()


def test_stale_bytes_and_metadata_are_same_generation(monkeypatch):
    from app.market_data import dashboard_snapshot_cache as module

    clock = [100.]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    cache = BoundedSnapshotCache(ttl_seconds=1, max_stale_seconds=3, encode_http=True)
    assert json.loads(cache.get_http_body(lambda: {"generation": 1}))["generation"] == 1
    entered, release = threading.Event(), threading.Event()

    def refresh():
        entered.set()
        assert release.wait(2)
        return {"generation": 2}

    clock[0] += 2
    try:
        stale = json.loads(cache.get_http_body(refresh))
        assert entered.wait(1)
        assert stale["generation"] == 1
        assert stale["_snapshot_cache"]["stale"] is True
        assert stale["_snapshot_cache"]["refreshing"] is True
        assert stale["_snapshot_cache"]["refresh_count"] == 1
        assert stale["_snapshot_cache"]["age_seconds"] == 2
    finally:
        release.set()
    assert cache._refresh_done.wait(2)
    fresh = json.loads(cache.get_http_body(refresh))
    assert fresh["generation"] == 2
    assert fresh["_snapshot_cache"]["stale"] is False
    assert fresh["_snapshot_cache"]["refresh_count"] == 2
    cache.clear()
    empty = json.loads(cache.get_http_body(lambda: {}))
    assert list(empty) == ["_snapshot_cache"]


def test_bad_json_refresh_does_not_publish_new_generation(monkeypatch):
    from app.market_data import dashboard_snapshot_cache as module

    clock = [100.]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    cache = BoundedSnapshotCache(ttl_seconds=1, max_stale_seconds=3, encode_http=True)
    cache.get_http_body(lambda: {"generation": 1})
    clock[0] += 2
    stale = json.loads(cache.get_http_body(lambda: {"invalid": float("nan")}))
    assert stale["generation"] == 1
    assert cache._refresh_done.wait(2)
    clock[0] += 2
    with pytest.raises(ValueError):
        cache.get_http_body(lambda: {"invalid": float("nan")})
    # Recover from an invalid generation without ever serving invalid JSON.
    recovered = json.loads(cache.get_http_body(lambda: {"generation": 2}))
    assert recovered["generation"] == 2
    assert recovered["_snapshot_cache"]["refresh_count"] == 2
    assert recovered["_snapshot_cache"]["refresh_errors"] == 2


def test_http_plane_overload_keeps_liveness_and_other_plane_responsive():
    async def scenario():
        app = FastAPI()
        detail = SnapshotResponsePlane("test-detail", 1)
        overview = SnapshotResponsePlane("test-overview", 1)
        started, release = threading.Event(), threading.Event()
        loop_thread = threading.get_ident()
        worker_threads = []

        @detail.route(app, "/detail")
        @cached_snapshot(ttl_seconds=10, max_stale_seconds=20, encode_http=True)
        def snapshot():
            worker_threads.append(threading.get_ident())
            started.set()
            assert release.wait(3)
            return {"status": "ok", "rows": [{"index": i} for i in range(10_000)]}

        @overview.route(app, "/overview")
        @cached_snapshot(ttl_seconds=10, max_stale_seconds=20, encode_http=True)
        def small():
            return {"status": "ok"}

        @app.get("/health/live")
        async def live():
            return {"status": "ok"}

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            first = asyncio.create_task(client.get("/detail"))
            try:
                deadline = monotonic() + 2
                while not started.is_set() and monotonic() < deadline:
                    await asyncio.sleep(.005)
                assert started.is_set()
                # A stuck snapshot occupies one actual slot; explicit 503,
                # no waiting thread, and independent liveness + overview.
                response = await asyncio.wait_for(client.get("/detail"), .5)
                assert response.status_code == 503
                assert response.json()["code"] == "SNAPSHOT_UNAVAILABLE"
                assert response.headers["retry-after"] == "1"
                assert (await asyncio.wait_for(client.get("/health/live"), .5)).status_code == 200
                assert (await asyncio.wait_for(client.get("/overview"), .5)).status_code == 200
                assert detail.snapshot()["active"] == 1
            finally:
                release.set()
            result = await first
            assert result.status_code == 200
            assert result.headers["content-type"] == "application/json"
            assert len(result.json()["rows"]) == 10_000
            assert worker_threads and worker_threads[0] != loop_thread
            assert snapshot()["rows"][100] == {"index": 100}
            assert detail.snapshot()["active"] == 0
            assert detail.snapshot()["rejected"] == 1
            assert "snapshot" in app.openapi()["paths"]["/detail"]["get"]["operationId"]
    asyncio.run(scenario())


def test_production_snapshot_routes_preserve_their_python_contract(monkeypatch):
    from app import main
    from app.market_data import routes, common_strategy_feed

    fake_shared = {"enabled": False, "state": {}, "lifecycle": {"shared_websocket": {}}}

    class Runner:
        def snapshot(self):
            return fake_shared

        def health_snapshot(self, **kwargs):
            return fake_shared

        def dashboard_spot_snapshot(self):
            return fake_shared

    monkeypatch.setattr(main, "shared_index_market_data_runner", Runner())
    monkeypatch.setattr(main, "iv_skew_flip_runtime", None)
    monkeypatch.setattr(routes, "_shared_index_runner_spot_provider", lambda: fake_shared)
    monkeypatch.setattr(common_strategy_feed, "shared_common_manager_snapshot", lambda: None)
    monkeypatch.setattr(routes._LIVE_PERSISTED_SUMMARY_CACHE, "get",
                        lambda *args: ({
                            name: {"record_count": 0, "instruments": 0, "latest_timestamp_ns": None}
                            for name in ("angelone-live-1s", "angelone-live")
                        }, {"status": "FRESH"}))

    endpoints = {
        "/api/v1/market-data/runtime/health": main.market_data_runtime_health,
        "/api/v1/dashboard/operations": main.dashboard_operations,
        "/api/v1/market-data/live-health": routes.get_live_data_health,
        "/api/v1/market-data/common-feed-health": routes.get_common_feed_health,
        "/api/v1/market-data/overview": routes.get_market_overview,
    }
    for function in endpoints.values():
        function.snapshot_cache.clear()

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app),
                                     base_url="http://test") as client:
            for path, function in endpoints.items():
                response = await client.get(path)
                assert response.status_code == 200, path
                http_value = response.json()
                python_value = jsonable_encoder(function())
                assert http_value.pop("_snapshot_cache")["refresh_count"] == 1
                python_value.pop("_snapshot_cache")
                assert http_value == python_value, path
            metrics = (await client.get("/api/v1/runtime/admission")).json()["read_executors"]
            for group in ("runtime_diagnostics_http", "feed_health_http", "dashboard_http"):
                assert metrics[group]["active"] == 0
                assert metrics[group]["accepted"] >= 1

    try:
        asyncio.run(scenario())
    finally:
        for function in endpoints.values():
            function.snapshot_cache.clear()
