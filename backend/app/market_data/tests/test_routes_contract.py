from fastapi.testclient import TestClient

from app.main import app, _summarize_primary_exchange_feed


def test_health_liveness_endpoint_is_independent_of_database_readiness(monkeypatch):
    def fail_database_probe():
        raise AssertionError("liveness must not touch the database")

    monkeypatch.setattr("app.main.check_database", fail_database_probe)
    client = TestClient(app)
    response = client.get("/health/live")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"
    assert "database" not in response.json()


def test_health_endpoint_contract():
    client = TestClient(app)
    response = client.get("/health")
    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] == "ok"
    assert "database" in payload


def test_runtime_feed_health_does_not_let_unrelated_exchange_mask_missing_nse_nfo():
    summary = _summarize_primary_exchange_feed({
        "ticks_received": 1000,
        "last_exchange_tick_received_age_seconds_by_exchange_type": {"3": 0.2, "4": 0.1},
    })
    assert summary["status"] == "WAITING_FOR_PRIMARY_EXCHANGE_TICKS"
    assert summary["age_seconds"] is None
    assert summary["exchange_freshness"]["NSE"]["status"] == "NO_DATA"
    assert summary["exchange_freshness"]["NFO"]["status"] == "NO_DATA"


def test_runtime_feed_health_uses_oldest_required_exchange_age():
    summary = _summarize_primary_exchange_feed({
        "ticks_received": 1000,
        "last_exchange_tick_received_age_seconds_by_exchange_type": {"1": 0.5, "2": 2.4, "3": 0.1},
    })
    assert summary["status"] == "LIVE"
    assert summary["age_seconds"] == 2.4
    assert summary["exchange_freshness"]["NSE"]["status"] == "LIVE"
    assert summary["exchange_freshness"]["NFO"]["status"] == "LIVE"


def test_runtime_feed_health_marks_a_stale_required_exchange():
    summary = _summarize_primary_exchange_feed({
        "ticks_received": 1000,
        "last_exchange_tick_received_age_seconds_by_exchange_type": {"1": 0.2, "2": 8.0},
    })
    assert summary["status"] == "STALE"
    assert summary["age_seconds"] == 8.0
    assert summary["exchange_freshness"]["NFO"]["status"] == "STALE"


def test_untrusted_workers_dev_origin_is_not_allowed_by_cors():
    client = TestClient(app)
    response = client.get("/health", headers={"Origin": "https://untrusted-project.workers.dev"})
    assert response.status_code == 200
    assert "access-control-allow-origin" not in response.headers


def test_vercel_origin_remains_allowed_by_cors():
    client = TestClient(app)
    response = client.get("/health", headers={"Origin": "https://algo-trading.vercel.app"})
    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == "https://algo-trading.vercel.app"


def test_slow_readiness_does_not_block_async_liveness(monkeypatch):
    import asyncio
    from threading import Event
    import app.main as main

    entered, release = Event(), Event()

    def blocking_probe(**_kwargs):
        entered.set()
        assert release.wait(timeout=2.0)

    monkeypatch.setattr(main, "database_pool_snapshot", lambda: {"saturated": False})
    monkeypatch.setattr(main, "check_database_bounded", blocking_probe)

    async def scenario():
        readiness = asyncio.create_task(main.health_check())
        try:
            # Poll asynchronously: an inline probe would block the loop until
            # its timeout and readiness would finish before this assertion.
            deadline = asyncio.get_running_loop().time() + 1.0
            while not entered.is_set() and asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(0.005)
            assert entered.is_set()
            assert not readiness.done()
            live = await asyncio.wait_for(main.health_liveness_check(), timeout=0.2)
            assert live["status"] == "ok"
            assert not readiness.done()
        finally:
            release.set()
            result = await readiness
        assert result["status"] == "ok"

    asyncio.run(scenario())
