"""Optional real-browser smoke test: run npm run build:next && npm run start first.

Requires Python Playwright and Chromium. All API/broker traffic is mocked.
Usage: DASHBOARD_URL=http://127.0.0.1:3100 python scripts/dashboard-browser-smoke.py
"""
import json
import os
import time
from datetime import datetime, timezone

from playwright.sync_api import sync_playwright, expect


def snapshot(session="OPEN", age=0.1, disconnected=False):
    now = datetime.now(timezone.utc).isoformat()
    groups = ["3:0", "3:1", "3:2"]
    connected = groups[:2] if disconnected else groups
    feed = {
        "active_instruments": 52, "required_socket_group_count": 3, "socket_groups": 3,
        "required_socket_groups": groups, "connected_groups": connected,
        "missing_socket_groups": [], "disconnected_groups": ["3:2"] if disconnected else [],
        "failure_recovery_groups": [], "transport_close_timed_out_groups": [],
        "max_socket_sessions": 3, "routing_assignments_current": True,
        "socket_health_by_group": {group: {"connected": group in connected, "heartbeat_state": "PONG_FRAME_OBSERVED"} for group in groups},
        "subscription_counts_by_group": dict(zip(groups, [27, 23, 2])),
        "broker_session_accounting": {"occupied_upper_bound": 3},
    }
    rows = {}
    for symbol, count in [("NIFTY", 26), ("BANKNIFTY", 22)]:
        for kind, total in [("index", 1), ("future", 1), ("option", count)]:
            rows[f"{symbol}:{kind}"] = {"count": total, "fresh_count": total if age <= 5 else 0, "max_age_seconds": age, "ce_count": total // 2, "pe_count": total // 2}
    spot = {"price": 26000, "age_seconds": age, "timestamp_ns": int((time.time() - age) * 1e9)}
    operations = {
        "schema_version": 1, "checked_at": now,
        "overview": {"market_session": session, "indices": [{"symbol": symbol, "ltp": 26000, "close": 25900, "status": "LIVE" if session == "OPEN" and age <= 5 else "LAST_KNOWN", "quote_cache_age_seconds": age} for symbol in ["NIFTY","BANKNIFTY"]]},
        "runtime_feed": {"status": "CLOSED" if session == "CLOSED" else "LIVE" if age <= 5 else "STALE", "age_seconds": age, "exchange_freshness": {exchange: {"age_seconds": age, "latest_tick_timestamp_ns": spot["timestamp_ns"]} for exchange in ["NSE","NFO"]}},
        "shared_runner": {"enabled": True, "initial_option_bootstrap_done": True, "live_data_ready": True,
            "readiness": {"core_market_data_fresh": age <= 5, "core_market_data_ready": True,
                "option_side_freshness": {"NIFTY": {"CE":{"total":13},"PE":{"total":13}}, "BANKNIFTY":{"CE":{"total":11},"PE":{"total":11}}}},
            "option_quote_coverage": {"fresh": 48 if age <= 5 else 0, "total": 48},
            "lifecycle": {"shared_websocket": feed}, "state": {"accepted_ticks": 100, "max_age_seconds": 5},
            "latest_spots": {"NIFTY":spot,"BANKNIFTY":spot}, "feed_health_by_group": rows,
            "pipeline_observability": {"status":"RUNNING"}},
        "iv_runner": {"health":{"status":"RUNNING"}}, "live_orders":"OFF",
    }
    return {"type":"dashboard_snapshot", "timestamp": now, "operations":operations}


def run():
    with sync_playwright() as p:
        options = {"headless": True, "args": ["--no-sandbox"]}
        if os.getenv("CHROMIUM_PATH"):
            options["executable_path"] = os.environ["CHROMIUM_PATH"]
        browser = p.chromium.launch(**options)
        page = browser.new_page(viewport={"width": 360, "height": 800}, is_mobile=True, device_scale_factor=2)
        sockets = []
        recovery_requests = []
        recovery_available = [True]
        unexpected = []
        def mock(route):
            url = route.request.url
            if "/health/live" in url:
                body = {"status":"ok"}
            elif url.endswith("/health"):
                body = {"status":"ok","database":"connected"}
            elif "/server-diagnostics/api/errors" in url:
                body = {"errors":[],"count":0,"api_process_reachable":True}
            elif "/api/v1/dashboard/operations" in url:
                recovery_requests.append(time.monotonic())
                if not recovery_available[0]:
                    route.fulfill(status=503, content_type="application/json", body="{}", headers={"Access-Control-Allow-Origin":"*"})
                    return
                body = snapshot("CLOSED", 3600)["operations"]
            elif "/api/v1/market-data/" in url:
                unexpected.append(url)
                route.abort()
                return
            elif url.startswith(os.getenv("DASHBOARD_URL", "http://127.0.0.1:3100")):
                route.continue_()
                return
            else:
                route.abort()
                return
            route.fulfill(status=200, content_type="application/json", body=json.dumps(body), headers={"Access-Control-Allow-Origin":"*"})
        def on_socket(ws):
            sockets.append(ws)
            ws.send(json.dumps(snapshot("CLOSED", 3600)))
        page.route("**/*", mock)
        page.route_web_socket("**/ws/dashboard", on_socket)
        page.goto(os.getenv("DASHBOARD_URL", "http://127.0.0.1:3100"), wait_until="networkidle")
        summary = page.get_by_role("region", name="Operations summary")
        expect(summary).to_contain_text("MARKET CLOSED")
        expect(summary).to_contain_text("PUSH LIVE")
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "mobile horizontal overflow"
        page.wait_for_timeout(3000)
        assert not recovery_requests, "REST recovery called while push healthy"
        sockets[-1].send(json.dumps(snapshot("OPEN")))
        expect(summary).to_contain_text("CORE FEED LIVE")
        sockets[-1].send(json.dumps(snapshot("OPEN", 60)))
        expect(summary).to_contain_text("FEED NOT FRESH")
        sockets[-1].send(json.dumps(snapshot("OPEN", 0.1, disconnected=True)))
        expect(summary).to_contain_text("DEGRADED")
        sockets[-1].send(json.dumps({"type":"dashboard_snapshot","timestamp":datetime.now(timezone.utc).isoformat(),"operations":{"status":"UNAVAILABLE"}}))
        expect(summary).to_contain_text("REST FALLBACK", timeout=6000)
        # Reproduce screenshot: push absent for longer than the 6s source expiry.
        page.wait_for_timeout(8500)
        expect(summary).to_contain_text("REST FALLBACK")
        expect(summary).to_contain_text("MARKET CLOSED")
        assert 3 <= len(recovery_requests) <= 5, recovery_requests
        assert all(b-a >= 2.3 for a,b in zip(recovery_requests,recovery_requests[1:])), recovery_requests
        recovery_available[0] = False
        sockets[-1].send(json.dumps({"type":"dashboard_snapshot","timestamp":datetime.now(timezone.utc).isoformat(),"operations":{"status":"UNAVAILABLE"}}))
        expect(summary).to_contain_text("HEALTH UNCONFIRMED", timeout=12000)
        # This is a real telemetry outage, not just a broker transport failure.
        recovery_available[0] = True
        # Fresh push must supersede REST and cancel retries.
        sockets[-1].send(json.dumps(snapshot("OPEN")))
        expect(summary).to_contain_text("CORE FEED LIVE")
        expect(summary).to_contain_text("PUSH LIVE")
        count = len(recovery_requests)
        page.wait_for_timeout(3000)
        assert len(recovery_requests) == count, "REST fallback continued after push recovered"
        page.set_viewport_size({"width": 1280, "height": 800})
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "desktop horizontal overflow"
        assert not unexpected, unexpected
        browser.close()
        print("PASS: closed/live/stale/socket failure/sustained REST fallback/REST outage/push recovery; mobile & desktop widths; zero legacy market-data polls")


if __name__ == "__main__":
    run()
