"""Mock-only Playwright regression for both IV indices; no real broker or Telegram calls.
Build and start frontend, then run with IV_URL and optionally CHROMIUM_PATH.
"""
import json
import os
import time
from playwright.sync_api import sync_playwright, expect

URL = os.getenv("IV_URL", "http://127.0.0.1:3100")
PAGE = "iv-skew-flip"
EXPIRIES = {"NIFTY": "2026-12-08", "BANKNIFTY": "2026-12-29"}


def sample(open_market=True, fresh=True):
    now = time.time_ns()
    chains, spot, iv = {}, {}, {}
    for symbol, center, step, radius, key in [
        ("NIFTY", 25700, 50, 6, "NIFTY_WEEKLY"),
        ("BANKNIFTY", 64100, 100, 5, "BANKNIFTY_MONTHLY"),
    ]:
        expiry = EXPIRIES[symbol]
        strikes = [center + i * step for i in range(-radius, radius+1)]
        metrics = [{"token": f"{symbol}-{strike}-{side}", "underlying": symbol,
                    "expiry": expiry, "strike": strike, "option_type": side,
                    "ltp": 100, "oi": 123456789, "volume": 1000, "bid": 99, "ask": 101,
                    "source_timestamp_ns": now, "spot_timestamp_ns": now, "timestamp_ns": now, "fresh": fresh, "oi_timestamp_ns": now,
                    "spot_price": center, "iv": 15 if fresh else None,
                    "iv_source": "ANGEL_ONE" if fresh else None,
                    "iv_timestamp_ns": now if fresh else None,
                    "iv_live": fresh, "oi_live": fresh, "oi_status": "LIVE" if fresh else "LAST",
                    "source_age_ms": 100 if fresh else 190000000}
                   for strike in strikes for side in ("CE", "PE")]
        chains[key] = {"symbol": symbol, "universe_tokens": len(metrics),
                       "option_feed": {"expiry": expiry, "atm_strike": center,
                                       "strikes": strikes, "status": "LIVE" if fresh else "LAST_KNOWN",
                                       "expected_contracts": len(metrics),
                                       "fresh_contracts": len(metrics) if fresh else 0,
                                       "tokens":[row["token"] for row in metrics], "quotes": metrics},
                       "sampler": {"status":"LIVE", "live_metrics": metrics,
                                   "history_persistence":"ENABLED", "history_persisted_count": 400}}
        spot[symbol] = {"price":center, "fresh":fresh, "timestamp_ns":now,
                        "source_age_ms":100 if fresh else 190000000}
        iv[key] = {"status":"LIVE" if fresh else "ERROR",
                   "error_category":None if fresh else "BROKER_NO_DATA",
                   "broker_error_code":None if fresh else "AB9019",
                   "fresh_contracts":len(metrics) if fresh else 0,
                   "expected_contracts":len(metrics)}
    shared = {"enabled":True, "initial_option_bootstrap_done":True,
              "event_transport":{"enabled":True,"lanes":{name:{"status":"RUNNING","oldest_queued_age_ns":0} for name in ("spot","options","futures")}}}
    return {"sampled_at_ms":now//1000000, "market_open":open_market,
            "shared_runner":shared, "runtime":{"status":"RUNNING","health":{"status":"RUNNING","worker_alive":True,"shared_runner_ready":True,"last_refresh_age_ms":100},
            "market_data_connection":{"runner":shared},"spot_feed":{"spot":spot},
            "option_chains":chains,"broker_iv":{"status":"RUNNING","chains":iv},
            "telegram_configured":True,"telegram_delivery":{"status":"READY","worker_alive":True},
            "early_entry_alerts_by_underlying":{symbol:{"state":"WATCH","signals_allowed":False,"alerts":[]} for symbol in EXPIRIES}},
            "page_push_publisher":{"worker_alive":True}, "orders_enabled":False}


def run():
    with sync_playwright() as p:
        options = {"headless":True,"args":["--no-sandbox"]}
        if os.getenv("CHROMIUM_PATH"): options["executable_path"] = os.environ["CHROMIUM_PATH"]
        browser = p.chromium.launch(**options)
        page = browser.new_page(viewport={"width":360,"height":800}, is_mobile=True)
        sockets, calls, errors = [], [], []
        page.on("pageerror", lambda error: errors.append(str(error)))
        rest = [True]
        def mock(route):
            url = route.request.url
            if "/iv-skew-flip/status" in url:
                calls.append(time.monotonic())
                if not rest[0]:
                    route.fulfill(status=503, content_type="application/json", body="{}", headers={"Access-Control-Allow-Origin":"*"})
                    return
                body = {"status":"ok", **sample(False,False)}
            elif "/iv-skew-flip/timeseries" in url:
                symbol = "BANKNIFTY" if "BANKNIFTY" in url else "NIFTY"
                body = {"status":"ok","expiry":EXPIRIES[symbol],"data_status":"SPOT_ONLY","observations":[]}
            elif "/iv-skew-flip/history" in url:
                body = {"status":"ok","metrics":[],"expiry":EXPIRIES["BANKNIFTY" if "BANKNIFTY" in url else "NIFTY"]}
            elif "/api/latest-alert" in url:
                body = {"status":"ok","alerts":[]}
            elif url.startswith(URL):
                route.continue_()
                return
            else:
                route.abort()
                return
            route.fulfill(status=200,content_type="application/json",body=json.dumps(body),headers={"Access-Control-Allow-Origin":"*"})
        def frame(data, seq, event="PATCH"):
            return json.dumps({"type":"page_update","page":PAGE,"sequence":seq,"event":event,"data":data})
        def connected(ws):
            sockets.append(ws)
            ws.on_message(lambda msg: ws.send(frame(sample(False,False),0,"SNAPSHOT")) if '"subscribe"' in msg else None)
        page.route("**/*",mock)
        page.route_web_socket("**/ws/page-updates",connected)
        page.route_web_socket("**/ws/dashboard",lambda ws: None)
        page.goto(URL+"/strategies/iv-skew-flip",wait_until="domcontentloaded")
        health = page.get_by_role("region",name="System health")
        expect(health).to_contain_text("MARKET • CLOSED")
        expect(health).to_contain_text("CLOSED • NO BROKER IV")
        expect(page.get_by_text("(13/13)",exact=False).first).to_be_visible()
        expect(page.get_by_text("(11/11)",exact=False).first).to_be_visible()
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "mobile horizontal overflow"
        expect(page.get_by_text("NIFTY Telegram",exact=True)).to_be_visible()
        expect(page.get_by_text("BANKNIFTY Telegram",exact=True)).to_be_visible()
        count = len(calls)
        sockets[-1].send(frame(sample(True,True),1))
        expect(health).to_contain_text("MARKET FEED • LIVE • BOTH INDICES")
        # A corrupt publication cannot poison the monotonic watermark.
        future=sample(True,True)
        future["sampled_at_ms"]+=3600000
        sockets[-1].send(frame(future,2))
        page.wait_for_timeout(100)
        stale=sample(True,True)
        for row in stale["runtime"]["spot_feed"]["spot"].values(): row["timestamp_ns"]-=6_000_000_000
        sockets[-1].send(frame(stale,3))
        expect(health).not_to_contain_text("LIVE • BOTH INDICES")
        page.wait_for_timeout(100)
        stalled=sample(True,True)
        stalled["runtime"]["health"]["last_refresh_age_ms"]=60000
        sockets[-1].send(frame(stalled,4))
        expect(health).not_to_contain_text("LIVE • BOTH INDICES")
        page.wait_for_timeout(100)
        closed=sample(False,False)
        closed["runtime"]["broker_iv"]["chains"]["NIFTY_WEEKLY"]["error_category"]="AUTH_FAILURE"
        sockets[-1].send(frame(closed,5))
        expect(health).to_contain_text("AUTH_FAILURE")
        page.wait_for_timeout(100)
        rolled=sample(True,True)
        rolled["runtime"]["option_chains"]["NIFTY_WEEKLY"]["expiry_selection"]={"selected_expiry":"2026-12-15"}
        sockets[-1].send(frame(rolled,6))
        expect(page.get_by_text("Feed: WAITING",exact=True).first).to_be_visible()
        page.wait_for_timeout(100)
        sockets[-1].send(frame(sample(True,False),7))
        expect(health).not_to_contain_text("LIVE • BOTH INDICES")
        expect(health).to_contain_text("ERROR")
        page.wait_for_timeout(10000)
        expect(health).to_contain_text("MARKET • CLOSED",timeout=5000)
        assert len(calls)>count,"rest recovery did not start after stalled push"
        rest[0]=False
        expect(health).to_contain_text("HEALTH UNKNOWN",timeout=16000)
        sockets[-1].send(frame(sample(True,True),8))
        expect(health).to_contain_text("LIVE • BOTH INDICES",timeout=5000)
        page.set_viewport_size({"width":1280,"height":800})
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "desktop horizontal overflow"
        assert not errors, errors
        browser.close()
        print("PASS: market closed, locked universes, both Telegram indicators, live/stale, future publication rejected, stale worker, auth failure, expiry mismatch, stalled push, REST outage, resumed push, mobile and desktop widths")


if __name__ == "__main__":
    run()
