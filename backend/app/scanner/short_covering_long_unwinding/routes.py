"""Read-only positioning publication API. No strategy computation in FastAPI."""
from datetime import datetime, time as clock_time
import time
from pathlib import Path
from zoneinfo import ZoneInfo

from fastapi import APIRouter, WebSocket
from app.backtesting.nse_2026_holidays import NSE_EQUITY_TRADING_HOLIDAYS_2026, NSE_FNO_TRADING_HOLIDAYS_2026
from app.scanner.vpt_x_reversal_routes import live_generation
from app.scanner.vptx_live_mailbox import SOURCE, read_snapshot
from app.scanner.vptx_live_stream import serve_live
from .live_engine import SYMBOLS, REGIMES
from .notification_stream import STRATEGY
from app.core.live_exchange_calendar import SUPPORTED_YEARS, exchange_is_open
from .live_worker import RESULT_PATH, RESULT_MAX_BYTES

router = APIRouter(prefix="/api/v1/scanner/positioning",tags=["positioning"])
IST = ZoneInfo("Asia/Kolkata")
TELEGRAM_STATUS_PATH=Path("/run/algo-positioning-telegram/status.json")
TELEGRAM_COUNTERS=("sent","pending","unknown","rejected","missed","overflow","disabled",
                   "rate_limited","baseline_skipped","stream_restarts","last_ordinal","coalesced","unconfirmed_suppressed","legacy_pending_cancelled","oi_evidence_rejected")


def telegram_status(now):
    try:
        delivery=read_snapshot(TELEGRAM_STATUS_PATH,max_bytes=8*1024)
        if delivery.get("status") not in ("READY","WAITING_CONFIG","DISABLED"):
            raise ValueError("invalid delivery status")
        stamp=delivery.get("published_at_ms")
        if type(stamp) is not int or stamp<=0:
            raise ValueError("invalid delivery status stamp")
        return {"status":delivery["status"],"configured":delivery.get("configured") is True,
                "stream_attached":delivery.get("stream_attached") is True,
                "status_age_ms":max(0,now-stamp),
                **{k:delivery[k] for k in TELEGRAM_COUNTERS
                   if type(delivery.get(k)) is int and delivery[k]>=0}}
    except (OSError,ValueError,TypeError,KeyError,RecursionError):
        return {"status":"UNAVAILABLE","configured":False}


def market_open(now):
    dt = datetime.fromtimestamp(now/1000,IST)
    return (dt.year in SUPPORTED_YEARS and exchange_is_open("NFO",dt) and dt.date() not in NSE_EQUITY_TRADING_HOLIDAYS_2026
            and dt.date() not in NSE_FNO_TRADING_HOLIDAYS_2026
            and clock_time(9,15)<=dt.time()<clock_time(15,30))


def calendar_status(now):
    return "SUPPORTED_YEAR" if datetime.fromtimestamp(now/1000,IST).year in SUPPORTED_YEARS else "UNVERIFIED_YEAR"


def unavailable():
    now = time.time_ns()//1_000_000
    return {"source":SOURCE,"served_at_ms":now,"runner_status":"UNAVAILABLE",
            "market_open":market_open(now),"calendar_status":calendar_status(now),"scanner_active":False,"time_freshness_gate":False,
            "telegram":telegram_status(now),
            "symbols":[{"underlying":s,"status":"NO_DATA","signal_state":"IDLE",
                        "regimes":{r:{"score":None,"status":"UNAVAILABLE"} for r in REGIMES},
                        "recent_alerts":[]} for s in SYMBOLS],
            "scanner_only":True,"order_routing_enabled":False,"owns_broker_websocket":False}


@router.get("/live")
def live():
    now = time.time_ns()//1_000_000
    try:
        data = read_snapshot(RESULT_PATH,max_bytes=RESULT_MAX_BYTES)
        if (type(data.get("version")) is not int or data["version"]!=1 or data.get("source")!=SOURCE
                or data.get("strategy")!=STRATEGY or data.get("scanner_only") is not True
                or data.get("order_routing_enabled") is not False or data.get("owns_broker_websocket") is not False
                or data.get("time_freshness_gate") is not False
                or not (generation:=live_generation()) or generation!=data.get("generation")
                or type(data.get("published_at_ms")) is not int
                or not isinstance(data.get("symbols"),list) or len(data["symbols"])!=2
                or any(not isinstance(s,dict) or not isinstance(s.get("regimes"),dict)
                       or set(s["regimes"])!=set(REGIMES) or not isinstance(s.get("recent_alerts"),list)
                       or len(s["recent_alerts"])>24 for s in data["symbols"])
                or {s["underlying"] for s in data["symbols"]}!=set(SYMBOLS)):
            raise ValueError("Invalid or retired worker publication")
    except (OSError,ValueError,KeyError,TypeError,RecursionError):
        return unavailable()
    stream=data.pop("notification_stream",None)
    event_faults=stream.get("event_faults") if isinstance(stream,dict) else None
    data["notification_faults"]=event_faults if type(event_faults) is int and event_faults>=0 else None
    data["telegram"]=telegram_status(now)
    status = data.get("input_status")
    # Ages are display diagnostics only. No wall/receipt age can discard
    # accepted market data, expire a setup, or change its calculated score.
    for row in data["symbols"]:
        stamp = row.get("latest_source_ns")
        row["last_tick_age_ms"] = max(0,now-stamp//1_000_000) if type(stamp) is int else None
    from app.scanner.common_daily_context import optional_status_context
    data.update(optional_status_context(now))
    source_stamp = data.get("source_published_at_ms")
    return {**data,"served_at_ms":now,"market_open":market_open(now),"calendar_status":calendar_status(now),
            "runner_status":"AUTO ON" if status=="TRACKING" else status,
            "scanner_active":status in {"TRACKING","PARTIAL_FRAME"},
            "worker_age_ms":max(0,now-data["published_at_ms"]),
            "source_age_ms":max(0,now-source_stamp) if type(source_stamp) is int else None,
            "time_freshness_gate":False,"scanner_only":True,
            "order_routing_enabled":False,"owns_broker_websocket":False}


@router.websocket("/live/ws")
async def live_ws(websocket: WebSocket):
    await serve_live(websocket,live,live_generation,unavailable,hub_name="positioning_live_hub")
