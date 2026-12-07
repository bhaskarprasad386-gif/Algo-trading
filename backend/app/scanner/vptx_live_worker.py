"""Resource-isolated VPT-X live scanner. No broker, database or order imports."""
from __future__ import annotations

from collections import deque
from datetime import datetime, time as clock_time
from math import isfinite
from pathlib import Path
import os
import socket
import time
from zoneinfo import ZoneInfo

from app.backtesting.nse_2026_holidays import NSE_EQUITY_TRADING_HOLIDAYS_2026, NSE_FNO_TRADING_HOLIDAYS_2026
from app.scanner.vpt_x_reversal_engine import evaluate_vptx, MIN_TICKS, MAX_AGE_MS, MAX_TICK_GAP_MS
from app.scanner.vptx_early_entry import early_candidates, ARM_MAX_MS, ENTRY_MAX_MS, MAX_ENTRY_SOURCE_AGE_MS
from app.scanner.vptx_live_mailbox import FEED_PATH, RESULT_PATH, SOURCE, fresh, read_snapshot, write_snapshot

SYMBOLS = ("NIFTY", "BANKNIFTY")
IST = ZoneInfo("Asia/Kolkata")
MAX_WINDOW_MS = 90_000
MAX_SPREAD_BPS = 10
MAX_PAIRS = 180
SIGNAL_TTL_MS = 45_000
MAX_RECENT_ALERTS = 24


def market_open(now_ms: int) -> bool:
    dt = datetime.fromtimestamp(now_ms / 1000, IST)
    return (dt.weekday() < 5 and dt.date() not in NSE_EQUITY_TRADING_HOLIDAYS_2026
            and dt.date() not in NSE_FNO_TRADING_HOLIDAYS_2026
            and clock_time(9, 15) <= dt.time() < clock_time(15, 30))


def number(value):
    return value if type(value) in (int, float) and isfinite(value) else None


def timestamp(row):
    value = row.get("timestamp_ns")
    return value // 1_000_000 if type(value) is int and value > 0 else None


def valid_latest(row, now_ms):
    stamp, received, price = timestamp(row), row.get("received_ns"), number(row.get("price"))
    return bool(stamp is not None and 0 <= now_ms - stamp <= MAX_AGE_MS
                and type(received) is int and 0 <= now_ms - received // 1_000_000 <= MAX_AGE_MS
                and price is not None and price > 0 and row.get("key") and row.get("session"))


def quote_valid(row):
    price, bid, ask, bq, aq, vol = (number(row.get(k)) for k in
                                    ("price", "bid", "ask", "bid_qty", "ask_qty", "volume"))
    return (all(v is not None for v in (price, bid, ask, bq, aq, vol))
            and price > 0 and 0 < bid <= ask and bq > 0 and aq > 0 and vol >= 0
            and (ask - bid) / price * 10_000 <= MAX_SPREAD_BPS)


def same_epoch_suffix(rows, now_ms, *, quote=False):
    """Keep only continuous source-time observations from current contract/session.

    Same millisecond updates collapse to the last observed cumulative volume.
    Missing quotes, volume resets and source gaps reset the warm-up window.
    """
    if not rows or not valid_latest(rows[-1], now_ms):
        return []
    latest = rows[-1]
    epoch = (latest["key"], latest["session"])
    unique = {}
    for row in reversed(rows[-MAX_PAIRS:]):
        stamp = timestamp(row)
        if ((row.get("key"), row.get("session")) != epoch or stamp is None
                or not 0 <= now_ms - stamp <= MAX_WINDOW_MS
                or number(row.get("price")) is None or row["price"] <= 0
                or (quote and not quote_valid(row))):
            break
        if unique:
            later = last_stamp
            if stamp > later or later - stamp > MAX_TICK_GAP_MS:
                break
            if quote and row["volume"] > unique[later]["volume"]:
                break
        unique.setdefault(stamp, row)
        last_stamp = stamp
    return [unique[key] for key in sorted(unique)]


def classified_ticks(rows):
    """Conservative signed traded-volume proxy, not actual exchange aggressor flags.

    Angel's cumulative day volume is differenced; only trades at/through the
    previous touch or directional price moves outside the previous midpoint
    are classified. Unclassified volume is not manufactured from book size.
    """
    ticks = []
    total, classified = 0, 0
    for prev, row in zip(rows, rows[1:]):
        delta = row["volume"] - prev["volume"]
        midpoint = (prev["bid"] + prev["ask"]) / 2
        price = row["price"]
        buy = delta if price >= prev["ask"] and price > midpoint else 0
        sell = delta if price <= prev["bid"] and price < midpoint else 0
        if not buy and not sell:
            buy = delta if price > prev["price"] and price > midpoint else 0
            sell = delta if price < prev["price"] and price < midpoint else 0
        total += delta
        classified += buy + sell
        ticks.append({"timestamp_ms": timestamp(row), "price": price,
                      "bid": row["bid"], "ask": row["ask"], "bid_qty": row["bid_qty"],
                      "ask_qty": row["ask_qty"], "buy_volume": buy, "sell_volume": sell})
    return ticks, classified / total if total > 0 else 0.0


def layers(rows, spot, ticks, metrics, coverage):
    last, first = rows[-1], rows[0]
    recent = rows[-min(len(rows), 8):]
    def depth(row):
        return row["bid_qty"] + row["ask_qty"]
    min_depth = min(depth(row) for row in recent)
    oi0, oi1 = number(first.get("oi")), number(last.get("oi"))
    basis = last["price"] - spot[-1]["price"]
    prev_basis = first["price"] - spot[0]["price"]
    return {
        "liquidity_vacuum": {"quality": "QUOTE_PROXY", "depth_depletion": round(1 - min_depth / max(depth(row) for row in recent), 4)},
        "book_resiliency": {"quality": "QUOTE_PROXY", "depth_refill_ratio": round(depth(last) / min_depth, 4)},
        "persistence": {"quality": "INFERRED_FLOW", "buy_bursts": sum(t["buy_volume"] > 0 for t in ticks[-8:]),
                        "sell_bursts": sum(t["sell_volume"] > 0 for t in ticks[-8:])},
        "flow_toxicity": {"quality": "PROXY_ONLY", "spread_bps": round((last["ask"] - last["bid"]) / last["price"] * 10000, 3),
                          "classified_volume_ratio": round(coverage, 4), "flow_delta": metrics["flow_delta"]},
        "positioning": {"quality": "FUTURES_ONLY", "oi_change": oi1 - oi0 if oi0 is not None and oi1 is not None else None,
                        "basis": round(basis, 3), "basis_change": round(basis - prev_basis, 3)},
        "cross_market": {"quality": "SPOT_FUTURES_ONLY", "spot_change": round(spot[-1]["price"] - spot[0]["price"], 3),
                         "futures_change": round(last["price"] - first["price"], 3)},
        "control_transfer": {"quality": "INFERRED_FLOW", "buy_flip": metrics["buy_flip"], "sell_flip": metrics["sell_flip"],
                             "buy_impact_decay": metrics["buy_impact_decay"], "sell_impact_decay": metrics["sell_impact_decay"]},
    }


class LiveScanner:
    def __init__(self):
        self.epoch = {}
        self.last_processed = {}
        self.previous = {}
        self.states = {}
        self.recent_alerts = {}
        self.evaluations = {symbol: 0 for symbol in SYMBOLS}

    def reset(self, symbol):
        self.epoch.pop(symbol, None)
        self.last_processed.pop(symbol, None)
        self.previous.pop(symbol, None)
        self.states.pop(symbol, None)
        self.recent_alerts.pop(symbol, None)

    def waiting(self, symbol, status, reason, *, tick_count=0, quote_age_ms=None, feed_connected=False):
        self.reset(symbol)
        return {"underlying": symbol, "status": status, "reason": reason, "tick_count": tick_count,
                "quote_age_ms": quote_age_ms, "feed_connected": feed_connected, "candidates": [], "recent_alerts": [],
                "evaluations": self.evaluations[symbol]}

    def _lifecycle(self, symbol, candidate, now_ms, stamp):
        side = 1 if candidate["direction"] == "BUY" else -1
        key = (candidate["pattern"], candidate["direction"])
        store = self.states.setdefault(symbol, {})
        prior = store.get(key)
        state = "WATCH"
        anchor = None
        entry_at = None
        entry_price = None
        current = side * candidate["price"]
        fresh_entry = 0 <= now_ms - stamp <= MAX_ENTRY_SOURCE_AGE_MS
        if prior and prior["status"] in {"ARMED", "TRIGGERED", "EXPANSION"}:
            anchor = prior["anchor"]
            entry_at, entry_price = prior.get("entry_at_ms"), prior.get("entry_price")
            breached = current <= side * anchor["invalidation_price"]
            late = current > side * anchor["entry_limit"]
            if breached:
                state = "INVALIDATED"
            elif prior["status"] in {"TRIGGERED", "EXPANSION"}:
                if stamp - entry_at >= SIGNAL_TTL_MS:
                    state = "EXPIRED"
                elif late or now_ms - entry_at >= ENTRY_MAX_MS or prior["status"] == "EXPANSION":
                    state = "EXPANSION"
                else:
                    state = "TRIGGERED"
            elif late or now_ms - anchor["armed_at_ms"] > ARM_MAX_MS:
                state = "MISSED"
            elif (candidate["control_shift"] and fresh_entry
                  and stamp > anchor["armed_at_ms"]
                  and current > side * anchor["micro_pivot"] + .25 * anchor["unit"]):
                state = "TRIGGERED"
                entry_at, entry_price = stamp, candidate["price"]
            else:
                state = "ARMED"
        elif prior and prior["status"] in {"INVALIDATED", "EXPIRED", "MISSED"} and (
                candidate["setup_ready"] or candidate["control_shift"]):
            state = prior["status"]
            anchor = prior.get("anchor")
            entry_at, entry_price = prior.get("entry_at_ms"), prior.get("entry_price")
        elif candidate["setup_ready"] and fresh_entry:
            # A setup first observed only after opposing flow already took
            # control is not an observed PRE-ARM. Never fabricate a prior alert.
            if candidate["control_shift"]:
                state = "MISSED"
            else:
                state = "ARMED"
                anchor = {k: candidate[k] for k in ("micro_pivot", "entry_limit",
                          "extreme_price", "invalidation_price", "unit")}
                anchor["armed_at_ms"] = stamp
        started = prior["started_ms"] if prior and prior["status"] == state else now_ms
        signal_id = prior["signal_id"] if prior and prior["status"] == state else f"{symbol}:{key[0]}:{key[1]}:{stamp}:{state}"
        item = {**candidate, "status": state, "trigger_ready": state == "TRIGGERED",
                "underlying": symbol, "anchor": anchor, "entry_at_ms": entry_at,
                "entry_price": entry_price, "armed_at_ms": anchor["armed_at_ms"] if anchor else None,
                "stage": {"ARMED": "PRE_ARM", "TRIGGERED": "EARLY_ENTRY", "MISSED": "EXPANSION"}.get(state, state),
                "signal_id": signal_id, "last_price": candidate["price"],
                "invalidation_price": anchor["invalidation_price"] if anchor else candidate["invalidation_price"],
                "micro_pivot": anchor["micro_pivot"] if anchor else candidate["micro_pivot"],
                "entry_limit": anchor["entry_limit"] if anchor else candidate["entry_limit"],
                "started_ms": started,
                "updated_at": datetime.fromtimestamp(stamp / 1000, IST).isoformat(),
                "source": SOURCE, "flow_quality": "INFERRED_TRADE_VOLUME"}
        if state in {"ARMED", "TRIGGERED"} and (not prior or prior["status"] != state):
            # Keep only actual causal transitions. Snapshots/heartbeats never
            # emit a new alert for the same state. History is deliberately
            # cleared on tape/session/generation reset and is never an entry.
            history = self.recent_alerts.setdefault(symbol, deque(maxlen=MAX_RECENT_ALERTS))
            if not any(event["signal_id"] == signal_id for event in history):
                history.append({"signal_id": signal_id, "underlying": symbol,
                                "pattern": item["pattern"], "direction": item["direction"],
                                "status": state, "source_at_ms": stamp, "observed_at_ms": now_ms,
                                "reference_price": item["price"], "micro_pivot": item["micro_pivot"],
                                "entry_limit": item["entry_limit"]})
        store[key] = item
        return item

    def evaluate_symbol(self, symbol, bundle, frame, now_ms):
        raw_fut, raw_spot = bundle.get("future", []), bundle.get("index", [])
        quote_age = now_ms - timestamp(raw_fut[-1]) if raw_fut and timestamp(raw_fut[-1]) is not None else None
        if not raw_fut or not raw_spot or not all(valid_latest(rows[-1], now_ms) for rows in (raw_fut, raw_spot)):
            return self.waiting(symbol, "NO_LIVE_TICKS", "SPOT_OR_FUTURES_NOT_FRESH", quote_age_ms=quote_age)
        # Require the two sockets to belong to the same provider-manager
        # process, but allow independent reconnect generations.
        fut_session, spot_session = raw_fut[-1]["session"], raw_spot[-1]["session"]
        if fut_session.rsplit(":", 3)[0] != spot_session.rsplit(":", 3)[0]:
            return self.waiting(symbol, "WARMING_UP", "PROVIDER_EPOCH_MISMATCH", quote_age_ms=quote_age)
        epoch = (frame["generation"], raw_fut[-1]["key"], fut_session, raw_spot[-1]["key"], spot_session)
        if self.epoch.get(symbol) != epoch:
            self.reset(symbol)
            self.epoch[symbol] = epoch
        fut, spot = same_epoch_suffix(raw_fut, now_ms, quote=True), same_epoch_suffix(raw_spot, now_ms)
        ticks, coverage = classified_ticks(fut)
        if len(ticks) < MIN_TICKS or len(spot) < 2 or coverage < .6:
            return self.waiting(symbol, "WARMING_UP", "CONTIGUOUS_LIQUID_TAPE_OR_CLASSIFIED_FLOW_REQUIRED",
                                tick_count=len(ticks), quote_age_ms=quote_age, feed_connected=True)
        # Align optional spot comparison with the actual futures measurement interval.
        spot = [row for row in spot if timestamp(row) >= timestamp(fut[0]) - MAX_TICK_GAP_MS
                and timestamp(row) <= timestamp(fut[-1]) + MAX_TICK_GAP_MS]
        if (len(spot) < 2 or abs(timestamp(spot[-1]) - timestamp(fut[-1])) > MAX_TICK_GAP_MS
                or abs(timestamp(spot[0]) - timestamp(fut[0])) > MAX_TICK_GAP_MS):
            return self.waiting(symbol, "WARMING_UP", "SPOT_ALIGNMENT_REQUIRED", tick_count=len(ticks),
                                quote_age_ms=quote_age, feed_connected=True)
        stamp = ticks[-1]["timestamp_ms"]
        if stamp < self.last_processed.get(symbol, stamp):
            return self.waiting(symbol, "WARMING_UP", "SOURCE_TIMESTAMP_REGRESSION",
                                tick_count=len(ticks), quote_age_ms=quote_age, feed_connected=True)
        if self.last_processed.get(symbol) == stamp:
            result = self.previous[symbol]
            # Idle ticks cannot extend a trigger's lifetime.
            for signal in result["candidates"]:
                if signal["status"] in {"ARMED", "TRIGGERED", "EXPANSION"}:
                    replacement = self._lifecycle(symbol, signal, now_ms, stamp)
                    signal.update(replacement)
            return {**result, "quote_age_ms": quote_age, "spot_age_ms": now_ms - timestamp(raw_spot[-1]),
                    "recent_alerts": list(self.recent_alerts.get(symbol, ()))}
        result = evaluate_vptx({"underlying": symbol, "ticks": ticks}, now_ms=now_ms)
        if result["status"] != "EVALUATED":
            return self.waiting(symbol, "WARMING_UP", result.get("reason"), tick_count=len(ticks),
                                quote_age_ms=quote_age, feed_connected=True)
        metrics = result["features"]
        early = early_candidates(ticks)
        if not early:
            return self.waiting(symbol, "WARMING_UP", "EARLY_WINDOW_REQUIRED", tick_count=len(ticks),
                                quote_age_ms=quote_age, feed_connected=True)
        candidates = [self._lifecycle(symbol, c, now_ms, stamp) for c in early]
        candidates.sort(key=lambda c: ({"TRIGGERED": 0, "ARMED": 1}.get(c["status"], 2), -c["score"]))
        self.evaluations[symbol] += 1
        result = {"underlying": symbol, "status": "LIVE", "reason": None, "quote_age_ms": quote_age,
                  "tick_count": len(ticks), "feed_connected": True, "evaluations": self.evaluations[symbol],
                  "spot_age_ms": now_ms - timestamp(raw_spot[-1]),
                  "futures_contract": raw_fut[-1]["key"], "futures_expiry": raw_fut[-1].get("expiry"),
                  "spot_price": spot[-1]["price"], "futures_price": fut[-1]["price"],
                  "layers": layers(fut, spot, ticks, metrics, coverage), "candidates": candidates,
                  "recent_alerts": list(self.recent_alerts.get(symbol, ()))}
        self.last_processed[symbol], self.previous[symbol] = stamp, result
        return result

    def step(self, frame, now_ms):
        started = time.monotonic()
        if not market_open(now_ms):
            states = []
            for s in SYMBOLS:
                rows = frame.get("tapes", {}).get(s, {}).get("future", [])
                stamp = timestamp(rows[-1]) if rows else None
                states.append(self.waiting(s, "NO_LIVE_TICKS", "MARKET_CLOSED",
                                           quote_age_ms=now_ms - stamp if stamp is not None and stamp <= now_ms else None))
        elif (not fresh(frame, now_ms) or frame.get("version") != 1 or frame.get("source") != SOURCE
              or frame.get("enabled") is not True or not frame.get("generation")):
            states = [self.waiting(s, "NO_LIVE_TICKS", "SHARED_RUNNER_UNAVAILABLE") for s in SYMBOLS]
        else:
            states = []
            for symbol in SYMBOLS:
                try:
                    states.append(self.evaluate_symbol(symbol, frame.get("tapes", {}).get(symbol, {}), frame, now_ms))
                except (TypeError, ValueError, KeyError, AttributeError, OverflowError, ZeroDivisionError):
                    states.append(self.waiting(symbol, "DEGRADED", "INVALID_SHARED_TAPE"))
        return {"version": 1, "source": SOURCE, "generation": frame.get("generation"),
                "published_at_ms": now_ms, "market_open": market_open(now_ms),
                "processing_ms": round((time.monotonic() - started) * 1000, 3),
                "symbols": states, "scanner_only": True, "order_routing_enabled": False,
                "owns_broker_websocket": False, "subscription_enabled": False}


def notify_systemd(message: str):
    address = os.environ.get("NOTIFY_SOCKET")
    if not address:
        return
    if address.startswith("@"):
        address = "\0" + address[1:]
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sock:
            sock.settimeout(.2)
            sock.sendto(message.encode(), address)
    except OSError:
        # systemd evaluates its own watchdog independently.
        pass


def run(feed_path: Path = FEED_PATH, result_path: Path = RESULT_PATH):
    scanner = LiveScanner()
    first = True
    while True:
        started = time.monotonic()
        try:
            frame = read_snapshot(feed_path)
        except (OSError, ValueError):
            frame = {}
        result = scanner.step(frame, time.time_ns() // 1_000_000)
        write_snapshot(result_path, result)
        notify_systemd("READY=1\nWATCHDOG=1" if first else "WATCHDOG=1")
        first = False
        # Fixed upper cadence; no accumulating work/backlog when overloaded.
        time.sleep(max(.1, .5 - (time.monotonic() - started)))


if __name__ == "__main__":
    run()
