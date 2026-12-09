"""Independent VPT-X Telegram delivery service; no feed/strategy/ORM imports.

The scanner publishes a bounded causal transition ring. This process ingests
it into its own bounded SQLite outbox while a single network worker sends.
An ambiguous POST is never blindly retried: Telegram has no idempotency key.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from hashlib import sha256
import json
import logging
from math import isfinite
import os
from pathlib import Path
import sqlite3
import time
from urllib import error, request
from zoneinfo import ZoneInfo

from app.scanner.vptx_live_mailbox import RESULT_PATH, SOURCE, read_snapshot, write_snapshot

STATUS_PATH = Path("/run/algo-vptx-telegram/status.json")
DB_PATH = Path("/var/lib/algo-vptx-telegram/outbox.sqlite3")
MAX_PENDING = 256
MAX_TERMINAL = 2048
MAX_STREAM = 128
MAX_ATTEMPTS = 4
IST = ZoneInfo("Asia/Kolkata")
SYMBOLS = {"NIFTY", "BANKNIFTY"}
PATTERNS = {"SWING_EXHAUSTION", "COMPRESSION_REVERSAL", "V_REVERSAL"}
logger = logging.getLogger(__name__)


def read_configuration(path):
    try:
        with Path(path).open() as f:
            value = json.load(f)
        enabled = value.get("enabled") is True
        token, chat = str(value.get("token") or "").strip(), str(value.get("chat_id") or "").strip()
        return enabled, token, chat
    except (OSError, ValueError, AttributeError, TypeError):
        return False, "", ""


def valid_event(event, ordinal):
    return (isinstance(event, dict) and type(event.get("ordinal")) is int and event["ordinal"] == ordinal
            and event.get("underlying") in SYMBOLS and event.get("pattern") in PATTERNS
            and event.get("direction") in {"BUY", "SELL"}
            and event.get("status") in {"ARMED", "TRIGGERED"}
            and isinstance(event.get("group_id"), str) and len(event["group_id"]) == 64
            and all(type(event.get(k)) is int and event[k] > 0 for k in ("source_at_ms", "observed_at_ms"))
            and all(type(event.get(k)) in (int, float) and isfinite(event[k])
                    for k in ("reference_price", "micro_pivot", "entry_limit", "invalidation_price")))


def alert_message(events):
    lead = events[0]
    def stamp(key):
        return datetime.fromtimestamp(lead[key]/1000, IST).strftime("%d-%b %H:%M:%S IST")
    stage = "EARLY ENTRY" if lead["status"] == "TRIGGERED" else "PRE-ARM WARNING"
    patterns = sorted({e["pattern"].replace("_", " ") for e in events})
    reversal = "BULLISH REVERSAL" if lead["direction"] == "BUY" else "BEARISH REVERSAL"
    lines = [f"VPT-X REVERSAL | {lead['underlying']} | {lead['direction']} | {stage}",
             "Reversal direction: " + reversal,
             ("Reversal type (watch only): " if lead["status"] == "ARMED" else "Reversal type (early entry): ") + ", ".join(patterns),
             f"Futures reference: {lead['reference_price']:.2f}",
             f"Source: {stamp('source_at_ms')}", f"Observed: {stamp('observed_at_ms')}"]
    for event in sorted(events, key=lambda e: e["pattern"]):
        lines.append(f"{event['pattern'].replace('_', ' ')}: pivot {event['micro_pivot']:.2f} | "
                     f"invalidation {event['invalidation_price']:.2f} | no-chase {event['entry_limit']:.2f}")
    lines.append("Scanner observation; may be delayed in delivery. No order placed.")
    return "\n".join(lines)


class Outbox:
    def __init__(self, path):
        self.db = sqlite3.connect(path, timeout=1)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
          CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS alerts(id TEXT PRIMARY KEY, message TEXT NOT NULL,
            status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0);
        """)
        # A crashed sender may have reached Telegram. Never retry blindly.
        with self.db:
            n = self.db.execute("UPDATE alerts SET status='UNKNOWN' WHERE status='IN_FLIGHT'").rowcount
            self._increment("unknown", n)

    def close(self):
        self.db.close()

    def _get(self, key, default="0"):
        r = self.db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return r[0] if r else default

    def _put(self, key, value):
        self.db.execute("INSERT INTO meta VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        (key, str(value)))

    def _increment(self, key, count=1):
        if count:
            self._put(key, int(self._get(key)) + count)

    def ingest(self, frame, *, configured):
        # Manual snapshot results, foreign or order-enabled frames cannot
        # originate a notification. No elapsed-time gates on observations.
        if (frame.get("version") != 1 or frame.get("source") != SOURCE or
                frame.get("scanner_only") is not True or frame.get("order_routing_enabled") is not False):
            return
        stream = frame.get("notification_stream")
        if not isinstance(stream, dict):
            return
        stream_id, latest, events = stream.get("id"), stream.get("last_ordinal"), stream.get("events")
        if (not isinstance(stream_id, str) or len(stream_id) != 32 or type(latest) is not int or latest < 0
                or not isinstance(events, list) or len(events) > MAX_STREAM or len(events) > latest
                or not all(valid_event(e, i) for i, e in enumerate(events, latest-len(events)+1))):
            return
        with self.db:
            prior_stream = self._get("stream", "")
            if not prior_stream:
                # First installation attaches to the current stream; do not
                # send historical PRE-ARM/entry transitions already on screen.
                self._put("stream", stream_id)
                self._put("ordinal", latest)
                self._increment("baseline_skipped", latest)
                return
            if prior_stream != stream_id:
                # The previous worker's unpublished tail is unknowable. Count
                # stream handovers separately, never claim lossless delivery.
                self._increment("stream_restarts")
            cursor = int(self._get("ordinal")) if prior_stream == stream_id else 0
            if latest <= cursor and prior_stream == stream_id:
                return
            first = latest-len(events)+1
            self._increment("missed", max(0, first-cursor-1))
            # Only explicit terminal evidence for the same frozen arm can
            # retire a warning. Never infer expiry from clock age, absence
            # from a snapshot, or an unrelated pattern's state.
            retired = set()
            symbols = frame.get("symbols", [])
            if isinstance(symbols, list):
                for row in symbols:
                    if not isinstance(row, dict) or not isinstance(row.get("candidates"), list):
                        continue
                    for candidate in row["candidates"]:
                        if not isinstance(candidate, dict) or candidate.get("status") not in ("INVALIDATED","MISSED","EXPIRED") or candidate.get("entry_at_ms") is not None:
                            continue
                        anchor = candidate.get("anchor") or candidate.get("retired_anchor")
                        arm_id = anchor.get("arm_signal_id") if isinstance(anchor, dict) else None
                        if isinstance(arm_id, str) and isinstance(row.get("underlying"), str) and isinstance(candidate.get("pattern"), str) and isinstance(candidate.get("direction"), str):
                            retired.add((row["underlying"],candidate["pattern"],candidate["direction"],arm_id))
            grouped = {}
            for e in events:
                if e["ordinal"] > cursor:
                    grouped.setdefault(e["group_id"], []).append(e)
            pending = self.db.execute("SELECT COUNT(*) FROM alerts WHERE status IN ('PENDING','IN_FLIGHT')").fetchone()[0]
            for group, members in grouped.items():
                if self.db.execute("SELECT 1 FROM alerts WHERE id=?", (group,)).fetchone():
                    continue
                if not configured:
                    self._increment("disabled")
                    continue
                deliverable = [e for e in members if not (
                    e["status"] == "ARMED" and isinstance(e.get("signal_id"), str) and
                    (e["underlying"],e["pattern"],e["direction"],e["signal_id"]) in retired)]
                if not deliverable:
                    self._increment("retired_warnings")
                    continue
                members = deliverable
                if pending >= MAX_PENDING:
                    self._increment("overflow")
                    continue
                self.db.execute("INSERT INTO alerts(id,message,status) VALUES(?,?,'PENDING')",
                                (group, alert_message(members)))
                pending += 1
            self._put("stream", stream_id)
            self._put("ordinal", latest)
            self._prune()

    def _prune(self):
        self.db.execute("""DELETE FROM alerts WHERE rowid IN
            (SELECT rowid FROM alerts WHERE status NOT IN ('PENDING','IN_FLIGHT')
             ORDER BY rowid DESC LIMIT -1 OFFSET ?)""", (MAX_TERMINAL,))

    def bind_configuration(self, configured, token, chat):
        identity = sha256(json.dumps([token, chat]).encode()).hexdigest() if configured else "DISABLED"
        prior = self._get("destination", "")
        if (prior and identity != prior) or not configured:
            self.cancel_pending()
        with self.db:
            self._put("destination", identity)

    def cancel_pending(self):
        with self.db:
            count = self.db.execute("UPDATE alerts SET status='CANCELLED' WHERE status='PENDING'").rowcount
            self._increment("disabled", count)
            self._prune()

    def claim(self, now):
        if now < float(self._get("pause_until")):
            return None
        with self.db:
            item = self.db.execute("SELECT id,message,attempts FROM alerts WHERE status='PENDING' ORDER BY rowid LIMIT 1").fetchone()
            if item:
                self.db.execute("UPDATE alerts SET status='IN_FLIGHT',attempts=attempts+1 WHERE id=?", (item[0],))
            return item

    def finish(self, item, outcome, now):
        ident, _, attempts = item
        status, retry_after = outcome
        with self.db:
            # Only the claimed attempt may finish. A repeated callback or
            # stale callback from a previous attempt cannot alter status/counts.
            if self.db.execute("SELECT 1 FROM alerts WHERE id=? AND status='IN_FLIGHT' AND attempts=?",
                               (ident, attempts+1)).fetchone() is None:
                return
            if status == "RATE_LIMIT":
                self._put("pause_until", now + max(1, retry_after))
                status = "PENDING" if attempts + 1 < MAX_ATTEMPTS else "REJECTED"
                self._increment("rate_limited")
            self.db.execute("UPDATE alerts SET status=? WHERE id=? AND status='IN_FLIGHT'", (status, ident))
            if status != "PENDING":
                self._increment(status.lower())
            self._prune()

    def status(self, enabled, configured, now_ms):
        pending = self.db.execute("SELECT COUNT(*) FROM alerts WHERE status IN ('PENDING','IN_FLIGHT')").fetchone()[0]
        return {"status": "READY" if configured else "WAITING_CONFIG" if enabled else "DISABLED",
                "configured": configured, "published_at_ms": now_ms, "pending": pending,
                "stream_attached": bool(self._get("stream", "")), "last_ordinal": int(self._get("ordinal")),
                **{k: int(self._get(k)) for k in ("sent", "unknown", "rejected", "missed", "overflow", "disabled", "rate_limited", "baseline_skipped", "stream_restarts")}}


def send_message(token, chat_id, message):
    """One definitive delivery attempt. Never expose token or response body."""
    payload = json.dumps({"chat_id": chat_id, "text": message, "disable_web_page_preview": True}).encode()
    req = request.Request(f"https://api.telegram.org/bot{token}/sendMessage", data=payload,
                          headers={"Content-Type": "application/json"}, method="POST")
    try:
        with request.urlopen(req, timeout=5) as response:
            result = json.loads(response.read(65536))
        return ("SENT", 0) if isinstance(result, dict) and result.get("ok") is True else ("UNKNOWN", 0)
    except error.HTTPError as exc:
        if exc.code == 429:
            delay = 1.0
            try:
                data = json.loads(exc.read(65536))
                value = float(data.get("parameters", {}).get("retry_after", exc.headers.get("Retry-After", 1)))
                if isfinite(value):
                    delay = max(1.0, value)
            except (ValueError, TypeError, AttributeError, OSError):
                pass
            return "RATE_LIMIT", delay
        return ("REJECTED", 0) if 400 <= exc.code < 500 else ("UNKNOWN", 0)
    except Exception:
        return "UNKNOWN", 0


def run():
    config = Path(os.environ.get("CREDENTIALS_DIRECTORY", "/nonexistent")) / "telegram.json"
    enabled, token, chat = read_configuration(config)
    configured = bool(enabled and token and chat)
    outbox = Outbox(DB_PATH)
    outbox.bind_configuration(configured, token, chat)
    item = task = None
    last_error_log = -60.0
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="vptx-telegram-send") as pool:
        while True:
            try:
                outbox.ingest(read_snapshot(RESULT_PATH), configured=configured)
            except (OSError, ValueError, TypeError, OverflowError, RecursionError):
                pass
            if task is not None and task.done():
                try:
                    outcome = task.result()
                except Exception:
                    outcome = ("UNKNOWN", 0)
                outbox.finish(item, outcome, time.time())
                item = task = None
            if configured and task is None:
                item = outbox.claim(time.time())
                if item:
                    task = pool.submit(send_message, token, chat, item[1])
            try:
                status = outbox.status(enabled, configured, time.time_ns()//1_000_000)
                status["retired_warnings"] = int(outbox._get("retired_warnings"))
                write_snapshot(STATUS_PATH, status)
            except (OSError, ValueError):
                # Status visibility is not part of the durable delivery
                # transaction; a failed diagnostic write must not kill it.
                now = time.monotonic()
                if now - last_error_log >= 60:
                    logger.warning("VPT-X Telegram status publication failed")
                    last_error_log = now
            time.sleep(.5)


if __name__ == "__main__":
    run()
