"""Independent VPT-X Telegram delivery service; no feed/strategy/ORM imports.

The scanner publishes a bounded causal transition ring. This process ingests
it into its own bounded SQLite outbox while a single network worker sends.
An ambiguous POST is never blindly retried: Telegram has no idempotency key.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, time as clock_time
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

from app.scanner.vptx_live_mailbox import RESULT_PATH, SOURCE, fresh, read_snapshot, write_snapshot
from app.core.live_exchange_calendar import nfo_scanner_is_open

STATUS_PATH = Path("/run/algo-vptx-telegram/status.json")
DB_PATH = Path("/var/lib/algo-vptx-telegram/outbox.sqlite3")
MAX_PENDING = 256
MAX_TERMINAL = 2048
MAX_STREAM = 128
MAX_ATTEMPTS = 4
# Notification expiry only. Never reject, truncate, or retime market data.
ENTRY_DELIVERY_MAX_AGE_MS = 60_000
ACTIONABLE_QUOTE_MAX_AGE_MS = 60_000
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


def alert_message(events, *, allow_warning=False):
    lead = events[0]
    def stamp(key):
        return datetime.fromtimestamp(lead[key]/1000, IST).strftime("%d-%b %H:%M:%S IST")
    stages = {e["status"] for e in events}
    warning = stages == {"ARMED"} and allow_warning
    if not warning and stages != {"TRIGGERED"}:
        if not allow_warning:
            raise ValueError("VPT-X delivery is early-entry only")
        raise ValueError("Invalid VPT-X delivery stage")
    stage = "PRE-ARM WARNING (UNCONFIRMED)" if warning else "EARLY ENTRY"
    patterns = sorted({e["pattern"].replace("_", " ") for e in events})
    reversal = "BULLISH REVERSAL" if lead["direction"] == "BUY" else "BEARISH REVERSAL"
    colour = "🟢" if lead["direction"] == "BUY" else "🔴"
    lines = [f"{colour} <b>VPT-X REVERSAL SCANNER | {lead['underlying']}</b>",
             f"<b>{reversal} | {lead['direction']}</b>",
             "<b>" + " + ".join(patterns) + "</b>",
             f"<b>{stage}</b>",
             "Reversal direction: " + reversal,
             "Reversal type: " + ", ".join(patterns) if warning else "Reversal type (early entry): " + ", ".join(patterns),
             f"Futures reference: {lead['reference_price']:.2f}",
             f"Source: {stamp('source_at_ms')}", f"Observed: {stamp('observed_at_ms')}"]
    for event in sorted(events, key=lambda e: e["pattern"]):
        lines.append(f"{event['pattern'].replace('_', ' ')}: pivot {event['micro_pivot']:.2f} | "
                     f"invalidation {event['invalidation_price']:.2f} | no-chase {event['entry_limit']:.2f}")
    if warning:
        lines.append("Potential reversal only; pivot/control transfer not confirmed. Not an entry.")
    if lead.get("market_intelligence") is not None:
        from app.market_data.market_intelligence_admission import alert_evidence_lines
        lines.extend(alert_evidence_lines(lead.get("market_intelligence")))
    lines.append("Scanner observation; may be delayed in delivery. No order placed.")
    return "\n".join(lines)


def premarket_session(now):
    """Regular-session health window; unknown calendar years fail closed."""
    try:
        local = datetime.fromtimestamp(now, IST)
    except (ValueError, OverflowError, OSError, TypeError):
        return None
    if not clock_time(9, 0) <= local.time() < clock_time(9, 15):
        return None
    if not nfo_scanner_is_open(local.replace(hour=9, minute=15, second=0, microsecond=0)):
        return None
    return local.date().isoformat()


def health_ready(frame, now):
    """Process/mailbox health, not a claim of fresh market ticks or broker auth."""
    return (isinstance(frame, dict) and frame.get("version")==1
            and frame.get("source")==SOURCE and frame.get("scanner_only") is True
            and frame.get("order_routing_enabled") is False
            and frame.get("owns_broker_websocket") is False
            and fresh(frame, int(now*1000))
            and frame.get("source_heartbeat_ok") is True
            and fresh({"published_at_ms":frame.get("source_published_at_ms")}, int(now*1000))
            and isinstance(frame.get("runtime_health"), dict)
            and frame["runtime_health"].get("input_status")=="OK"
            and isinstance(frame.get("symbols"), list)
            and len(frame["symbols"])==2
            and all(isinstance(row,dict) and row.get("underlying") in SYMBOLS
                    and row.get("status") in {"LIVE","WARMING_UP","NO_LIVE_TICKS"}
                    for row in frame["symbols"])
            and {row["underlying"] for row in frame["symbols"]}==SYMBOLS)


def health_message(now, *, allow_warnings=False):
    stamp=datetime.fromtimestamp(now, IST).strftime("%d-%b %H:%M:%S IST")
    return ("🟢 <b>VPT-X REVERSAL SCANNER</b>\n"
            "<b>I AM WORKING</b>\n\n"
            "Scanner: ACTIVE\nShared Runner heartbeat: OK\n"
            "Universe: NIFTY, BANKNIFTY\n" + ("Alerts: WARNING + EARLY ENTRY\n" if allow_warnings else "Alerts: EARLY ENTRY ONLY\n") +
            "Telegram sender: READY\n"
            f"Health checked: {stamp}\n"
            "Pre-market process health only; live ticks not verified. No order placed.")


class Outbox:
    def __init__(self, path, *, allow_warnings=False, enforce_entry_identity=False):
        self.allow_warnings = allow_warnings
        # Shared transport also serves Positioning; VPT-X production explicitly enables its own identity policy.
        self.enforce_entry_identity = enforce_entry_identity
        self.db = sqlite3.connect(path, timeout=1)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
          CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS alerts(id TEXT PRIMARY KEY, message TEXT NOT NULL,
            status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0);
          CREATE TABLE IF NOT EXISTS delivery_timing(id TEXT PRIMARY KEY,
            source_ms INTEGER NOT NULL, enqueue_ms INTEGER NOT NULL, claim_ms INTEGER);
          CREATE TABLE IF NOT EXISTS entry_evidence(id TEXT PRIMARY KEY, stream TEXT NOT NULL,
            members_json TEXT NOT NULL);
        """)
        # A crashed sender may have reached Telegram. Never retry blindly.
        with self.db:
            n = self.db.execute("UPDATE alerts SET status='UNKNOWN' WHERE status='IN_FLIGHT'").rowcount
            self._increment("unknown", n)
            # Upgrade existing durable outboxes without replaying old warnings.
            # Match the legacy first-line stage, never arbitrary body text.
            n = self.db.execute("""UPDATE alerts SET status='CANCELLED'
                WHERE status='PENDING' AND substr(message,1,instr(message,char(10))-1)
                LIKE 'VPT-X REVERSAL | % | PRE-ARM WARNING'""").rowcount
            self._increment("cancelled_prearm", n)
            if not self.allow_warnings:
                n = self.db.execute("UPDATE alerts SET status='CANCELLED' WHERE status='PENDING' AND id LIKE 'warning:%'").rowcount
                self._increment("cancelled_prearm", n)
            self._prune()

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
                n = self.db.execute("UPDATE alerts SET status='CANCELLED' WHERE status='PENDING' AND id LIKE 'warning:%'").rowcount
                self._increment("cancelled_prearm", n)
            cursor = int(self._get("ordinal")) if prior_stream == stream_id else 0
            if latest <= cursor and prior_stream == stream_id:
                return
            first = latest-len(events)+1
            self._increment("missed", max(0, first-cursor-1))
            grouped = {}
            if self.allow_warnings:
                for e in events:
                    if e["status"] == "ARMED" and any(x["ordinal"] > e["ordinal"] and x["status"] == "TRIGGERED" and
                                x["underlying"] == e["underlying"] and x["direction"] == e["direction"] for x in events):
                        self._cancel_warning("warning:"+e["group_id"])
            for e in events:
                if e["ordinal"] > cursor:
                    # ARMED remains a valid internal stream event. Consume its
                    # ordinal but never allocate an outbox entry or network send.
                    warning = e["status"] == "ARMED"
                    if warning and (not self.allow_warnings or prior_stream != stream_id or
                            any(x["ordinal"] > e["ordinal"] and x["status"] == "TRIGGERED" and
                                x["underlying"] == e["underlying"] and x["direction"] == e["direction"] for x in events)):
                        self._increment("suppressed_prearm")
                        continue
                    if warning:
                        side = 1 if e["direction"] == "BUY" else -1
                        if not (side*(e["micro_pivot"]-e["reference_price"]) >= 0 and
                                side*(e["reference_price"]-e["invalidation_price"]) > 0 and
                                side*(e["entry_limit"]-e["micro_pivot"]) > 0):
                            self._increment("suppressed_prearm")
                            continue
                    grouped.setdefault(("warning:" if warning else "") + e["group_id"], []).append(e)
            pending = self.db.execute("SELECT COUNT(*) FROM alerts WHERE status IN ('PENDING','IN_FLIGHT')").fetchone()[0]
            for group, members in grouped.items():
                if self.db.execute("SELECT 1 FROM alerts WHERE id=?", (group,)).fetchone():
                    continue
                if not configured:
                    self._increment("disabled")
                    continue
                if pending >= MAX_PENDING:
                    self._increment("overflow")
                    continue
                self.db.execute("INSERT INTO alerts(id,message,status) VALUES(?,?,'PENDING')",
                                (group, alert_message(members, allow_warning=self.allow_warnings)))
                self._record_timing(group, members[0]["source_at_ms"])
                if not group.startswith("warning:"):
                    self.db.execute("INSERT OR IGNORE INTO entry_evidence VALUES(?,?,?)",
                                    (group, stream_id, json.dumps(members, separators=(",", ":"))))
                if group.startswith("warning:"):
                    self._increment("warnings_queued")
                pending += 1
            self._put("stream", stream_id)
            self._put("ordinal", latest)
            self._prune()

    def enqueue_health(self, frame, *, configured, now):
        day=premarket_session(now)
        with self.db:
            # Never send an obsolete health message after its session/window.
            # No effect on genuine reversal entry messages.
            n=self.db.execute("UPDATE alerts SET status='CANCELLED' WHERE status='PENDING' AND id LIKE 'health:%' AND id != ?",
                              ("health:"+day if day else "",)).rowcount
            self._increment("health_cancelled",n)
            if not day or not configured or not health_ready(frame,now):
                return
            if self._get("health_session","")>=day:
                return
            pending=self.db.execute("SELECT COUNT(*) FROM alerts WHERE status IN ('PENDING','IN_FLIGHT')").fetchone()[0]
            if pending>=MAX_PENDING:
                return
            self.db.execute("INSERT OR IGNORE INTO alerts(id,message,status) VALUES(?,?,'PENDING')",
                            ("health:"+day,health_message(now, allow_warnings=self.allow_warnings)))
            self._put("health_session",day)
            self._prune()

    def _cancel_warning(self, ident):
        n = self.db.execute("UPDATE alerts SET status='CANCELLED' WHERE status='PENDING' AND id=?", (ident,)).rowcount
        self._increment("cancelled_prearm", n)

    def _record_timing(self, ident, source_ms):
        self.db.execute("INSERT OR IGNORE INTO delivery_timing(id,source_ms,enqueue_ms) VALUES(?,?,?)",
                        (ident, source_ms, time.time_ns()//1_000_000))

    def _prune(self):
        self.db.execute("""DELETE FROM alerts WHERE rowid IN
            (SELECT rowid FROM alerts WHERE status NOT IN ('PENDING','IN_FLIGHT')
             ORDER BY rowid DESC LIMIT -1 OFFSET ?)""", (MAX_TERMINAL,))
        self.db.execute("DELETE FROM delivery_timing WHERE id NOT IN (SELECT id FROM alerts)")
        self.db.execute("DELETE FROM entry_evidence WHERE id NOT IN (SELECT id FROM alerts)")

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

    def _entry_admission(self, ident, now, frame):
        """Return SEND, HOLD (uncertain live source), or RETIRE (obsolete)."""
        evidence = self.db.execute("SELECT stream,members_json FROM entry_evidence WHERE id=?", (ident,)).fetchone()
        if evidence is None:
            return "RETIRE"  # Legacy pending entry has no verifiable identity.
        try:
            stream, encoded = evidence
            members = json.loads(encoded)
            local = datetime.fromtimestamp(now, IST)
            now_ms = int(now * 1000)
            if not members or not all(
                    isinstance(e.get("signal_id"), str) and e["signal_id"]
                    and e["source_at_ms"] <= e["observed_at_ms"] <= now_ms
                    and datetime.fromtimestamp(e["source_at_ms"]/1000, IST).date() == local.date()
                    and datetime.fromtimestamp(e["observed_at_ms"]/1000, IST).date() == local.date()
                    for e in members):
                return "RETIRE"
            if any(now_ms - e["source_at_ms"] > ENTRY_DELIVERY_MAX_AGE_MS for e in members):
                self._increment("retired_stale_entries")
                return "RETIRE"
            if not nfo_scanner_is_open(local) or local.time() >= clock_time(15, 30):
                return "RETIRE"
        except (TypeError, ValueError, KeyError, AttributeError, OverflowError, OSError):
            return "RETIRE"
        if not (isinstance(frame, dict) and frame.get("version") == 1
                and frame.get("source") == SOURCE and frame.get("scanner_only") is True
                and frame.get("order_routing_enabled") is False
                and frame.get("market_open") is True and frame.get("source_heartbeat_ok") is True
                and fresh(frame, now_ms)
                and fresh({"published_at_ms": frame.get("source_published_at_ms")}, now_ms)):
            return "HOLD"
        notification = frame.get("notification_stream")
        if not isinstance(notification, dict):
            return "HOLD"
        if notification.get("id") != stream:
            return "RETIRE"
        symbol = members[0]["underlying"]
        symbols = frame.get("symbols")
        if not isinstance(symbols, list):
            return "HOLD"
        view = next((row for row in symbols
                     if isinstance(row, dict) and row.get("underlying") == symbol), None)
        if not isinstance(view, dict) or view.get("status") != "LIVE":
            return "HOLD"
        # A fresh mailbox can be republished indefinitely without a new
        # symbol quote. Account for the time elapsed since its publication.
        quote_age = view.get("quote_age_ms")
        if (type(quote_age) not in (int, float) or not isfinite(quote_age)
                or quote_age < 0
                or quote_age + (now_ms - frame["published_at_ms"]) > ACTIONABLE_QUOTE_MAX_AGE_MS):
            return "HOLD"
        candidates = view.get("candidates", ())
        if not isinstance(candidates, (list, tuple)):
            return "HOLD"
        for e in members:
            matching = next((c for c in candidates if isinstance(c, dict)
                             and c.get("signal_id") == e["signal_id"]), None)
            if matching is None or matching.get("status") != "TRIGGERED":
                return "RETIRE"
            price = matching.get("last_price")
            side = 1 if e["direction"] == "BUY" else -1
            if not (type(price) in (int, float) and isfinite(price)
                    and side * (price - e["invalidation_price"]) > 0
                    and side * (e["entry_limit"] - price) >= 0):
                return "RETIRE"
        # The persisted message contains every group member. Do not send an
        # invalid reversal just because another member remains actionable.
        return "SEND"

    def claim(self, now, *, frame=None):
        if now < float(self._get("pause_until")):
            return None
        with self.db:
            day=premarket_session(now) if frame is not None else None
            # Recheck health at actual send admission, even after a 429 retry.
            # An unhealthy pending health item must not block reversal entries.
            health_id="health:"+day if day and health_ready(frame,now) else ""
            rows = self.db.execute("""SELECT id,message,attempts FROM alerts
                WHERE status='PENDING' AND (id NOT LIKE 'health:%' OR id=?)
                ORDER BY (id LIKE 'health:%'),(id LIKE 'warning:%'),rowid""",(health_id,)).fetchall()
            item = None
            for row in rows:
                if self.enforce_entry_identity and not row[0].startswith(("health:", "warning:")):
                    decision = self._entry_admission(row[0], now, frame)
                    if decision == "RETIRE":
                        self.db.execute("UPDATE alerts SET status='CANCELLED' WHERE id=? AND status='PENDING'", (row[0],))
                        self._increment("retired_entries")
                        continue
                    if decision == "HOLD":
                        continue
                item = row
                break
            if item:
                self.db.execute("UPDATE alerts SET status='IN_FLIGHT',attempts=attempts+1 WHERE id=?", (item[0],))
                self.db.execute("UPDATE delivery_timing SET claim_ms=? WHERE id=?", (int(now*1000), item[0]))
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
                timing = self.db.execute("SELECT source_ms,enqueue_ms,claim_ms FROM delivery_timing WHERE id=?", (ident,)).fetchone()
                if status == "SENT" and timing is not None:
                    source, queued, claimed = timing
                    end = int(now*1000)
                    for field, value in (("source_to_ack_ms",end-source),("outbox_wait_ms",claimed-queued if claimed is not None else -1),("attempt_to_ack_ms",end-claimed if claimed is not None else -1)):
                        if value >= 0:
                            self._put("last_"+field,value)
                            self._put("max_"+field,max(int(self._get("max_"+field)),value))
                    if ident.startswith("warning:"):
                        self._increment("warnings_sent")
            self._prune()

    def status(self, enabled, configured, now_ms):
        pending = self.db.execute("SELECT COUNT(*) FROM alerts WHERE status IN ('PENDING','IN_FLIGHT')").fetchone()[0]
        return {"status": "READY" if configured else "WAITING_CONFIG" if enabled else "DISABLED",
                "configured": configured, "published_at_ms": now_ms, "pending": pending,
                "alert_policy": "WARNING_AND_EARLY_ENTRY" if self.allow_warnings else "EARLY_ENTRY_ONLY",
                "warnings_queued": int(self._get("warnings_queued")), "warnings_sent": int(self._get("warnings_sent")),
                "entry_delivery_max_age_ms": ENTRY_DELIVERY_MAX_AGE_MS,
                "actionable_quote_max_age_ms": ACTIONABLE_QUOTE_MAX_AGE_MS,
                "delivery_latency_ms": {k: int(self._get(k)) if self._get(k,"") else None
                    for field in ("source_to_ack_ms","outbox_wait_ms","attempt_to_ack_ms")
                    for k in ("last_"+field,"max_"+field)},
                "health_session": self._get("health_session", ""),
                "stream_attached": bool(self._get("stream", "")), "last_ordinal": int(self._get("ordinal")),
                **{k: int(self._get(k)) for k in ("sent", "unknown", "rejected", "missed", "overflow", "disabled", "rate_limited", "baseline_skipped", "stream_restarts", "suppressed_prearm", "cancelled_prearm", "health_cancelled", "retired_entries", "retired_stale_entries")}}


def send_message(token, chat_id, message, *, parse_mode=None):
    """One definitive delivery attempt. Never expose token or response body."""
    body = {"chat_id": chat_id, "text": message, "disable_web_page_preview": True}
    if parse_mode is not None:
        body["parse_mode"] = parse_mode
    payload = json.dumps(body).encode()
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
    outbox = Outbox(DB_PATH, allow_warnings=False, enforce_entry_identity=True)
    outbox.bind_configuration(configured, token, chat)
    item = task = None
    last_error_log = -60.0
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="vptx-telegram-send") as pool:
        while True:
            frame = None
            try:
                frame = read_snapshot(RESULT_PATH)
                outbox.ingest(frame, configured=configured)
                outbox.enqueue_health(frame, configured=configured, now=time.time())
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
                item = outbox.claim(time.time(), frame=frame)
                if item:
                    task = pool.submit(send_message, token, chat, item[1], parse_mode="HTML")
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


