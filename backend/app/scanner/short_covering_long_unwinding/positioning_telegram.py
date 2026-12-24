"""Independent, durable positioning notification sender.

Only the read-only positioning mailbox and service-scoped Telegram credential.
Reuses tested transport/outbox mechanics as code, not VPT-X state or service.
No broker, strategy, feed, ORM, or real send in tests.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
import json
import logging
from math import isfinite
import os
from pathlib import Path
import time
from zoneinfo import ZoneInfo

from app.scanner.vptx_live_mailbox import SOURCE, read_snapshot, write_snapshot
from app.scanner.vptx_telegram import Outbox, read_configuration, send_message
from .notification_stream import MAX_STREAM, STRATEGY, STAGES
from .oi_confirmation import confirmation

RESULT_PATH=Path("/run/algo-positioning/result.json")
RESULT_MAX_BYTES=64*1024
STATUS_PATH=Path("/run/algo-positioning-telegram/status.json")
DB_PATH=Path("/var/lib/algo-positioning-telegram/outbox.sqlite3")
MAX_PENDING=128
IST=ZoneInfo("Asia/Kolkata")
logger=logging.getLogger(__name__)
SYMBOLS={"NIFTY","BANKNIFTY"}
REGIMES={"SHORT_COVERING","LONG_UNWINDING","LONG_BUILD_UP","SHORT_BUILD_UP"}
DIRECTIONS={"BULLISH","BEARISH"}


def _hex(value,n):
    return isinstance(value,str) and len(value)==n and all(c in "0123456789abcdef" for c in value)


def _numeric(value):
    try:
        return type(value) in (float,int) and isfinite(value) and 0<value<=1e15
    except OverflowError:
        return False


def _stamp(value):
    # Timestamp validity only. No comparison to delivery time or age.
    return type(value) is int and 0<value<10**19


def valid_event(e,ordinal,generation):
    if not isinstance(e,dict):
        return False
    if (type(e.get("ordinal")) is not int or e["ordinal"]!=ordinal or
            not _hex(e.get("event_id"),64) or not _hex(e.get("setup_id"),64) or
            e.get("generation")!=generation or
            not isinstance(e.get("underlying"),str) or e["underlying"] not in SYMBOLS or
            not isinstance(e.get("state"),str) or e["state"] not in STAGES or
            not isinstance(e.get("direction"),str) or e["direction"] not in DIRECTIONS or
            not all(isinstance(e.get(k),str) and 0<len(e[k])<=n for k,n in
                    (("contract",160),("expiry",32),("session_date",10),("reason",80))) or
            not _stamp(e.get("source_ns")) or not _stamp(e.get("arm_source_ns")) or
            e["source_ns"]<e["arm_source_ns"] or
            not all(_numeric(e.get(k)) for k in ("price","trigger_level","entry_limit","invalidation_level"))):
        return False
    score=e.get("score")
    if type(score) not in (int,float) or not 0<=score<=100:
        return False
    label=e.get("positioning")
    if label is not None and (not isinstance(label,str) or label not in REGIMES or
            (label in {"SHORT_COVERING","LONG_BUILD_UP"})!=(e["direction"]=="BULLISH")):
        return False
    try:
        if date.fromisoformat(e["session_date"]).isoformat()!=e["session_date"]:
            return False
        # Source/session identity (not wall age).
        if datetime.fromtimestamp(e["source_ns"]/1e9,IST).date().isoformat()!=e["session_date"]:
            return False
    except (ValueError,OverflowError,OSError):
        return False
    side=1 if e["direction"]=="BULLISH" else -1
    pivot=e["trigger_level"];p=e["price"]
    if side*(e["entry_limit"]-pivot)<=0 or side*(pivot-e["invalidation_level"])<=0:
        return False
    if e["state"]=="PRE_IMPULSE":
        return side*(pivot-p)>0 and label is None
    if e["state"]=="TRIGGERED":
        return side*(p-pivot)>0 and side*(p-e["entry_limit"])<=1e-8
    return True


def message(e):
    stamp=datetime.fromtimestamp(e["source_ns"]/1e9,IST).strftime("%d-%b %H:%M:%S IST")
    bullish=e["direction"]=="BULLISH"
    label=e["positioning"]
    if label:
        position=label.replace("_"," ")
        evidence="Observed futures price/OI quadrant"
    else:
        position=("SHORT COVERING" if bullish else "LONG UNWINDING")+" WATCH (UNCONFIRMED)"
        evidence="OI pending for this setup; "+("LONG BUILD UP" if bullish else "SHORT BUILD UP")+" also possible"
    lines=[f"SHORT COVERING & LONG UNWINDING | {e['underlying']} | {e['direction']} | {e['state'].replace('_',' ')}",
           f"Alert type: {position}",f"Classification: {evidence}",f"Futures expiry: {e['expiry']}",f"Observed price: {e['price']:.2f}",
           f"Evidence score: {e['score']:.1f}/100 (not probability)",
           f"Trigger: {e['trigger_level']:.2f} | Invalidation: {e['invalidation_level']:.2f}",
           f"No-chase boundary: {e['entry_limit']:.2f}",f"Reason: {e['reason'].replace('_',' ')}",
           f"Source: {stamp}","Scanner observation; delivery may be delayed. No order placed."]
    proof=confirmation(e.get("oi_confirmation"),label,e.get("arm_source_ns"),e["source_ns"])
    if proof is not None:
        lines.insert(3, f"Futures price Δ: {proof['price_delta']:+.2f} | OI Δ: {proof['delta']:+g}")
        oi_stamp=datetime.fromtimestamp(proof["source_ns"]/1e9,IST).strftime("%d-%b %H:%M:%S IST")
        lines.insert(4, f"OI observation: {oi_stamp}")
    return "\n".join(lines)


class PositioningOutbox(Outbox):
    def __init__(self, path, *, allow_warnings=False):
        super().__init__(path, allow_warnings=allow_warnings)
        # Legacy pending rows contain rendered text, not validated evidence.
        # Cancel once on upgrade; never resend an ambiguous in-flight alert.
        with self.db:
            if self._get("confirmed_only_policy")!="2":
                n=self.db.execute("UPDATE alerts SET status='CANCELLED' WHERE status='PENDING'").rowcount
                self._increment("legacy_pending_cancelled",n)
                self._put("confirmed_only_policy",2)
                self._prune()

    def status(self, enabled, configured, now_ms):
        return {**super().status(enabled,configured,now_ms), "coalesced":int(self._get("coalesced")), "unconfirmed_suppressed":int(self._get("unconfirmed_suppressed")), "legacy_pending_cancelled":int(self._get("legacy_pending_cancelled")), "oi_evidence_rejected":int(self._get("oi_evidence_rejected"))}

    def ingest(self,frame,*,configured):
        if (not isinstance(frame,dict) or type(frame.get("version")) is not int or frame["version"]!=1
                or frame.get("source")!=SOURCE or frame.get("strategy")!=STRATEGY
                or frame.get("scanner_only") is not True or frame.get("order_routing_enabled") is not False
                or frame.get("owns_broker_websocket") is not False or
                frame.get("input_status") not in ("TRACKING","PARTIAL_FRAME")):
            return
        generation=frame.get("generation")
        stream=frame.get("notification_stream")
        if not isinstance(generation,str) or not 0<len(generation)<=128 or not isinstance(stream,dict):
            return
        stream_id,latest,events=stream.get("id"),stream.get("last_ordinal"),stream.get("events")
        if (not _hex(stream_id,32) or type(latest) is not int or latest<0 or
                not isinstance(events,list) or len(events)>MAX_STREAM or len(events)>latest or
                (latest>0 and not events) or
                not all(valid_event(e,i,generation) for i,e in enumerate(events,latest-len(events)+1))):
            return
        with self.db:
            previous=self._get("stream","")
            if not previous:
                self._put("stream",stream_id);self._put("ordinal",latest)
                self._put("generation",generation)
                self._increment("baseline_skipped",latest)
                return
            same=previous==stream_id
            if same:
                current_gen=self._get("generation","")
                if current_gen!=generation:
                    retired=json.loads(self._get("retired_generations","[]"))
                    if generation in retired:
                        self._increment("stale_generation_suppressed")
                        return
                    if current_gen:
                        retired.append(current_gen)
                        self._put("retired_generations",json.dumps(retired[-64:]))
                    self._increment("generation_rollovers")
            cursor=int(self._get("ordinal")) if same else 0
            if same and latest<=cursor:
                return
            if not same:
                self._increment("stream_restarts")
                self._put("retired_generations","[]")
                n=self.db.execute("UPDATE alerts SET status='CANCELLED' WHERE status='PENDING' AND id LIKE 'warning:%'").rowcount
                self._increment("cancelled_prearm",n)
            if self.allow_warnings:
                for e in events:
                    if e["state"]=="PRE_IMPULSE" and any(x["ordinal"]>e["ordinal"] and x["setup_id"]==e["setup_id"] and x["state"]!="PRE_IMPULSE" for x in events):
                        self._cancel_warning("warning:"+e["event_id"])
            first=latest-len(events)+1
            self._increment("missed",max(0,first-cursor-1))
            pending=self.db.execute("SELECT COUNT(*) FROM alerts WHERE status IN ('PENDING','IN_FLIGHT')").fetchone()[0]
            for e in events:
                if e["ordinal"]<=cursor:
                    continue
                warning = e["state"] == "PRE_IMPULSE"
                ident=("warning:" if warning else "")+e["event_id"]
                if self.db.execute("SELECT 1 FROM alerts WHERE id=?",(ident,)).fetchone():
                    continue
                if not configured:
                    self._increment("disabled");continue
                if warning:
                    side = 1 if e["direction"] == "BULLISH" else -1
                    if (not self.allow_warnings or not same or side*(e["price"]-e["invalidation_level"]) <= 0 or
                        any(x["ordinal"]>e["ordinal"] and x["setup_id"]==e["setup_id"] and x["state"]!="PRE_IMPULSE" for x in events)):
                        self._increment("unconfirmed_suppressed");continue
                else:
                    if e["state"]!="TRIGGERED" or e["positioning"] not in REGIMES:
                        self._increment("unconfirmed_suppressed");continue
                    if confirmation(e.get("oi_confirmation"),e["positioning"],e["arm_source_ns"],e["source_ns"]) is None:
                        self._increment("oi_evidence_rejected");continue
                if pending>=MAX_PENDING:
                    self._increment("overflow");continue
                self.db.execute("INSERT INTO alerts(id,message,status) VALUES(?,?,'PENDING')",(ident,message(e)))
                self._record_timing(ident,e["source_ns"]//1_000_000)
                if warning:self._increment("warnings_queued")
                pending+=1
            self._put("stream",stream_id);self._put("ordinal",latest);self._put("generation",generation)
            self._prune()


def run():
    config=Path(os.environ.get("CREDENTIALS_DIRECTORY","/nonexistent"))/"telegram.json"
    enabled,token,chat=read_configuration(config)
    configured=bool(enabled and token and chat)
    outbox=PositioningOutbox(DB_PATH, allow_warnings=os.environ.get("POSITIONING_EARLY_WARNINGS")=="1")
    outbox.bind_configuration(configured,token,chat)
    item=task=None
    last_error=-60.
    with ThreadPoolExecutor(max_workers=1,thread_name_prefix="positioning-telegram-send") as pool:
        while True:
            try:
                outbox.ingest(read_snapshot(RESULT_PATH,max_bytes=RESULT_MAX_BYTES),configured=configured)
            except (OSError,ValueError,TypeError,KeyError,OverflowError,RecursionError):
                pass
            if task is not None and task.done():
                try:outcome=task.result()
                except Exception:outcome=("UNKNOWN",0)
                outbox.finish(item,outcome,time.time());item=task=None
            if configured and task is None:
                item=outbox.claim(time.time())
                if item:task=pool.submit(send_message,token,chat,item[1])
            try:
                write_snapshot(STATUS_PATH,outbox.status(enabled,configured,time.time_ns()//1_000_000))
            except (OSError,ValueError):
                now=time.monotonic()
                if now-last_error>=60:
                    logger.warning("Positioning Telegram status publication failed")
                    last_error=now
            time.sleep(.5)


if __name__=="__main__":
    run()
