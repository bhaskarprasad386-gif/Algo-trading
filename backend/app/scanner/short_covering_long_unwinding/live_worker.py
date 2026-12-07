"""Resource-limited scanner process consuming the existing shared tape.
No broker, network, subscription, database writer, or FastAPI dependency.
"""
from __future__ import annotations

import logging
import json
import os
from pathlib import Path
import socket
import time
from uuid import uuid4

from app.scanner.vptx_live_mailbox import FEED_PATH, SOURCE, write_snapshot
from app.scanner.vptx_feed_reader import FeedSnapshotReader
from app.scanner.vptx_arrival_recovery import ArrivalRecovery, invalid_symbols
from .option_projection import OPTION_PATH, OPTION_MAX_BYTES
from .option_context import OptionContext, apply_option_confirmation
from .session_context import SessionContext, ObservedRange
from .entry_quality import enrich_traps, quality
from .notification_stream import NotificationStream, STRATEGY
from .live_engine import (SYMBOLS, REGIMES, DIRECTION, Lane, Setup, epoch, key,
                          features, directional_scores)

RESULT_PATH = Path("/run/algo-positioning/result.json")
RESULT_MAX_BYTES = 64 * 1024
logger = logging.getLogger(__name__)


class PositioningScanner:
    def __init__(self):
        self.options = OptionContext()
        self.notifications=NotificationStream()
        self.sessions = {s:SessionContext(s) for s in SYMBOLS}
        self.prior_cursor = 0
        self.background_turn = 0
        self.instance = uuid4().hex
        self.generation = None
        self.recovery = ArrivalRecovery()
        self.lanes = {(s,k): Lane() for s in SYMBOLS for k in ("index","future")}
        self.setups = {s: Setup() for s in SYMBOLS}
        self.results = {}
        self.evaluations = {s: 0 for s in SYMBOLS}
        self.faults = {s: 0 for s in SYMBOLS}
        self.revisions = set()
        self.input_status = "TRACKING"

    def reset(self, generation):
        self.generation = generation
        self.notifications=NotificationStream()
        self.options.reset(generation)
        self.sessions = {s:SessionContext(s) for s in SYMBOLS}
        self.prior_cursor = 0
        self.background_turn = 0
        self.recovery.fence(generation)
        for lane in self.lanes.values():
            lane.reset(None)
        self.setups = {s: Setup() for s in SYMBOLS}
        self.results.clear()
        self.revisions.clear()

    def _session_call(self,symbol,method,*args):
        """Optional session evidence must never stop the futures engine."""
        session=self.sessions[symbol]
        if session.faulted and method!="reset":
            return None
        try:
            return getattr(session,method)(*args)
        except Exception:
            # Quarantine only this auxiliary epoch until its next reset.
            # The separate futures/OI engine still accepts each observation.
            session.faulted=True
            session.faults+=1
            self.revisions.add(symbol)
            return None

    def _session_snapshot(self,symbol):
        result=self._session_call(symbol,"snapshot")
        return (result if result is not None else
                {"status":"SESSION_CALCULATION_ERROR","faults":self.sessions[symbol].faults})

    def _lane(self, frame, events, symbol, kind, *, allow_alerts=False):
        lane_id = (symbol,kind)
        lane = self.lanes[lane_id]
        session = self.sessions[symbol] if kind=="future" else None
        tape = frame["tapes"][symbol][kind]
        if not tape:
            if lane.epoch is not None:
                lane.reset(None)
                if session is not None:
                    self._session_call(symbol,"reset",None)
                self.setups[symbol] = Setup()
                return True, False
            return False, False
        target = epoch(tape[-1])
        new = events.get(lane_id)
        if lane.epoch != target or (lane_id in events and new is None):
            lane.reset(target)
            self.setups[symbol] = Setup()
            # Bootstrap both admitted rings, de-duplicate by canonical identity.
            # Existing observations seed context but cannot generate stale alerts.
            rows = {key(r): r for r in (*tape, *frame["arrivals"][symbol][kind])
                    if epoch(r) == target}
            if session is not None:
                arrivals=frame["arrivals"][symbol][kind]
                truncated=not arrivals or arrivals[0]["ordinal"]>1
                # A fresh bootstrap is not actionable. Same-epoch recovery
                # restarts the bounded context without counting its ring twice.
                if session.identity==target:
                    session=self.sessions[symbol]=SessionContext(symbol)
                    truncated=True
                self._session_call(symbol,"reset",target,truncated)
            for row in sorted(rows.values(),key=key):
                lane.add(row)
                if session is not None:
                    self._session_call(symbol,"add",row)
            return True, False
        if lane_id not in events:
            return False, False
        forward = False
        if session is not None and lane_id in self.recovery.gap_lanes:
            self._session_call(symbol,"mark_gap")
        for row in new or ():
            partial = lane.partial
            advanced = lane.add(row)
            if session is not None:
                self._session_call(symbol,"add",row)
            forward = advanced or forward
            # Every new futures observation gets its own evaluation. The
            # spot tape was updated first; as-of matching avoids look-ahead.
            # Late/replayed observations revise evidence, not alert history.
            if kind == "future" and lane.partial == partial:
                self._result(symbol,advanced and allow_alerts and lane_id not in self.recovery.gap_lanes,
                             project=False)
        # A gap is accounted for separately. Seed the canonical current-state
        # tape too; never create a retroactive actionable alert across a gap.
        if lane_id in self.recovery.gap_lanes:
            existing = lane.tape.mapping
            for row in tape:
                if key(row) not in existing:
                    lane.add(row)
            self.setups[symbol] = Setup()
            return True, False
        return bool(new), forward

    def _result(self, symbol, actionable, *, project=True):
        future, spot = self.lanes[(symbol,"future")], self.lanes[(symbol,"index")]
        other = self.lanes[(SYMBOLS[1-SYMBOLS.index(symbol)],"future")]
        m = features(future,spot,other)
        if m is None:
            return self.empty(symbol,"WARMING_UP" if future.epoch else "NO_DATA") if project else None
        self.evaluations[symbol] += 1
        self._session_call(symbol,"corroborate",future.tape.rows,m)
        if self.sessions[symbol].faulted:
            # Drop any partly produced context, never count it as evidence.
            for name in ("session_bull_reclaim","session_bear_reclaim","session_bull_level","session_bear_level","session_vwap"):
                m.pop(name,None)
        enrich_traps(future.tape.rows,m)
        scores = directional_scores(m)
        oi = future.oi.evidence()
        setup = self.setups[symbol]
        stamp = key(future.tape.rows[-1])[0]
        context=self.options.chains[symbol].asof(stamp,future.epoch[-1])
        apply_option_confirmation(scores,context)
        def readiness_for(side):
            fixed=setup.state in {"PRE_IMPULSE","TRIGGERED","ACTIVE","ACCELERATION","EXHAUSTION"} and setup.direction==side
            return quality(m,scores,side,pivot=setup.pivot if fixed else None,
                           arm_unit=setup.arm_unit if fixed else None)
        before=setup.sequence
        setup.step(m,scores,oi,stamp,actionable=actionable,readiness=readiness_for)
        if actionable and setup.sequence>before:
            try:
                self.notifications.emit(symbol,future.epoch,key(future.tape.rows[-1]),setup,
                                        setup.alerts[-1],self.generation)
            except (ValueError,TypeError,KeyError,OverflowError,AttributeError):
                # Delivery evidence is optional; never interrupt strategy.
                self.notifications.faults+=1
        # State/notification transitions have already consumed this accepted
        # observation. Only the cycle's final projection needs UI dictionaries.
        if not project:
            return None
        readiness={side:readiness_for(side) for side in (1,-1)}
        cards = {}
        for label in REGIMES:
            # Four independent classification cards; OI is not imputed.
            # Use observed quadrant compatibility, not a fake four-way probability.
            observed = oi["classification"]
            cards[label] = {"score":scores[DIRECTION[label]]["score"] if observed==label else
                             None if observed is None else 0.,
                            "status":"OBSERVED" if observed==label else "OI_PENDING" if observed is None else "NOT_OBSERVED"}
        return {"underlying":symbol,"status":"CALCULATED","futures_contract":future.epoch[0],
                "futures_expiry":future.epoch[2],"session_date":future.epoch[3],
                "latest_source_ns":stamp,"features":m,"positioning":oi,"regimes":cards,
                "bullish_score":scores[1]["score"],"bearish_score":scores[-1]["score"],
                "conflict_score":min(scores[1]["score"],scores[-1]["score"]),
                "bullish_evidence":scores[1],"bearish_evidence":scores[-1],
                "probability":None,"signal_state":setup.state,"signal_direction":setup.direction,
                "trigger_level":setup.pivot,"invalidation_level":setup.invalidation,"entry_limit":setup.entry_limit,
                "setup_source_ns":setup.source_ns,"recent_alerts":list(setup.alerts),
                "signal_reason":setup.last_reason,"entry_quality":{"bullish":readiness[1],"bearish":readiness[-1]},
                "options_status":self.options.chains[symbol].status,"options_context":context}

    def empty(self,symbol,reason):
        return {"underlying":symbol,"status":reason,"signal_state":"IDLE",
                "regimes":{k:{"score":None,"status":"UNAVAILABLE"} for k in REGIMES},
                "recent_alerts":[],"options_status":self.options.chains[symbol].status,"options_context":None}

    def step(self, frame, changed=True, *, option_frame=None):
        if (type(frame.get("version")) is not int or frame["version"] != 1 or
            frame.get("source") != SOURCE or not isinstance(frame.get("generation"),str) or
            not frame["generation"] or type(frame.get("enabled")) is not bool):
            raise ValueError("Invalid Shared Runner provenance")
        if frame["generation"] != self.generation:
            self.reset(frame["generation"])
            changed = True
        if not frame["enabled"]:
            # Disabled state is not a feed-age comparison.
            self.reset(frame["generation"])
            return self.output(frame,"SOURCE_DISABLED")
        if self.options.ingest(option_frame,self.generation):
            self.revisions.update(SYMBOLS)
        if not changed and not self.revisions:
            return self.output(frame,self.input_status)
        invalid = invalid_symbols(frame)
        for symbol in SYMBOLS:
            for table in ("tapes","arrivals"):
                lanes = frame.get(table,{}).get(symbol,{}) if isinstance(frame.get(table),dict) else {}
                if not isinstance(lanes,dict) or not all(k in lanes for k in ("index","future")):
                    invalid.add(symbol)
        events = self.recovery.observe(frame, invalid=invalid) if changed else {}
        updates, frontier = {}, {}
        for symbol in SYMBOLS:
            if symbol in invalid:
                self.results[symbol] = self.empty(symbol,"INVALID_SHARED_TAPE")
                continue
            try:
                previous_spot_epoch = self.lanes[(symbol,"index")].epoch
                a,_ = self._lane(frame,events,symbol,"index") if changed else (False,False)
                safe_frontier = (previous_spot_epoch == self.lanes[(symbol,"index")].epoch
                                 and not any((symbol,k) in self.recovery.gap_lanes for k in ("index","future")))
                b,_ = self._lane(frame,events,symbol,"future",allow_alerts=safe_frontier) if changed else (False,False)
                updates[symbol] = a or b or symbol in self.revisions
                frontier[symbol] = False  # No duplicate state transition on final projection.
            except (ValueError,TypeError,KeyError,OverflowError,AttributeError):
                self.faults[symbol] += 1
                self.recovery.calculation_failed(symbol,events)
                self.results[symbol] = self.empty(symbol,"CALCULATION_ERROR")
                self.lanes[(symbol,"index")].reset(None)
                self.lanes[(symbol,"future")].reset(None)
                self.sessions[symbol] = SessionContext(symbol)
                self.setups[symbol] = Setup()
        self.revisions.clear()
        for symbol in updates:
            try:
                if any(updates.values()) or self.results.get(symbol,{}).get("status") != "CALCULATED":
                    self.results[symbol] = self._result(symbol,frontier[symbol])
            except (ValueError,TypeError,KeyError,OverflowError,AttributeError):
                self.faults[symbol] += 1
                self.results[symbol] = self.empty(symbol,"CALCULATION_ERROR")
                self.setups[symbol] = Setup()
        self.input_status = "PARTIAL_FRAME" if invalid else "TRACKING"
        return self.output(frame,self.input_status)

    def output(self,frame,status):
        symbols = []
        for symbol in SYMBOLS:
            row = dict(self.results.get(symbol) or self.empty(symbol,"NO_DATA"))
            row["session_context"] = self._session_snapshot(symbol) if row["status"]=="CALCULATED" else None
            row["evaluations"] = self.evaluations[symbol]
            row["faults"] = self.faults[symbol]
            row["arrival_recovery"] = self.recovery.snapshot(symbol)
            row["lanes"] = {kind:{"observations":lane.observations,"late":lane.late,
                "outside_window":lane.outside_window,"partial":lane.partial,
                "retained":len(lane.tape.rows)} for kind in ("index","future")
                for lane in (self.lanes[symbol,kind],)}
            symbols.append(row)
        return {"version":1,"source":SOURCE,"generation":self.generation,
                "source_published_at_ms":frame.get("published_at_ms"),"input_status":status,
                "worker_instance":self.instance,"symbols":symbols,"strategy":STRATEGY,
                "notification_stream":self.notifications.snapshot(),
                "scanner_only":True,"order_routing_enabled":False,"owns_broker_websocket":False,
                "time_freshness_gate":False}

    def recover_one(self,frame):
        # Replay missing ordinals only against the read-only journal. The
        # bounded replay lane cannot mutate current state before count match.
        def calculate(job,row):
            if not hasattr(job,"positioning_replay"):
                job.positioning_replay = Lane()
                job.positioning_replay.reset(epoch(job.before))
                job.session_range=ObservedRange()
            lane = job.positioning_replay
            lane.add(row)
            if job.lane[1]=="future" and epoch(row)==lane.epoch and job.session_range is not None:
                try:
                    job.session_range.add(row)
                except Exception:
                    # A session-range revision is optional; preserve the
                    # existing independent ordinal recovery proof.
                    job.session_range=None
            return {"calculated":lane.observations,"partial":lane.partial}
        def reconcile(job):
            lane = self.lanes[job.lane]
            replay = getattr(job,"positioning_replay",None)
            if replay is None or replay.epoch != lane.epoch:
                return
            # Revision is non-actionable. Do not invent retroactive alerts.
            # Reconcile only the bounded feature context and distinct OI runs.
            for row in replay.tape.rows:
                if key(row) not in lane.tape.mapping:
                    lane.add(row)
            for sample in replay.oi.rows:
                lane.oi.insert_sample(sample)
            if job.lane[1]=="future":
                session=self.sessions[job.lane[0]]
                if session.identity==replay.epoch and job.session_range is not None:
                    self._session_call(job.lane[0],"merge_recovered_range",job.session_range)
            self.revisions.add(job.lane[0])
        self.background_turn+=1
        if self.recovery.pending and self.background_turn%4!=0:
            self.recovery.work_one(frame,calculate,reconcile)
            return
        # One indexed page after publication. Give gap work 3/4 of cycles,
        # but do not starve session levels on an unresolved journal anchor.
        # Round-robin symbols; no unbounded history scan or new thread.
        symbol=SYMBOLS[self.prior_cursor%len(SYMBOLS)]
        self.prior_cursor+=1
        if self.results.get(symbol,{}).get("status")=="CALCULATED":
            if self._session_call(symbol,"work_history",frame.get("journal_path")):
                self.revisions.add(symbol)


def notify(message):
    address = os.getenv("NOTIFY_SOCKET")
    if not address:
        return
    try:
        with socket.socket(socket.AF_UNIX,socket.SOCK_DGRAM) as sock:
            sock.sendto(message.encode(), "\0"+address[1:] if address.startswith("@") else address)
    except OSError:
        pass


class Runtime:
    def __init__(self,feed=FEED_PATH,result=RESULT_PATH,options=OPTION_PATH):
        self.reader = FeedSnapshotReader()
        self.scanner = PositioningScanner()
        self.feed,self.result = feed,result
        self.option_path=options
        self.option_raw=None
        self.option_frame=None
        self.option_read_faults=0
        self.cycles = self.reused = self.input_faults = self.publication_faults = 0
        self.max_cpu_ms = 0.
        self.ready = False
        self.last_error_log = -60.

    def read_options(self):
        try:
            with self.option_path.open("rb") as file:
                raw=file.read(OPTION_MAX_BYTES+1)
            if len(raw)>OPTION_MAX_BYTES:
                raise ValueError("oversized option projection")
            if raw!=self.option_raw:
                self.option_frame=json.loads(raw)
                self.option_raw=raw
            return self.option_frame
        except (OSError,ValueError,TypeError,RecursionError):
            self.option_raw=self.option_frame=None
            self.option_read_faults+=1
            return None

    def cycle(self):
        started = time.process_time()
        self.cycles += 1
        frame = None
        try:
            frame,unchanged = self.reader.read(self.feed)
            self.reused += int(unchanged)
            output = self.scanner.step(frame,not unchanged,option_frame=self.read_options())
        except (OSError,ValueError,TypeError,KeyError,RecursionError,OverflowError,AttributeError):
            self.input_faults += 1
            self.reader.clear()
            # Keep last calculated state private during unavailable transport.
            output = self.scanner.output({},"SOURCE_UNAVAILABLE")
            output["symbols"] = [self.scanner.empty(s,"SOURCE_UNAVAILABLE") for s in SYMBOLS]
            frame = None
        cpu = (time.process_time()-started)*1000
        self.max_cpu_ms = max(self.max_cpu_ms,cpu)
        output.update({"published_at_ms":time.time_ns()//1_000_000,
            "performance":{"cycles":self.cycles,"reused_frames":self.reused,
                "cycle_cpu_ms":round(cpu,3),"max_cpu_ms":round(self.max_cpu_ms,3),
                "input_bytes":self.reader.bytes_read,"input_faults":self.input_faults,
                "option_read_faults":self.option_read_faults,"option_integrity_faults":self.scanner.options.faults,
                "publication_faults":self.publication_faults}})
        try:
            write_snapshot(self.result,output,max_bytes=RESULT_MAX_BYTES)
        except (OSError,ValueError,TypeError):
            self.publication_faults += 1
            if time.monotonic()-self.last_error_log>=60:
                logger.warning("Positioning worker publication failed",exc_info=True)
                self.last_error_log = time.monotonic()
            return False
        notify("WATCHDOG=1" if self.ready else "READY=1\nWATCHDOG=1")
        self.ready = True
        if frame and output["input_status"] in {"TRACKING","PARTIAL_FRAME"}:
            self.scanner.recover_one(frame)
        return True


def run():
    runtime = Runtime()
    while True:
        start = time.monotonic()
        runtime.cycle()
        # Processing cadence only, not source timestamp rejection.
        time.sleep(max(.1,.5-(time.monotonic()-start)))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
