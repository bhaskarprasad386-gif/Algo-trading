"""Resource-limited scanner process consuming the existing shared tape.
No broker, network, subscription, database writer, or FastAPI dependency.
"""
from __future__ import annotations

import logging
import json
import os
from pathlib import Path
import socket
import resource
import time
from uuid import uuid4

from app.scanner.vptx_live_mailbox import FEED_PATH, SOURCE, write_snapshot
from app.scanner.vptx_feed_reader import FeedSnapshotReader
from app.scanner.vptx_arrival_recovery import ArrivalRecovery
from .option_projection import OPTION_PATH, OPTION_MAX_BYTES
from .option_context import OptionContext, apply_option_confirmation
from .session_context import SessionContext, ObservedRange
from .entry_quality import enrich_traps, quality
from .runtime_integrity import PositioningJournal, TransportFence
from .notification_stream import NotificationStream, STRATEGY
from .oi_confirmation import confirmation
from app.scanner.common_futures_compact import CompactFuturesPressure
from .futures_intelligence import apply_common_pressure, pressure_readiness, pressure_view
from .live_engine import (SYMBOLS, REGIMES, DIRECTION, Lane, Setup, epoch, key,
                          features, directional_scores)

RESULT_PATH = Path("/run/algo-positioning/result.json")
RESULT_MAX_BYTES = 64 * 1024
CYCLE_CPU_BUDGET_MS = 75.0  # 15% CPU allocation over nominal 500 ms cadence
BACKGROUND_HEADROOM_MS = 15.0
MAX_BACKGROUND_DEFERRALS = 3
logger = logging.getLogger(__name__)


class PositioningScanner:
    def __init__(self, *, futures_intelligence=False):
        self.futures_intelligence = futures_intelligence
        self.pressure_lanes = {}
        self.pressure_latest = {}
        self.options = OptionContext()
        self.notifications=NotificationStream()
        self.sessions = {s:SessionContext(s) for s in SYMBOLS}
        self.prior_cursor = 0
        self.background_turn = 0
        self.instance = uuid4().hex
        self.generation = None
        self.recovery = ArrivalRecovery(epoch_fn=epoch,journal_factory=PositioningJournal,
                                        context_count=0,strict_count=True)
        self.transport=TransportFence()
        self.invalid=set()
        self.retry_symbols=set()
        self.steps=0
        self.session_retry_at={s:0 for s in SYMBOLS}
        self.session_rebuilds={s:0 for s in SYMBOLS}
        self.lanes = {(s,k): Lane() for s in SYMBOLS for k in ("index","future")}
        self.setups = {s: Setup() for s in SYMBOLS}
        self.results = {}
        self.evaluations = {s: 0 for s in SYMBOLS}
        self.faults = {s: 0 for s in SYMBOLS}
        self.revisions = set()
        self.input_status = "TRACKING"

    def reset(self, generation):
        self.pressure_lanes.clear()
        self.pressure_latest.clear()
        self.generation = generation
        self.notifications=NotificationStream()
        self.options.reset(generation)
        self.sessions = {s:SessionContext(s) for s in SYMBOLS}
        self.prior_cursor = 0
        self.background_turn = 0
        self.recovery.fence(generation)
        self.transport=TransportFence()
        self.invalid.clear()
        self.retry_symbols.clear()
        self.session_retry_at={s:0 for s in SYMBOLS}
        self.input_status="TRACKING"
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
            self.session_retry_at[symbol]=self.steps+8
            self.revisions.add(symbol)
            return None

    def _session_snapshot(self,symbol):
        result=self._session_call(symbol,"snapshot")
        return (result if result is not None else
                {"status":"SESSION_CALCULATION_ERROR","faults":self.sessions[symbol].faults})

    def _reset_pressure(self, symbol):
        self.pressure_lanes.pop(symbol, None)
        self.pressure_latest.pop(symbol, None)

    def _advance_pressure(self, symbol, row):
        if not self.futures_intelligence:
            return
        lane = self.pressure_lanes.get(symbol)
        if lane is None:
            lane = self.pressure_lanes[symbol] = CompactFuturesPressure()
        # Positioning already owns a source-as-of basis calculation. Do not
        # use its preloaded whole-frame spot tape for the new forward lane.
        p = lane.observe(symbol, self.generation, row)
        self.pressure_latest[symbol] = (key(row), p)

    def _lane(self, frame, events, symbol, kind, *, allow_alerts=False):
        lane_id = (symbol,kind)
        lane = self.lanes[lane_id]
        session = self.sessions[symbol] if kind=="future" else None
        tape = frame["tapes"][symbol][kind]
        if not tape:
            if lane.epoch is not None:
                self._reset_pressure(symbol)
                lane.reset(None)
                if session is not None:
                    self._session_call(symbol,"reset",None)
                self.setups[symbol] = Setup()
                return True, False
            return False, False
        target = epoch(tape[-1])
        new = events.get(lane_id)
        if lane.epoch != target or (lane_id in events and new is None):
            self._reset_pressure(symbol)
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
            if kind == "future" and lane.tape.rows:
                # Seed latest observed baseline only; never replay a warning.
                self._advance_pressure(symbol, lane.tape.rows[-1])
            return True, False
        if lane_id not in events:
            return False, False
        forward = False
        if session is not None and lane_id in self.recovery.gap_lanes:
            self._reset_pressure(symbol)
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
            if kind == "future" and lane.partial != partial:
                self._reset_pressure(symbol)
            if kind == "future" and lane.partial == partial:
                if advanced and lane_id not in self.recovery.gap_lanes:
                    self._advance_pressure(symbol, row)
                elif not advanced:
                    # A source revision must not act on cached forward evidence.
                    self.pressure_latest.pop(symbol, None)
                self._result(symbol,advanced and allow_alerts and lane_id not in self.recovery.gap_lanes,
                             project=False)
        # A gap is accounted for separately. Seed the canonical current-state
        # tape too; never create a retroactive actionable alert across a gap.
        if lane_id in self.recovery.gap_lanes:
            self._reset_pressure(symbol)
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
        m = features(future,spot,other,project=project)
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
        pressure = None
        if self.futures_intelligence:
            cached = self.pressure_latest.get(symbol)
            if cached is not None and cached[0] == key(future.tape.rows[-1]):
                pressure = cached[1]
            apply_common_pressure(scores, pressure, quote_quality=m["quote_quality"])
        oi = future.oi.evidence()
        setup = self.setups[symbol]
        stamp = key(future.tape.rows[-1])[0]
        try:
            context=self.options.chains[symbol].asof(stamp,future.epoch[-1])
        except Exception:
            # An unexpected option-context fault cannot remove futures
            # evidence or corrupt the directional state machine.
            self.options.faults+=1
            self.options.chains[symbol].disable("INVALID_PROJECTION",clear=True)
            context=None
        apply_option_confirmation(scores,context)
        def readiness_for(side, *, include_direct=False):
            fixed=setup.state in {"PRE_IMPULSE","TRIGGERED","ACTIVE","ACCELERATION","EXHAUSTION"} and setup.direction==side
            q = quality(m,scores,side,pivot=setup.pivot if fixed else None,
                        arm_unit=setup.arm_unit if fixed else None, include_direct=include_direct)
            return pressure_readiness(q, pressure, side) if self.futures_intelligence else q
        before=setup.sequence
        setup.step(m,scores,oi,stamp,actionable=actionable,readiness=readiness_for,
                   micro_readiness=lambda side:readiness_for(side,include_direct=True))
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
        readiness={side:readiness_for(side,include_direct=True) for side in (1,-1)}
        for side,q in readiness.items():
            label=oi["classification"]
            proof=(confirmation(oi,label,setup.source_ns,stamp)
                   if label in DIRECTION and DIRECTION[label]==side and
                   setup.state=="PRE_IMPULSE" and setup.direction==side else None)
            # Projection diagnostic only; the live transition above is the single
            # authority for confirmed micro-pivot entry.
            q["oi_confirmed_micro_entry_shadow"]=bool(
                actionable and proof and q["direct_entry_ready"] and
                side*(m["price"]-setup.entry_limit)<=1e-8 and
                side*(m["price"]-setup.invalidation)>0 and not setup.weak_observations)
            q["futures_oi_dynamics"]=oi["dynamics"]
        if self.futures_intelligence:
            m["common_futures_pressure"] = pressure_view(pressure, oi)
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
        self.steps+=1
        if (not isinstance(frame,dict) or type(frame.get("version")) is not int or frame["version"] != 1 or
            frame.get("source") != SOURCE or not isinstance(frame.get("generation"),str) or
            not 0<len(frame["generation"])<=128 or type(frame.get("enabled")) is not bool or
            (frame.get("journal_path") is not None and (not isinstance(frame["journal_path"],str)
                                                        or len(frame["journal_path"])>4096))):
            raise ValueError("Invalid Shared Runner provenance")
        if frame["generation"] != self.generation:
            self.reset(frame["generation"])
            changed = True
        if not frame["enabled"]:
            # Fence once, not every idle heartbeat while source is disabled.
            if self.input_status!="SOURCE_DISABLED":
                self.reset(frame["generation"])
            self.input_status="SOURCE_DISABLED"
            return self.output(frame,self.input_status)
        if self.input_status=="SOURCE_DISABLED":
            changed=True
        try:
            if self.options.ingest(option_frame,self.generation):
                self.revisions.update(SYMBOLS)
        except Exception:
            previous_faults=self.options.faults
            self.options.reset(self.generation)
            self.options.faults=previous_faults+1
            for chain in self.options.chains.values():chain.disable("INVALID_PROJECTION")
            self.revisions.update(SYMBOLS)
        if not changed and not self.revisions and not self.retry_symbols:
            return self.output(frame,self.input_status)
        if changed:
            self.invalid=self.transport.validate(frame,self.recovery.cursors)
        invalid=self.invalid
        events = self.recovery.observe(frame, invalid=invalid) if changed else {}
        retries=set(self.retry_symbols)
        self.retry_symbols.clear()
        updates={}
        failed=set()
        for symbol in SYMBOLS:
            if symbol in invalid:
                self._reset_pressure(symbol)
                self.results[symbol] = self.empty(symbol,"INVALID_SHARED_TAPE")
                continue
            try:
                process=changed or symbol in retries
                previous_spot_epoch = self.lanes[(symbol,"index")].epoch
                a,_ = self._lane(frame,events,symbol,"index") if process else (False,False)
                spot_lane = self.lanes[(symbol,"index")]
                safe_frontier = (spot_lane.epoch is not None and previous_spot_epoch == spot_lane.epoch
                                 and not any((symbol,k) in self.recovery.gap_lanes for k in ("index","future")))
                b,_ = self._lane(frame,events,symbol,"future",allow_alerts=safe_frontier) if process else (False,False)
                updates[symbol] = a or b or symbol in self.revisions or symbol in retries
            except Exception:
                # Keep the other symbol running. Rebootstrap from retained
                # context on one unchanged-frame retry, with no retro-alert.
                self.faults[symbol] += 1
                self.recovery.calculation_failed(symbol,events)
                self._reset_pressure(symbol)
                self.results[symbol] = self.empty(symbol,"CALCULATION_ERROR")
                self.lanes[(symbol,"index")].reset(None)
                self.lanes[(symbol,"future")].reset(None)
                self.sessions[symbol] = SessionContext(symbol)
                self.setups[symbol] = Setup()
                failed.add(symbol)
                if changed:self.retry_symbols.add(symbol)
        self.revisions.clear()
        for symbol in updates:
            try:
                if any(updates.values()) or self.results.get(symbol,{}).get("status") != "CALCULATED":
                    self.results[symbol] = self._result(symbol,False)
                    if self.results[symbol]["status"]=="CALCULATED":
                        for kind in ("index","future"):
                            stats=self.recovery.stats[(symbol,kind)]
                            if stats["status"]=="CALCULATION_FAILED":
                                stats["status"]="REBOOTSTRAPPED_AFTER_CALCULATION_FAILURE"
            except Exception:
                self.faults[symbol] += 1
                self._reset_pressure(symbol)
                self.results[symbol] = self.empty(symbol,"CALCULATION_ERROR")
                self.setups[symbol] = Setup()
                failed.add(symbol)
                if changed:self.retry_symbols.add(symbol)
        # Persistent failure remains visible on unchanged publications.
        failed.update(s for s in SYMBOLS if self.results.get(s,{}).get("status")=="CALCULATION_ERROR")
        self.input_status = "PARTIAL_FRAME" if invalid or failed else "TRACKING"
        return self.output(frame,self.input_status)

    def output(self,frame,status):
        symbols = []
        for symbol in SYMBOLS:
            row = dict(self.results.get(symbol) or self.empty(symbol,"NO_DATA"))
            row["session_context"] = self._session_snapshot(symbol) if row["status"]=="CALCULATED" else None
            row["evaluations"] = self.evaluations[symbol]
            row["faults"] = self.faults[symbol]
            row["transport_faults"]=self.transport.faults[symbol]
            row["transport_reason"]=self.transport.reasons[symbol]
            row["session_rebuilds"]=self.session_rebuilds[symbol]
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
                "time_freshness_gate":False,
                "futures_intelligence_enabled":self.futures_intelligence}

    def rebuild_session(self,symbol):
        old=self.sessions[symbol]
        lane=self.lanes[(symbol,"future")]
        if (not old.faulted or self.steps<self.session_retry_at[symbol] or
                lane.epoch is None or not lane.tape.rows):
            return False
        try:
            new=SessionContext(symbol)
            new.reset(lane.epoch,True)
            for row in lane.tape.rows:new.add(row)
            new.faults=old.faults
            new.snapshot()  # do not publish a partially rebuilt context
        except Exception:
            old.faults+=1
            self.session_retry_at[symbol]=self.steps+min(64,8*old.faults)
            return True
        self.sessions[symbol]=new
        self.session_rebuilds[symbol]+=1
        self.revisions.add(symbol)
        return True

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
        if self.invalid and all(job.lane[0] in self.invalid for job in self.recovery.pending):
            # Do not reconcile into a quarantined symbol. Other history may run.
            gap_available=False
        else:
            gap_available=bool(self.recovery.pending)
        self.background_turn+=1
        if gap_available and self.background_turn%4!=0:
            # Rotate past invalid lanes without applying stale recovery data.
            for _ in range(len(self.recovery.pending)):
                if self.recovery.pending[0].lane[0] not in self.invalid:break
                self.recovery.pending.rotate(-1)
            self.recovery.work_one(frame,calculate,reconcile)
            return
        # One indexed page after publication. Give gap work 3/4 of cycles,
        # but do not starve session levels on an unresolved journal anchor.
        # Round-robin symbols; no unbounded history scan or new thread.
        symbol=SYMBOLS[self.prior_cursor%len(SYMBOLS)]
        self.prior_cursor+=1
        if symbol not in self.invalid and self.results.get(symbol,{}).get("status")=="CALCULATED":
            if self.rebuild_session(symbol):return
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
    def __init__(self,feed=FEED_PATH,result=RESULT_PATH,options=OPTION_PATH,*,daily_context=None,futures_intelligence=False):
        self.daily_context=daily_context
        self.reader = FeedSnapshotReader()
        self.scanner = PositioningScanner(futures_intelligence=futures_intelligence)
        self.feed,self.result = feed,result
        self.option_path=options
        self.option_raw=None
        self.option_frame=None
        self.option_read_faults=0
        self.cycles = self.reused = self.input_faults = self.publication_faults = 0
        self.max_cpu_ms = 0.
        self.last_cycle_total_cpu_ms=0.
        self.last_cycle_wall_ms=0.
        self.max_cycle_total_cpu_ms=0.
        self.max_cycle_wall_ms=0.
        self.last_publish_ms=0.
        self.last_background_ms=0.
        self.last_background_outcome="NOT_RUN"
        self.background_attempts=0
        self.background_faults=0
        self.background_deferrals=0
        self.consecutive_background_deferrals=0
        self.over_budget_cycles=0
        self.publication_fallbacks=0
        self.consecutive_publication_failures=0
        self.last_background_log=-60.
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

    def safe_output(self,status):
        # Never serialize a damaged candidate or queued notification event.
        # Explicit failure mailbox is non-actionable for the Telegram sender.
        return {"version":1,"source":SOURCE,"strategy":STRATEGY,"generation":self.scanner.generation,
                "worker_instance":self.scanner.instance,"input_status":status,"source_published_at_ms":None,
                "symbols":[self.scanner.empty(s,status) for s in SYMBOLS],
                "scanner_only":True,"order_routing_enabled":False,"owns_broker_websocket":False,
                "time_freshness_gate":False,
                "futures_intelligence_enabled":self.scanner.futures_intelligence}

    def performance(self,cpu):
        # Current calculation plus prior complete cycle (publication and
        # optional recovery included). A single publication cannot measure
        # its own write and post-publication work before it finishes.
        # Background counters/outcome describe completed prior cycles; zero
        # faults alone does not prove recovery ran (it may have been deferred).
        return {"cycles":self.cycles,"reused_frames":self.reused,"cycle_cpu_ms":round(cpu,3),
                "max_cpu_ms":round(self.max_cpu_ms,3),
                "previous_total_cpu_ms":round(self.last_cycle_total_cpu_ms,3),
                "previous_wall_ms":round(self.last_cycle_wall_ms,3),
                "max_total_cpu_ms":round(self.max_cycle_total_cpu_ms,3),
                "max_wall_ms":round(self.max_cycle_wall_ms,3),
                "previous_publish_ms":round(self.last_publish_ms,3),
                "previous_background_ms":round(self.last_background_ms,3),
                "cpu_budget_ms":CYCLE_CPU_BUDGET_MS,"over_budget_cycles":self.over_budget_cycles,
                "peak_rss_kib":resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                "background_deferrals":self.background_deferrals,"background_faults":self.background_faults,
                "background_attempts":self.background_attempts,
                "previous_background_outcome":self.last_background_outcome,
                "input_bytes":self.reader.bytes_read,"input_faults":self.input_faults,
                "option_read_faults":self.option_read_faults,"option_integrity_faults":self.scanner.options.faults,
                "publication_faults":self.publication_faults,"publication_fallbacks":self.publication_fallbacks,
                "consecutive_publication_failures":self.consecutive_publication_failures}

    def _publish(self,output,cpu):
        output.update({"published_at_ms":time.time_ns()//1_000_000,"performance":self.performance(cpu)})
        try:
            write_snapshot(self.result,output,max_bytes=RESULT_MAX_BYTES)
            self.consecutive_publication_failures=0
            return True
        except (OSError,ValueError,TypeError,OverflowError,RecursionError) as exc:
            self.publication_faults+=1
            self.consecutive_publication_failures+=1
            if time.monotonic()-self.last_error_log>=60:
                logger.warning("Positioning worker publication failed",exc_info=True)
                self.last_error_log=time.monotonic()
            if not isinstance(exc,OSError):
                # Do not indefinitely expose the previous successful result
                # if a newly calculated payload cannot be safely serialized.
                fallback=self.safe_output("PUBLICATION_ERROR")
                self.publication_fallbacks+=1
                fallback.update({"published_at_ms":time.time_ns()//1_000_000,
                                 "performance":self.performance(cpu)})
                try:
                    write_snapshot(self.result,fallback,max_bytes=RESULT_MAX_BYTES)
                except (OSError,ValueError,TypeError,OverflowError,RecursionError):
                    self.publication_fallbacks-=1
            # Even a successful non-actionable fallback is NOT a successful
            # scanner cycle: withhold watchdog ack until normal recovery.
            return False

    def cycle(self):
        started=time.process_time()
        wall_started=time.perf_counter()
        self.cycles+=1
        frame=None
        published=False
        publish_ms=background_ms=0.
        background_outcome="NOT_RUN"
        try:
            try:
                frame,unchanged=self.reader.read(self.feed)
                self.reused+=int(unchanged)
                output=self.scanner.step(frame,not unchanged,option_frame=self.read_options())
            except (OSError,ValueError,TypeError,KeyError,RecursionError,OverflowError,AttributeError):
                self.input_faults+=1
                self.reader.clear()
                # Keep last computed state private during unavailable transport.
                output=self.safe_output("SOURCE_UNAVAILABLE")
                frame=None
            if self.daily_context is not None:
                for row in output["symbols"]:
                    try:
                        symbol=row["underlying"]
                        lane=self.scanner.lanes[symbol,"index"]
                        spot=(lane.tape.rows[-1] if lane.tape.rows and
                              row["status"]=="CALCULATED" and
                              output["input_status"]=="TRACKING" and
                              (symbol,"index") not in self.scanner.recovery.gap_lanes else None)
                        row["daily_context"]=self.daily_context.view(time.time_ns()//1_000_000,symbol,spot)
                        from app.scanner.common_daily_evidence import positioning_evidence
                        row["daily_context"]["strategy_evidence"]=positioning_evidence(row["daily_context"])
                    except Exception:
                        row["daily_context"]={"quality":"UNAVAILABLE"}
            cpu=(time.process_time()-started)*1000
            self.max_cpu_ms=max(self.max_cpu_ms,cpu)
            publish_started=time.perf_counter()
            published=self._publish(output,cpu)
            publish_ms=(time.perf_counter()-publish_started)*1000
            if not published:return False
            notify("WATCHDOG=1" if self.ready else "READY=1\nWATCHDOG=1")
            self.ready=True
            if frame and output["input_status"] in {"TRACKING","PARTIAL_FRAME"}:
                used=(time.process_time()-started)*1000
                # Only optional background reads defer. Every admitted
                # arrival in the supplied frame has already been processed.
                # A bounded turn prevents permanent recovery starvation.
                if (used>=CYCLE_CPU_BUDGET_MS-BACKGROUND_HEADROOM_MS and
                        self.consecutive_background_deferrals<MAX_BACKGROUND_DEFERRALS):
                    self.background_deferrals+=1
                    self.consecutive_background_deferrals+=1
                    background_outcome="DEFERRED"
                else:
                    self.consecutive_background_deferrals=0
                    bg_started=time.perf_counter()
                    self.background_attempts+=1
                    try:
                        self.scanner.recover_one(frame)
                        background_outcome="COMPLETED"
                    except Exception:
                        self.background_faults+=1
                        background_outcome="FAULT"
                        if time.monotonic()-self.last_background_log>=60:
                            logger.warning("Optional positioning recovery stage failed",exc_info=True)
                            self.last_background_log=time.monotonic()
                    background_ms=(time.perf_counter()-bg_started)*1000
            return True
        finally:
            total=(time.process_time()-started)*1000
            wall=(time.perf_counter()-wall_started)*1000
            self.last_cycle_total_cpu_ms=total
            self.last_cycle_wall_ms=wall
            self.last_publish_ms=publish_ms
            self.last_background_ms=background_ms
            self.last_background_outcome=background_outcome
            self.max_cycle_total_cpu_ms=max(self.max_cycle_total_cpu_ms,total)
            self.max_cycle_wall_ms=max(self.max_cycle_wall_ms,wall)
            self.over_budget_cycles+=int(total>CYCLE_CPU_BUDGET_MS)



def run():
    daily_context=None
    if os.environ.get("INDEX_DAILY_CONTEXT")=="1":
        from app.scanner.vptx_daily_context import DailyContextReader
        daily_context=DailyContextReader()
    runtime = Runtime(daily_context=daily_context,
                      futures_intelligence=os.environ.get("POSITIONING_FUTURES_INTELLIGENCE") == "1")
    while True:
        start = time.monotonic()
        runtime.cycle()
        # Processing cadence only, not source timestamp rejection.
        time.sleep(max(.1,.5-(time.monotonic()-start)))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
