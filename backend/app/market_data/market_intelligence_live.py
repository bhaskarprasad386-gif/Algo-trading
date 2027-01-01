"""Independent bounded live lane and compact scanner context.

The runner offers canonical records once its *ingress queue* accepts them,
before durable admission/ACK. The journal delivery path is not modified.
The lane may degrade/fence itself, never drop or acknowledge recorder events.
All indicators, session state and mailbox I/O run outside broker callbacks.
"""
from __future__ import annotations

import json
import os
from collections import deque
from copy import deepcopy
from dataclasses import asdict, dataclass, replace
from datetime import date, datetime, time as day_time
from math import isfinite
from pathlib import Path
from queue import Empty, Full, Queue
from threading import Event, Thread, Lock
from time import monotonic_ns, time_ns
from uuid import uuid4
from zoneinfo import ZoneInfo

from .market_intelligence_live_evidence import PreviousPriceZoneTracker
from .market_intelligence_directional import (
    SCANNERS, closed_structure, directional_evidence, option_context, packet_positioning,
)
from .market_intelligence_coordinator import IntelligenceRoster, LiveMarketIntelligence, observation_from_record
from .market_intelligence_previous_session import ContractIdentity, capture_near_close_reference
from .market_intelligence_reference_store import (
    SessionReference, SessionReferenceStore, SessionPriceContext, SessionContractMetadata, SessionOIPriceZone, previous_trading_session, nfo_session_day,
)

NANO = 1_000_000_000
IST = ZoneInfo("Asia/Kolkata")
SYMBOLS = ("NIFTY", "BANKNIFTY")
DEFAULT_MAILBOX = "/run/algo-vptx-feed/market-intelligence.json"
MAX_FRAME_BYTES = 512 * 1024
MAX_SOURCE_AGE_NS = 5 * NANO


def configured_mode() -> str:
    value = os.environ.get("ALGO_MARKET_INTELLIGENCE_MODE", "off").strip().lower()
    if value not in {"off", "observe", "enforce"}:
        return "off"
    return value


def identity_from_descriptor(descriptor) -> ContractIdentity:
    return ContractIdentity(str(descriptor.underlying), str(descriptor.key.exchange),
                            str(descriptor.key.token), str(descriptor.expiry),
                            str(descriptor.instrument_type).upper(), descriptor.strike,
                            descriptor.option_type)


def _stamp(day: date, hour: int, minute: int) -> int:
    return int(datetime.combine(day, day_time(hour, minute), IST).timestamp()) * NANO


@dataclass(frozen=True, slots=True)
class _Roster:
    generation: int
    revision: int
    descriptors: tuple


@dataclass(frozen=True, slots=True)
class _Delivery:
    roster: _Roster
    record: object
    queued_ns: int


class _SessionPrices:
    def __init__(self):
        self.first = self.last = None
        self.high = self.low = None
        self.volume = None
        self.weighted = 0.0
        self.traded = 0
        self.continuous = True

    def observe(self, row):
        if self.last is not None and row.timestamp_ns <= self.last:
            return
        if self.first is None:
            self.first = row.timestamp_ns
        if self.last is not None and row.timestamp_ns - self.last > 60 * NANO:
            self.continuous = False
        self.high = row.price if self.high is None else max(self.high, row.price)
        self.low = row.price if self.low is None else min(self.low, row.price)
        if self.volume is not None and row.volume is not None and row.volume >= self.volume:
            delta = row.volume - self.volume
            self.traded += delta
            self.weighted += delta * row.price
        else:
            if self.last is not None:
                self.continuous = False
        self.volume, self.last = row.volume, row.timestamp_ns

    def reference(self, contract, day, close_ns):
        # Do not advertise a full-session high/low or VWAP after a late restart.
        if (not self.continuous or self.first is None or self.last is None
                or self.first > _stamp(day, 9, 15) + 60 * NANO
                or close_ns - self.last > 60 * NANO):
            return None
        return SessionPriceContext(contract, self.high, self.low, self.volume,
                                   self.weighted / self.traded if self.traded else None)


class MarketIntelligenceLiveLane:
    """One process owner; independent, bounded worker and EOD persistence lane."""
    def __init__(self, *, mailbox: Path, reference_directory: Path,
                 capacity: int = 8192, clock=time_ns, calendar=nfo_session_day):
        if type(capacity) is not int or capacity < 1:
            raise ValueError("invalid intelligence queue capacity")
        self.mailbox, self.reference_directory = Path(mailbox), Path(reference_directory)
        self._capacity, self._clock, self._calendar = capacity, clock, calendar
        self._queue = Queue(maxsize=capacity)
        self._io = Queue(maxsize=4)
        self._stop = Event()
        # Ingress/control metadata has its own short producer lock. No
        # consumer computation, native IV validation, diagnostic sampling,
        # frame history, or filesystem operation may acquire this lock.
        # The raw transport calls offer/configure/fence under its own
        # serialization lock, so waiting on the frame lock would spread a
        # derived worker stall to every broker socket group.
        self._ingress_lock = Lock()
        # The sampler may validate an entire native IV batch. Keep its
        # lock away from the frame reader as well as raw ingress.
        self._native_lock = Lock()
        self._lock = Lock()
        self._roster = None
        self._revision = 0
        self._instance = uuid4().hex
        self._fenced = False
        self._worker = self._writer = self._mailbox_worker = None
        self._ipc_error = None
        self._latest = None
        self._history = deque(maxlen=8)
        self._processed = self._rejected = self._overflow = 0
        self._last_lag_ns = self._max_lag_ns = 0
        self._error = None
        self._reference_status = "UNAVAILABLE"
        self._reference_result = None
        self._current_day = None
        self._calendar_cache = {}
        self._state_roster = None
        self._states = {}
        self._contracts = {}
        self._spot = {}
        self._micro = {s: deque(maxlen=256) for s in SYMBOLS}
        self._provider_sessions = {}
        self._retired_provider_sessions = {}
        self._directional_states = {}
        self._live_zones = {}
        self._flow_buckets = {s:{} for s in SYMBOLS}
        self._strike_peaks = {}
        self._packet_oi = {}
        self._packet_oi_change = {}
        self._option_quotes = {}
        self._native_inbox = {}
        self._native_captures = {}
        self._native_first_quote = {}
        self._previous_zones = {}
        self._session_oi_zones = {}
        self._close_samples = {}
        self._price_context = {}
        self._finalized = set()
        self._previous_day = None
        self._publish_ns = 0

    @property
    def instance(self):
        return self._instance

    def configure(self, generation, descriptors):
        # Control plane only; never acquire lifecycle/registry locks from the
        # broker callback. A retired descriptor cannot mutate a new roster.
        descriptors = tuple(sorted(descriptors, key=lambda x: x.key.value))
        with self._ingress_lock:
            prior = self._roster
            if prior is not None and prior.generation == generation and prior.descriptors == descriptors:
                return
            self._revision += 1
            self._roster = _Roster(generation, self._revision, descriptors)
            # Do not wait to clear worker/frame state. All consumers check
            # the immutable roster revision at read/publication time.
            # Old native captures are roster-tagged and cannot be reused.

    def start(self):
        if self._worker is not None and self._worker.is_alive():
            return
        if any(w is not None and w.is_alive() for w in (self._writer,self._mailbox_worker)):
            raise RuntimeError("previous intelligence writer still stopping")
        self._stop.clear()
        self._worker = Thread(target=self._run, name="market-intelligence-live", daemon=True)
        self._writer = Thread(target=self._run_io, name="market-intelligence-reference", daemon=True)
        self._mailbox_worker = Thread(target=self._run_mailbox, name="market-intelligence-mailbox", daemon=True)
        self._writer.start()
        self._mailbox_worker.start()
        self._worker.start()

    def fence(self, reason):
        with self._ingress_lock:
            # Keep the first causal fault (overflow, roster, worker error).
            # No frame lock is needed to invalidate all published evidence:
            # readers check the monotonic fence even during a stalled writer.
            if not self._fenced:
                self._error = reason
                self._fenced = True

    def strategy_available(self) -> bool:
        # Advisory availability only, never an intelligence frame or an ACK.
        # No diagnostic snapshot lock on the raw projection worker. Fencing
        # is monotonic within this lane; read_frames still validates under lock.
        worker = self._worker
        return bool(worker is not None and worker.is_alive()
                    and not self._stop.is_set() and not self._fenced)

    def offer(self, record, generation) -> bool:
        # No strategy, broker, SQLite, fsync, JSON, or callback invocation.
        with self._ingress_lock:
            roster = self._roster
            if self._fenced or self._stop.is_set() or roster is None or roster.generation != generation:
                self._rejected += 1
                return False
            try:
                self._queue.put_nowait(_Delivery(roster, record, monotonic_ns()))
                return True
            except Full:
                self._overflow += 1
                self._error = "INTELLIGENCE_QUEUE_OVERFLOW"
                self._fenced = True
                return False

    def offer_native_iv(self, rows, generation, *, sampled_ns):
        """Existing Angel One sampler -> bounded latest capture mailbox.

        Separate capture and quote clocks; no new socket, disk, or ACK. The
        worker alone matches captures to active shared quotes and epochs.
        """
        if type(sampled_ns) is not int or sampled_ns<=0:
            return False
        if not isinstance(rows,(list,tuple)):
            return False
        rows=tuple(rows)
        if len(rows)>48:
            return False
        with self._native_lock:
            roster=self._roster
            if roster is None or roster.generation!=generation or self._fenced or self._stop.is_set():
                return False
            active={(str(d.key.token),d.underlying,str(d.expiry),d.strike,d.option_type)
                    for d in roster.descriptors if d.instrument_type=="option"}
            # Configure never waits for this lock. Evict stale roster captures
            # here, including when several rotations occur before a drain.
            self._native_inbox = {key:value for key,value in self._native_inbox.items()
                                  if value[0] is roster and key in active}
            for row in rows:
                try:
                    key=(str(row.token),row.underlying,str(row.expiry),row.strike,row.option_type)
                    captured,quote,at=row.iv_timestamp_ns,row.source_timestamp_ns,row.sampled_at_ns
                    if (key not in active or row.iv_input!="BROKER_NATIVE" or row.iv_source!="ANGEL_ONE"
                            or type(row.iv) not in (int,float) or not isfinite(row.iv) or row.iv<=0
                            or any(type(t) is not int for t in (captured,quote,at))
                            or not 0<captured<=at<=sampled_ns or not 0<quote<=at
                            or sampled_ns-captured>60*NANO or sampled_ns-quote>5*NANO):
                        continue
                    old=self._native_inbox.get(key)
                    if old and captured<old[1]:
                        continue
                    value=None if old and captured==old[1] and old[2]!=row.iv else row.iv
                    self._native_inbox[key]=(roster,captured,value,at,quote)
                except (AttributeError,TypeError,ValueError):
                    continue
            return not self._fenced and self._roster is roster

    def _drain_native_iv(self, now):
        with self._native_lock:
            incoming,self._native_inbox=self._native_inbox,{}
        active={(c.token,c.underlying,c.expiry,c.strike,c.option_type):c
                for c,d in self._contracts.values() if c is not None and c.instrument_kind=="OPTION"}
        for key,(roster,captured,value,at,quote) in incoming.items():
            c=active.get(key)
            first=self._native_first_quote.get(c)
            if (roster!=self._state_roster or first is None or captured<first
                    or quote<first or not 0<=now-captured<=60*NANO or at>now):
                continue
            previous=self._native_captures.get(c)
            if previous and captured<previous[0]:
                continue
            if previous and captured==previous[0] and previous[1]!=value:
                value=None  # conflicting same-capture IV, wait for newer capture
            self._native_captures[c]=(captured,value,at)

    def stop(self, timeout=2.0):
        self.fence("INTELLIGENCE_STOPPED")
        self._stop.set()
        for worker in (self._worker, self._writer, self._mailbox_worker):
            if worker is not None and worker.ident is not None:
                worker.join(timeout)
        return not any(w is not None and w.is_alive() for w in (self._worker,self._writer,self._mailbox_worker))

    def _current_frames_locked(self, roster):
        # Only the frame state lock is held. The ingress roster is immutable
        # and assigned atomically; stale frames cannot reappear after A->B->A
        # because each changed roster receives a new revision.
        if self._fenced or roster is None or roster is not self._roster:
            return ()
        return tuple(frame for frame in self._history
                     if frame["generation"] == roster.generation
                     and frame["roster_revision"] == roster.revision)

    def snapshot(self):
        with self._lock:
            roster = self._roster
            frames = self._current_frames_locked(roster)
            return {"enabled": not self._stop.is_set(), "instance": self._instance,
                    "roster_revision": roster.revision if roster is not None and not self._fenced else None,
                    "fenced": self._fenced, "error": self._error, "queue_depth": self._queue.qsize(),
                    "queue_capacity": self._capacity, "processed": self._processed,
                    "rejected": self._rejected, "overflow": self._overflow,
                    "last_lag_ns": self._last_lag_ns, "max_lag_ns": self._max_lag_ns,
                    "previous_session_reference": self._reference_status,
                    "mailbox_error": self._ipc_error,
                    "latest_as_of_ns": frames[-1]["as_of_ns"] if frames and not self._fenced and self._roster is roster else None,
                    "worker_alive": bool(self._worker and self._worker.is_alive())}

    def read_frames(self):
        # Frames are never mutated after publication; always return fresh
        # containers to consumers, and fence an overflow immediately.
        with self._lock:
            roster = self._roster
            frames = self._current_frames_locked(roster)
        copied = deepcopy(frames)
        # A slow scanner copy must not return a frame from a retired revision
        # or a lane fenced while the copy was in progress.
        return copied if not self._fenced and self._roster is roster else ()

    def _on_roster(self, roster, day):
        if self._state_roster == roster and self._current_day == day:
            return
        day_changed = self._current_day != day
        generation_changed = (self._state_roster is not None and
                              self._state_roster.generation != roster.generation)
        previous_states = self._states
        old_contracts = self._contracts
        self._state_roster, self._current_day = roster, day
        self._states, self._contracts = {}, {}
        if day_changed or generation_changed:
            self._spot = {}
            self._provider_sessions = {}
            self._retired_provider_sessions = {}
            self._directional_states.clear()
            self._live_zones.clear()
            self._flow_buckets = {s:{} for s in SYMBOLS}
            self._strike_peaks.clear()
            self._micro = {s: deque(maxlen=256) for s in SYMBOLS}
            self._close_samples, self._price_context = {}, {}
            self._packet_oi, self._packet_oi_change = {}, {}
            self._option_quotes, self._previous_zones, self._session_oi_zones = {}, {}, {}
            self._native_captures.clear()
            self._native_first_quote.clear()
            self._finalized.intersection_update({day})
        if day_changed:
            self._previous_day = previous_trading_session(day, is_session=self._calendar)
            self._reference_result = None
            self._reference_status = "LOADING" if self._previous_day else "UNAVAILABLE"
            if self._previous_day:
                self._offer_io(("load", self._previous_day))
        for symbol in SYMBOLS:
            active = tuple(d for d in roster.descriptors if d.underlying == symbol)
            futures = tuple(d for d in active if d.instrument_type == "future")
            if len(futures) != 1:
                continue
            opts = tuple(d for d in active if d.instrument_type == "option"
                         and str(d.expiry_type).upper() == ("WEEKLY" if symbol == "NIFTY" else "MONTHLY"))
            future = identity_from_descriptor(futures[0])
            options = tuple(identity_from_descriptor(d) for d in opts)
            try:
                family = IntelligenceRoster(day,roster.generation,future,options)
                old = previous_states.get(symbol)
                if old is not None and old.roster.future == future and old.roster.generation == roster.generation and not day_changed:
                    old.reconfigure_options(family)
                    state = old
                else:
                    state = LiveMarketIntelligence(family)
                    self._micro[symbol].clear()
                    self._directional_states.pop(symbol, None)
                    self._live_zones.pop(symbol, None)
                    self._flow_buckets[symbol].clear()
                    self._strike_peaks.pop(symbol,None)
            except ValueError:
                continue
            self._states[symbol] = state
            for d in (futures[0], *opts):
                self._contracts[d.key.value] = (identity_from_descriptor(d), d)
            for d in active:
                if d.instrument_type == "index":
                    self._contracts[d.key.value] = (None, d)
        active = {c for c,d in self._contracts.values() if c is not None}
        self._provider_sessions = {k:v for k,v in self._provider_sessions.items()
                                   if k in self._contracts and old_contracts.get(k) == self._contracts[k]}
        self._retired_provider_sessions = {k:v for k,v in self._retired_provider_sessions.items()
                                           if k in self._contracts and old_contracts.get(k) == self._contracts[k]}
        for name in ("_close_samples","_price_context","_packet_oi","_packet_oi_change","_option_quotes","_previous_zones","_session_oi_zones","_native_captures","_native_first_quote"):
            setattr(self,name,{c:v for c,v in getattr(self,name).items() if c in active})

    def _offer_io(self, job):
        try:
            self._io.put_nowait(job)
            return True
        except Full:
            self._reference_status = "REFERENCE_QUEUE_FULL_UNAVAILABLE"
            return False

    def _handle(self, delivery, now):
        if now <= 0 or self._fenced or self._roster != delivery.roster:
            self._rejected += 1
            return
        row = delivery.record
        ts = getattr(row, "exchange_timestamp_ns", None)
        if type(ts) is not int or not 0 < ts <= now or now - ts > MAX_SOURCE_AGE_NS:
            self._rejected += 1
            return
        day = datetime.fromtimestamp(ts / NANO, IST).date()
        session = self._calendar_cache.get(day)
        if session is None:
            session = (self._calendar(day) is True,_stamp(day,9,15),_stamp(day,15,30))
            self._calendar_cache = {day:session}
        if not session[0] or not session[1] <= ts <= session[2]:
            self._rejected += 1
            return
        if self._current_day is not None and day < self._current_day:
            self._rejected += 1
            return
        if self._current_day is not None and day != self._current_day:
            self._finalize(now)
        self._on_roster(delivery.roster, day)
        selected = self._contracts.get(row.instrument.value)
        if selected is None:
            self._rejected += 1
            return
        contract, descriptor = selected
        if (row.symbol != descriptor.symbol or row.underlying != descriptor.underlying
                or getattr(row.instrument_type, "value", row.instrument_type) != descriptor.instrument_type):
            self._rejected += 1
            return
        sid = getattr(row, "provider_session_id", None)
        prior_sid = self._provider_sessions.get(row.instrument.value)
        if prior_sid is not None and prior_sid != sid:
            retired = self._retired_provider_sessions.setdefault(row.instrument.value, set())
            if sid is None or sid in retired:
                self._rejected += 1
                return
            if len(retired) >= 8:
                self.fence("INTELLIGENCE_PROVIDER_EPOCH_CHURN")
                return
            retired.add(prior_sid)
            # Do not join pressure history across a websocket epoch.
            symbol = descriptor.underlying
            if symbol in self._states:
                self._states[symbol] = LiveMarketIntelligence(self._states[symbol].roster)
                self._micro[symbol].clear()
            self._directional_states.pop(symbol, None)
            self._live_zones.pop(symbol, None)
            self._flow_buckets[symbol].clear()
            self._strike_peaks.pop(symbol,None)
            self._previous_zones = {c:v for c,v in self._previous_zones.items() if c.underlying != symbol}
            self._spot.pop(symbol,None)
            for name in ("_close_samples","_price_context","_packet_oi","_packet_oi_change","_option_quotes","_session_oi_zones","_native_captures","_native_first_quote"):
                setattr(self,name,{c:v for c,v in getattr(self,name).items() if c.underlying != symbol})
            with self._lock:
                self._latest = None
                self._history.clear()
            self._provider_sessions.pop(row.instrument.value,None)
            self._rejected += 1
            if sid is not None:
                self._provider_sessions[row.instrument.value] = sid
            return
        if sid is not None:
            self._provider_sessions[row.instrument.value] = sid
        if contract is None:
            if type(row.ltp) in (int,float) and isfinite(row.ltp) and row.ltp > 0:
                if self._spot.get(descriptor.underlying, (0,))[0] < ts:
                    self._spot[descriptor.underlying] = (ts, row.ltp)
            return
        # The canonical packet contains no verified dedicated OI timestamp.
        # Keep raw OI for near-close capture only when it is directly present
        # in the packet; intraday velocity stays UNKNOWN, never fabricated.
        observed = observation_from_record(row, contract)
        if observed is None:
            self._rejected += 1
            return
        state = self._states.get(contract.underlying)
        if state is None or not state.accept(contract, observed, generation=delivery.roster.generation,
                                             session_day=day):
            self._rejected += 1
            return
        if contract.instrument_kind == "OPTION":
            self._native_first_quote.setdefault(contract,ts)
            self._option_quotes[contract] = {"token":contract.token,"strike":contract.strike,
                "side":contract.option_type,"expiry":contract.expiry,"quote_ns":ts,
                "bid":row.bid,"ask":row.ask}
        if contract.instrument_kind == "FUTURE":
            self._micro[contract.underlying].append((ts, row.ltp, row.bid, row.ask, row.bid_qty, row.ask_qty))
            # Incremental minute flow proxy: O(1) per packet, <=61 buckets.
            if (row.bid_qty is not None and row.ask_qty is not None and row.bid_qty+row.ask_qty>0
                    and row.bid is not None and row.ask is not None and 0<row.bid<=row.ask):
                bucket=(ts//(60*NANO)+1)*60*NANO
                buckets=self._flow_buckets[contract.underlying]
                flow=buckets.setdefault(bucket,[0.,0])
                flow[0]+=(row.bid_qty-row.ask_qty)/(row.bid_qty+row.ask_qty)
                flow[1]+=1
                while buckets and next(iter(buckets))<=bucket-3660*NANO:
                    del buckets[next(iter(buckets))]
        prices = self._price_context.setdefault(contract, _SessionPrices())
        prices.observe(observed)
        raw = getattr(row, "payload", {})
        raw_oi = raw.get("open_interest") if hasattr(raw, "get") else None
        if type(raw_oi) is int and raw_oi == observed.oi and raw_oi >= 0:
            old_oi = self._packet_oi.get(contract)
            if old_oi is not None and raw_oi != old_oi[1]:
                if contract.instrument_kind=="FUTURE" and 0<ts-old_oi[0]<=60*NANO:
                    zones = list(self._session_oi_zones.get(contract,()))
                    zones.append(SessionOIPriceZone(contract,min(old_oi[2],row.ltp),max(old_oi[2],row.ltp),
                                                   old_oi[0],ts,raw_oi-old_oi[1]))
                    # EOD reference memory retains 12 strongest observations,
                    # not merely the most recent changes. No summed price-level OI.
                    self._session_oi_zones[contract]=tuple(sorted(
                        sorted(zones,key=lambda z:(abs(z.delta),z.last_ns),reverse=True)[:12],
                        key=lambda z:z.last_ns))
                    tracker = self._live_zones.setdefault(contract.underlying, PreviousPriceZoneTracker(None))
                    tracker.add_packet_zone(
                        name=f"PACKET_{ts}", low=min(old_oi[2],row.ltp), high=max(old_oi[2],row.ltp),
                        side=("SUPPORT" if row.ltp>old_oi[2] else "RESISTANCE" if row.ltp<old_oi[2] else "NEUTRAL"),
                        source_ns=ts, delta=raw_oi-old_oi[1])
                self._packet_oi_change[contract] = {"delta":raw_oi-old_oi[1],
                    "observed_at_ns":ts,"previous_observed_at_ns":old_oi[0],
                    "velocity":None,"acceleration":None,
                    "price_delta":row.ltp-old_oi[2],
                    "provenance":"BROKER_PACKET_OBSERVED_OI_NOT_UPDATE_TIME"}
            self._packet_oi[contract] = (ts,raw_oi,row.ltp)
        if (type(raw_oi) is int and raw_oi == observed.oi and raw_oi >= 0
                and _stamp(day,15,30) - ts <= 300*NANO):
            reference = capture_near_close_reference(contract, day, _stamp(day,15,30),
                                                     replace(observed, oi_timestamp_ns=ts))
            if reference:
                self._close_samples[contract] = replace(reference, provenance="BROKER_PACKET_OBSERVED_OI_NOT_UPDATE_TIME")
        self._processed += 1
        self._last_lag_ns = max(0, monotonic_ns()-delivery.queued_ns)
        self._max_lag_ns = max(self._max_lag_ns,self._last_lag_ns)

    def _finalize(self, now):
        day = self._current_day
        if (day is None or day in self._finalized or now < _stamp(day,15,30)
                or self._fenced or self._roster != self._state_roster):
            return
        # A complete closing roster includes both futures and all matched
        # currently selected options. A rotated-out contract is never reused.
        expected = tuple(c for c,d in self._contracts.values() if c is not None)
        if (len(self._states) != 2 or any(len(s.roster.options) != (26 if symbol == "NIFTY" else 22)
                                         for symbol,s in self._states.items())
                or not expected or set(expected) != set(self._close_samples)):
            self._reference_status = "INCOMPLETE_CLOSE_UNAVAILABLE"
            return
        contexts = tuple(c for contract, p in self._price_context.items()
                         if (c := p.reference(contract,day,_stamp(day,15,30))) is not None)
        ref = SessionReference(day,_stamp(day,15,30),expected,
                               tuple(self._close_samples[c] for c in expected),contexts,
                               tuple(SessionContractMetadata(c,d.symbol,d.lot_size)
                                     for c,d in self._contracts.values() if c is not None),
                               tuple(z for c in expected for z in self._session_oi_zones.get(c,())))
        if self._offer_io(("finalize",ref,now)):
            self._finalized.add(day)
            self._reference_status = "FINALIZE_QUEUED"

    def _publish(self, now):
        if self._fenced or self._roster != self._state_roster or not self._states:
            return
        if self._current_day is None or not _stamp(self._current_day,9,15) <= now <= _stamp(self._current_day,15,30):
            return
        if now - self._publish_ns < 250_000_000:
            return
        self._drain_native_iv(now)
        result = {}
        reference = self._reference_result
        prior = reference[1] if reference is not None and reference[0] == self._previous_day else None
        full_ref = reference[2] if prior is not None and len(reference)>2 else None
        for symbol,state in self._states.items():
            snap = state.publish(now_ns=now, previous_session=prior, expected_previous_session=self._previous_day)
            observation = snap.observation
            latest = observation.observations[-1] if observation.observations else None
            spot = self._spot.get(symbol)
            quote_tail = tuple(q for q in self._micro[symbol] if 0 <= now-q[0] <= 3*NANO)
            # Compact, bounded revision; no rolling observation arrays across IPC.
            packet_oi = self._packet_oi.get(snap.contract)
            prior_oi = (prior.compare(snap.contract,current_oi=packet_oi[1],
                                      current_oi_timestamp_ns=packet_oi[0],now_ns=now)
                        if prior is not None and packet_oi is not None else snap.previous_session_oi)
            packet_change = self._packet_oi_change.get(snap.contract)
            option_changes = [dict(contract=asdict(c),**change) for c,change in self._packet_oi_change.items()
                              if c.underlying==symbol and c.instrument_kind=="OPTION"
                              and 0 <= now-change["observed_at_ns"] <= 300*NANO]
            previous_zones = ()
            flow_by_end = {end:total/count for end,(total,count) in self._flow_buckets[symbol].items()
                           if count>=2 and end<=now}
            if full_ref is not None:
                previous_price = next((p for p in full_ref.price_context if p.contract==snap.contract),None)
                if previous_price is not None or any(z.contract==snap.contract for z in full_ref.packet_oi_zones):
                    tracker = self._previous_zones.get(snap.contract)
                    if tracker is None:
                        tracker = self._previous_zones[snap.contract] = PreviousPriceZoneTracker(previous_price)
                        closing = next((r.price for r in full_ref.observations if r.contract==snap.contract),None)
                        for i,z in enumerate(q for q in full_ref.packet_oi_zones if q.contract==snap.contract):
                            side=("SUPPORT" if closing is not None and closing>z.high else
                                  "RESISTANCE" if closing is not None and closing<z.low else "NEUTRAL")
                            tracker.add_zone(f"OI_ASSOCIATED_{i+1}",z.low,z.high,side,z.provenance)
                    previous_zones = tracker.observe(snap.candles_1m.completed,flow_by_end=flow_by_end)
            strike_reference=[]
            if full_ref is not None:
                active_options=set(state.roster.options)
                for ref in sorted((r for r in full_ref.observations if r.contract in active_options),
                                  key=lambda r:(-r.oi,r.contract.token))[:8]:
                    live_oi=self._packet_oi.get(ref.contract)
                    comp=prior.compare(ref.contract,current_oi=live_oi[1] if live_oi else None,
                        current_oi_timestamp_ns=live_oi[0] if live_oi else None,now_ns=now)
                    strike_reference.append({"contract":asdict(ref.contract),"comparison":asdict(comp)})
            live_tracker = self._live_zones.get(symbol)
            if live_tracker:
                live_tracker.levels = {k:z for k,z in live_tracker.levels.items()
                                       if 0 <= now-z["source_ns"] <= 3600*NANO}
            live_zones = live_tracker.observe(snap.candles_1m.completed,flow_by_end=flow_by_end) if live_tracker else ()
            option_evidence = option_context(state.roster.options,self._option_quotes,self._packet_oi,
                                              self._packet_oi_change,snap.contract,latest,now_ns=now,
                                              required_pair_count=13 if symbol=="NIFTY" else 11)
            # Peak migration is meaningful only for an unchanged exact active
            # roster. Compare an earlier observed peak, not absent strikes.
            signature = state.roster.options
            stored_roster, history = self._strike_peaks.get(symbol,(None,deque(maxlen=61)))
            if stored_roster != signature:
                history=deque(maxlen=61)
            if option_evidence["status"]=="COMPLETE_OBSERVED_PAIRS":
                peaks=option_evidence["peaks"]
                while history and now-history[0][0]>3600*NANO:
                    history.popleft()
                baseline=next((old for at,old in reversed(history) if now-at>=300*NANO),None)
                if baseline:
                    option_evidence["migration"]={"status":"SAME_ROSTER_OBSERVED_PEAK_SHIFT",
                        "ce_strike_shift":peaks["ce"]["strike"]-baseline["ce"]["strike"],
                        "pe_strike_shift":peaks["pe"]["strike"]-baseline["pe"]["strike"]}
                if not history or now-history[-1][0]>=60*NANO:
                    history.append((now,deepcopy(peaks)))
            else:
                history.clear()
            self._strike_peaks[symbol]=(signature,history)
            symbol_data = {
                "status": snap.status, "revision": snap.revision, "contract": asdict(snap.contract),
                "future_key": next(key for key,(c,d) in self._contracts.items() if c == snap.contract),
                "option_expiry": state.roster.options[0].expiry if len(state.roster.options) == (26 if symbol == "NIFTY" else 22) else None,
                "coverage_ns": observation.contiguous_coverage_ns,
                "source_ns": latest.timestamp_ns if latest else None,
                "windows": [asdict(w) for w in snap.windows],
                "indicators": [asdict(i) for i in snap.closed_indicators],
                "previous_oi": asdict(prior_oi) if prior_oi else None,
                "packet_oi_change":packet_change if packet_change and 0 <= now-packet_change["observed_at_ns"] <= 300*NANO else None,
                "packet_option_oi_changes":option_changes,
                "option_quotes":[dict(q) for c,q in self._option_quotes.items()
                                 if c.underlying==symbol and 0<=now-q["quote_ns"]<=2*NANO],
                "native_iv":[{"token":c.token,"strike":c.strike,"side":c.option_type,"expiry":c.expiry,
                              "iv_ns":capture[0],"iv":capture[1],"sampled_ns":capture[2],
                              "source":"ANGEL_ONE","quote_ns":self._option_quotes[c]["quote_ns"]}
                             for c,capture in self._native_captures.items()
                             if c.underlying==symbol and capture[1] is not None
                             and 0<=now-capture[0]<=60*NANO and c in self._option_quotes
                             and 0<=now-self._option_quotes[c]["quote_ns"]<=2*NANO],
                "previous_price_zones":previous_zones,
                "live_price_zones":live_zones,
                "structure":closed_structure(snap.candles_1m.completed,now,session_open_ns=_stamp(self._current_day,9,15)),
                "last_price":latest.price if latest else None,
                "positioning":packet_positioning(packet_change,now),
                "option_context":option_evidence,
                "rollover_reference": {"status":(
                    "SAME_CONTRACT" if full_ref and any(r.contract==snap.contract for r in full_ref.observations)
                    else "ROLLOVER_ADJUSTMENT_UNAVAILABLE" if full_ref and any(
                        r.contract.underlying==symbol and r.contract.instrument_kind=="FUTURE"
                        for r in full_ref.observations) else "UNAVAILABLE")},
                "previous_strike_references":strike_reference,
                "futures_zones": [asdict(z) for z in snap.futures_zones[-12:]],
                "option_oi": [asdict(o) for o in snap.option_strike_oi],
                "spot_price": spot[1] if spot and 0 <= now-spot[0] <= 2*NANO else None,
                "basis": latest.price-spot[1] if latest and spot and abs(latest.timestamp_ns-spot[0]) <= NANO
                         and 0 <= now-spot[0] <= 2*NANO else None,
                "micro": quote_tail,
                "oi_time_quality": "UNKNOWN_PROVIDER_UPDATE_TIME",
            }
            # Per-scanner and side state only. A newer qualifying observation
            # cannot confirm an older frame. No alert or order authority here.
            previous = self._directional_states.get(symbol,{})
            states = {}
            for scanner in SCANNERS:
                states[scanner] = {}
                for direction in ("BUY","SELL"):
                    evidence = directional_evidence(scanner=scanner,direction=direction,data=symbol_data,now_ns=now)
                    prior_state = previous.get(scanner,{}).get(direction,{})
                    if evidence["state"] == "CONFIRMED":
                        since = prior_state.get("confirmed_since_ns")
                        if (prior_state.get("state") != "CONFIRMED" or type(since) is not int
                                or now - prior_state.get("as_of_ns",0) > NANO):
                            since = now
                        evidence["confirmed_since_ns"] = since
                    evidence["as_of_ns"] = now
                    states[scanner][direction] = evidence
            self._directional_states[symbol] = states
            symbol_data["directional"] = states
            result[symbol] = symbol_data
        frame = {"version":1,"instance": self._instance,"generation":self._state_roster.generation,
                 "roster_revision":self._state_roster.revision,"session_day":self._current_day.isoformat(),
                 "as_of_ns":now,"symbols":result}
        with self._lock:
            if not self._fenced and self._roster == self._state_roster:
                self._latest = frame
                self._history.append(frame)
                self._publish_ns = now

    def _run(self):
        # Only the live worker computes the observation. Existing recorder
        # worker/ACK tickets are never referenced by this lane.
        while not self._stop.is_set():
            try:
                try:
                    delivery = self._queue.get(timeout=.05)
                except Empty:
                    delivery = None
                now = self._clock()
                if delivery is not None:
                    try:
                        self._handle(delivery,now)
                    finally:
                        self._queue.task_done()
                if not self._fenced:
                    if self._queue.empty():
                        self._finalize(now)
                    self._publish(now)
            except Exception as exc:
                self.fence("INTELLIGENCE_WORKER_ERROR:"+type(exc).__name__)

    def _run_io(self):
        store = SessionReferenceStore(self.reference_directory)
        while not self._stop.is_set() or not self._io.empty():
            try:
                job = self._io.get(timeout=.1)
            except Empty:
                continue
            try:
                if job[0] == "load":
                    loaded = store.load_oi(job[1])
                    if job[1] == self._previous_day:
                        self._reference_result = (job[1],loaded,store.load(job[1]) if loaded else None)
                        self._reference_status = "AVAILABLE" if loaded else "UNAVAILABLE"
                else:
                    store.finalize(job[1],now_ns=job[2])
                    self._reference_status = "FINALIZED"
            except (OSError, ValueError, TypeError):
                self._reference_status = "REFERENCE_IO_FAILED_UNAVAILABLE"
            finally:
                self._io.task_done()

    def _run_mailbox(self):
        # Disk-backed EOD finalization must not delay the external scanner IPC.
        previous_revision = object()
        while not self._stop.is_set():
            try:
                with self._lock:
                    roster = self._roster
                    frames = self._current_frames_locked(roster)
                key = (frames[-1]["as_of_ns"],frames[-1]["roster_revision"]) if frames else None
                if key != previous_revision:
                    payload = json.dumps({"frames":frames},separators=(",",":"),allow_nan=False).encode()
                    if len(payload) > MAX_FRAME_BYTES:
                        raise ValueError("intelligence mailbox capacity")
                    if not self.mailbox.parent.is_dir():
                        raise OSError("intelligence mailbox directory unavailable")
                    temp = self.mailbox.with_name(self.mailbox.name+"."+self._instance+".tmp")
                    try:
                        temp.write_bytes(payload)
                        os.chmod(temp,0o644)
                        # Serialization and disk writes are outside all lane
                        # locks. Avoid publishing a known retired snapshot.
                        # External readers still enforce freshness/epoch;
                        # a fence racing the syscall is cleared next cycle.
                        if frames and (self._fenced or self._roster is not roster):
                            self._stop.wait(.05)
                            continue
                        os.replace(temp,self.mailbox)
                    finally:
                        temp.unlink(missing_ok=True)
                    previous_revision = key
                    self._ipc_error = None
            except (OSError,ValueError,TypeError) as exc:
                self._ipc_error = "INTELLIGENCE_IPC_FAILED:"+type(exc).__name__
            self._stop.wait(.05)
        try:
            if self.mailbox.parent.is_dir():
                self.mailbox.unlink(missing_ok=True)
        except OSError:
            pass

