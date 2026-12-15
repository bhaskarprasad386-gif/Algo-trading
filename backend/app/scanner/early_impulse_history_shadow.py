"""Opt-in, non-authoritative core history shadow over the existing hub lane.

The producer performs only bounded in-memory admission. One pump owns the
subprocess and serialization. Overflow/gap/transport errors fence this shadow;
the established local live engine remains authoritative and unchanged.
"""
from collections import deque
from threading import Condition, Thread
from .early_impulse_history_process import HistoryProcess, MAX_RECORDS


class HistoryShadow:
    def __init__(self, *, roles, underlying, epoch, generation, mono, wall,
                 capacity=256, transport_factory=HistoryProcess, selection=None,
                 confirmation_only=False, structure_context=None):
        if type(capacity) is not int or not 1 <= capacity <= 1024:
            raise ValueError("bounded shadow capacity required")
        self._setup = dict(roles=dict(roles), underlying=underlying, epoch=epoch,
                           generation=generation, mono=mono, wall=wall)
        if selection is not None:
            self._setup["selection"] = dict(selection)
        if confirmation_only:
            from .early_impulse_structure import validate_structure,session_matches
            context=validate_structure(structure_context)
            if not session_matches(wall,context["for_session"]):
                raise ValueError("shadow structure session mismatch")
            self._setup.update(confirmation_only=True,structure_context=context)
        self._factory = transport_factory
        self._capacity = capacity
        self._condition = Condition()
        self._pending = deque()
        self._thread = None
        self._stop = False
        self._retired = False
        self._status = "STARTING"
        self._reason = None
        self._generation = generation
        self._clock = mono
        self._admitted = self._processed = self._inflight = 0
        self._dropped = self._overflow = self._retired_results = 0
        self._highwater = self._batches = self._current_decisions = 0
        self._shadow_entries = self._shadow_warnings = 0
        self._option_admitted = self._option_processed = 0

    def start(self):
        with self._condition:
            if self._thread is not None or self._stop:
                raise RuntimeError("shadow cannot be restarted")
            self._thread = Thread(target=self._run, name="impulse-history-shadow", daemon=True)
            try:
                self._thread.start()
            except Exception:
                self._retired = True
                self._fence_locked("START_FAILED")
                raise

    def _fence_locked(self, reason):
        self._stop = True
        self._status = "FENCED"
        self._reason = reason
        self._dropped += len(self._pending)
        self._pending.clear()
        self._current_decisions = self._shadow_entries = self._shadow_warnings = 0
        self._condition.notify_all()

    def request_stop(self):
        with self._condition:
            if not self._stop:
                self._fence_locked("PLAN_RETIRED")
                self._status = "RETIRING"
            if self._thread is None:
                self._retired = True

    @property
    def retired(self):
        with self._condition:
            return self._retired

    def advance_generation(self, generation):
        with self._condition:
            if self._stop:
                return False
            if type(generation) is not int or generation < self._generation:
                self._fence_locked("GENERATION_REGRESSION")
                return False
            if generation != self._generation:
                self._generation = generation
                self._current_decisions = self._shadow_entries = self._shadow_warnings = 0
            return True

    def offer(self, record, generation, mono, wall):
        with self._condition:
            if self._stop:
                return False
            if generation != self._generation or mono < self._clock:
                self._fence_locked("INGRESS_DISCONTINUITY")
                return False
            if len(self._pending) + self._inflight >= self._capacity:
                self._overflow += 1
                self._fence_locked("CAPACITY_EXHAUSTED")
                return False
            self._admitted += 1
            self._option_admitted += int(record.instrument_type.value == "option")
            self._clock = mono
            self._pending.append((self._admitted, generation, mono, wall, record))
            self._highwater = max(self._highwater, len(self._pending) + self._inflight)
            self._condition.notify()
            return True

    def _run(self):
        process = None
        try:
            with self._condition:
                if self._stop:
                    return
            process = self._factory()
            if process.request("setup", **self._setup) != {"configured": True}:
                raise RuntimeError("shadow setup contract")
            with self._condition:
                if not self._stop:
                    self._status = "RUNNING"
            while True:
                with self._condition:
                    self._condition.wait_for(lambda: self._stop or bool(self._pending))
                    if self._stop:
                        return
                    batch = [self._pending.popleft() for _ in range(min(MAX_RECORDS,len(self._pending)))]
                    self._inflight = len(batch)
                # No lock across serialization or RPC. Core runner consumes
                # canonical fields only; omit arbitrary provider payload.
                events = []
                for seq, gen, mono, wall, record in batch:
                    raw = record.as_dict()
                    raw["payload"] = {}
                    events.append(dict(sequence=seq,generation=gen,mono=mono,wall=wall,record=raw))
                results = process.request("consume", events=events)
                if len(results) != len(batch):
                    raise RuntimeError("shadow result accounting")
                with self._condition:
                    self._inflight = 0
                    self._processed += len(batch)
                    self._option_processed += sum(rec.instrument_type.value == "option" for _,_,_,_,rec in batch)
                    self._batches += 1
                    for (_, gen, _, _, _), row in zip(batch, results):
                        if self._stop or gen != self._generation:
                            self._retired_results += 1
                            continue
                        self._current_decisions += int(row["decision"] is not None)
                        self._shadow_entries += int(row["shadow_entry"])
                        self._shadow_warnings += int(row["shadow_warning"])
        except Exception:
            with self._condition:
                self._dropped += self._inflight
                self._inflight = 0
                if not self._stop:
                    self._fence_locked("WORKER_FAILED")
        finally:
            confirmed = process is None
            if process is not None:
                try:
                    process.close()
                    confirmed = process.retirement_confirmed
                except Exception:
                    confirmed = False
            with self._condition:
                self._retired = confirmed
                if self._status == "RETIRING" and confirmed:
                    self._status = "RETIRED"
                elif not confirmed:
                    self._status = "FENCED"
                    self._reason = "CHILD_RETIREMENT_UNCONFIRMED"

    def snapshot(self):
        with self._condition:
            return {"status":self._status,"reason":self._reason,"retired":self._retired,
                "generation":self._generation,"capacity":self._capacity,
                "pending":len(self._pending),"inflight":self._inflight,
                "admitted":self._admitted,"processed":self._processed,"dropped":self._dropped,
                "overflow":self._overflow,"retired_results":self._retired_results,
                "highwater":self._highwater,"batches":self._batches,
                "option_admitted":self._option_admitted,"option_processed":self._option_processed,
                "current_generation_decisions":self._current_decisions,
                "shadow_entries":self._shadow_entries,"shadow_warnings":self._shadow_warnings,
                "live_alert_authority":False,"owns_broker_websocket":False,"order_routing_enabled":False}
