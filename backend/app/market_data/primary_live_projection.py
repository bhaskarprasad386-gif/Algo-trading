"""Bounded, non-durable projection of the existing normalized live ingress.

The historical admission transport remains the sole recorder authority. The
projection cannot acknowledge any durable record. Failure fences strategy
readers until a fresh owner epoch; no historical replay or fallback.
"""
from queue import Queue, Empty, Full
from threading import Lock, Event, Thread
from time import monotonic_ns


class PrimaryLiveProjection:
    def __init__(self, state_factory, publish, *, capacity=8192):
        self.state = state_factory()
        self.empty = state_factory()
        self.empty.retain_instruments(())
        self.publish = publish
        self.queue = Queue(maxsize=capacity)
        self.lock = Lock()
        self.stop_event = Event()
        self.worker = None
        self.roster = self.applied = None
        self.error = None
        self.processed = self.rejected = self.overflow = self.max_lag_ns = 0
        # End-to-end local ingress-offer to primary projection completion.
        # This is independent of recorder fsync and SQLite materialization.
        self.over_500ms_count = self.invalid_clock_count = 0
        self.sessions = {}
        self.retired = {}

    def configure(self, generation, descriptors):
        roster = (generation, tuple(sorted(descriptors,key=lambda d:d.key.value)))
        with self.lock:
            if roster != self.roster:
                self.roster = roster

    def start(self):
        if self.worker is not None:
            raise RuntimeError("primary projection cannot be restarted in place")
        self.worker = Thread(target=self._run,name="primary-live-projection",daemon=True)
        self.worker.start()

    def ready(self):
        with self.lock:
            return bool(self.error is None and not self.stop_event.is_set()
                        and self.roster is not None and self.applied == self.roster)

    def read_state(self):
        return self.state if self.ready() else self.empty

    def fence(self, reason):
        with self.lock:
            if self.error is None:
                self.error = reason

    def offer(self, record, generation):
        with self.lock:
            if self.error is not None or self.stop_event.is_set() or self.roster is None or self.roster[0] != generation:
                self.rejected += 1
                return False
            try:
                self.queue.put_nowait((self.roster,record,monotonic_ns()))
                return True
            except Full:
                self.overflow += 1
                self.error = "PRIMARY_LIVE_QUEUE_OVERFLOW"
                return False

    def _consume(self, roster, record, queued):
        with self.lock:
            if self.error is not None or roster != self.roster:
                self.rejected += 1
                return
            previous = self.applied
        descriptors = {d.key.value:d for d in roster[1]}
        if previous != roster:
            prior = {d.key.value:d for d in previous[1]} if previous else {}
            keep = {key for key,d in descriptors.items() if prior.get(key)==d}
            if previous is None or previous[0] != roster[0]:
                keep.clear()
            self.state.retain_instruments(tuple(descriptors[key].key for key in keep))
            self.state.retain_instruments(tuple(d.key for d in descriptors.values()))
            self.sessions = {k:v for k,v in self.sessions.items() if k in keep}
            self.retired = {k:v for k,v in self.retired.items() if k in keep}
        key = record.instrument.value
        d = descriptors.get(key)
        with self.lock:
            if self.error or roster != self.roster:
                return
            self.applied = roster
        if (d is None or record.symbol != d.symbol or record.underlying != d.underlying
                or getattr(record.instrument_type,"value",record.instrument_type) != d.instrument_type
                or record.expiry != d.expiry or record.strike != d.strike
                or getattr(record.option_type,"value",record.option_type) != d.option_type):
            self.rejected += 1
            return
        sid = record.provider_session_id
        prior_sid = self.sessions.get(key)
        if prior_sid is not None and sid != prior_sid:
            if sid is None or sid in self.retired.get(key,set()):
                self.rejected += 1
                return
            retired = self.retired.setdefault(key,set())
            if len(retired)>=8:
                self.fence("PRIMARY_PROVIDER_EPOCH_CHURN")
                return
            retired.add(prior_sid)
            self.state.retain_instruments(tuple(d.key for k,d in descriptors.items() if k!=key))
            self.state.retain_instruments(tuple(d.key for d in descriptors.values()))
        if sid is not None:
            self.sessions[key] = sid
        if self.state.on_record(record) and self.ready():
            self.publish(record,roster[0])
            self.processed += 1
        elapsed_ns = monotonic_ns() - queued
        if elapsed_ns < 0:
            self.invalid_clock_count += 1
        else:
            self.max_lag_ns = max(self.max_lag_ns, elapsed_ns)
            self.over_500ms_count += int(elapsed_ns > 500_000_000)

    def _run(self):
        while not self.stop_event.is_set():
            try:
                item = self.queue.get(timeout=.05)
            except Empty:
                continue
            try:
                self._consume(*item)
            except Exception as exc:
                self.fence("PRIMARY_LIVE_WORKER_ERROR:"+type(exc).__name__)
            finally:
                self.queue.task_done()

    def stop(self,timeout=0):
        self.fence("PRIMARY_OWNER_STOPPED")
        self.stop_event.set()
        if self.worker is not None:
            self.worker.join(timeout)
        return self.worker is None or not self.worker.is_alive()

    def snapshot(self):
        return {"ready":self.ready(),"error":self.error,"queue_depth":self.queue.qsize(),
                "overflow":self.overflow,"processed":self.processed,"rejected":self.rejected,
                "max_lag_ns":self.max_lag_ns,
                "over_500ms_count":self.over_500ms_count,
                "invalid_clock_count":self.invalid_clock_count,
                "latency_scope":"PRIMARY_OFFER_TO_PROJECTION_COMPLETION_NOT_TELEGRAM"}
