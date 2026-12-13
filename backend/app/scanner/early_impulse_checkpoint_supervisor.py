"""Single-caller bounded supervisor for private reconstruction shadow.

Caller pumps step() outside the feed owner. No background thread, live
registration, broker, or alert authority. Retry only explicitly typed
transport interruptions, after confirmed retirement and full reconstruction.
"""
from time import monotonic

from .early_impulse_history_process import HistoryTransportUnavailable


class CheckpointRecoverySupervisor:
    def __init__(self, transport_factory, consumer_factory, *, max_recoveries=2,
                 backoff_seconds=1., clock=monotonic,
                 checkpoint_mode="ATOMIC_RECONSTRUCTION_RECIPE"):
        if (type(max_recoveries) is not int or not 0<=max_recoveries<=3
            or not 0<backoff_seconds<=5
            or checkpoint_mode not in ("ATOMIC_RECONSTRUCTION_RECIPE","ATOMIC_COMPACT_ENGINE")):
            raise ValueError("bounded recovery policy required")
        self._checkpoint_mode=checkpoint_mode
        self._checkpoint_plan=None
        self._transport_factory=transport_factory
        self._consumer_factory=consumer_factory
        self._clock=clock
        self._backoff=backoff_seconds
        self._max_recoveries=max_recoveries
        self._transport=None
        self._consumer=None
        self._state="STARTING"
        self._reason=None
        self._retry_at=None
        self._recoveries=0
        self._attempts=0
        self._cursor=0
        self._origin=None
        self._source_observations=0
        self._proof_mode=None
        self._stream=None
        self._retirement_confirmed=True

    def _retire(self):
        consumer,transport=self._consumer,self._transport
        self._consumer=self._transport=None
        confirmed=True
        try:
            if consumer is not None:
                consumer.close()
            elif transport is not None:
                transport.close()
        except Exception:
            confirmed=False
        if transport is not None:
            try:
                confirmed=confirmed and transport.retirement_confirmed is True
            except Exception:
                confirmed=False
        # A missing confirmation is a terminal state, never a license to
        # spawn another worker. Do not overwrite a previous uncertainty.
        self._retirement_confirmed=self._retirement_confirmed and confirmed
        return self._retirement_confirmed

    def _failure(self, exc):
        confirmed=self._retire()
        self._retry_at=None
        if not confirmed:
            self._state,self._reason="FENCED","RETIREMENT_UNCONFIRMED"
        elif not isinstance(exc,HistoryTransportUnavailable):
            self._state,self._reason="FENCED","NONRETRYABLE_RECOVERY_FAULT"
        elif self._recoveries>=self._max_recoveries:
            self._state,self._reason="FENCED","RECOVERY_BUDGET_EXHAUSTED"
        else:
            self._state,self._reason="BACKOFF","TRANSPORT_INTERRUPTED"
            self._retry_at=self._clock()+min(10.,self._backoff*2**self._recoveries)

    def step(self):
        """One caller-driven start/rebuild or one bounded page; never sleeps."""
        if self._state in ("STOPPED","FENCED"):
            return 0
        if self._state=="BACKOFF":
            if self._clock()<self._retry_at:
                return 0
            self._recoveries+=1
            self._state="STARTING"
            self._retry_at=None
        try:
            if self._state=="STARTING":
                self._attempts+=1
                self._transport=self._transport_factory()
                self._consumer=self._consumer_factory(self._transport)
                state=self._consumer.snapshot()
                origin=state.get("origin_sequence",0)
                plan=state.get("checkpoint_plan")
                if (state.get("live_alert_authority") is not False
                    or state.get("checkpoint_mode")!=self._checkpoint_mode
                    or (self._checkpoint_mode=="ATOMIC_COMPACT_ENGINE" and (
                        state.get("serialized_engine_state") is not True
                        or state.get("durable_checkpoint") is not True
                        or state.get("receipt_proof_required") is not True
                        or type(plan) is not str or len(plan)!=64
                        or any(ch not in "0123456789abcdef" for ch in plan)
                        or (self._checkpoint_plan is not None and plan!=self._checkpoint_plan)))
                    or type(state.get("cursor")) is not int
                    or type(origin) is not int or not 0<=origin<=state["cursor"]
                    or (self._origin is not None and origin!=self._origin)
                    or state["cursor"]<self._cursor
                    or type(state.get("source_observations")) is not int
                    or state["source_observations"]<self._source_observations
                    or state["source_observations"]>state["cursor"]-origin
                    or type(state.get("receipt_proof_required")) is not bool
                    or (self._proof_mode is not None and state["receipt_proof_required"]!=self._proof_mode)
                    or (state["cursor"]==self._cursor and state["source_observations"]!=self._source_observations)
                    or (self._stream is not None and self._stream!=state["stream_id"])
                    or (state["cursor"]>origin and state.get("recovered_cursor")!=state["cursor"])):
                    raise RuntimeError("recovery continuation identity mismatch")
                self._cursor=state["cursor"]
                self._checkpoint_plan=plan
                self._origin=origin
                self._source_observations=state["source_observations"]
                self._proof_mode=state["receipt_proof_required"]
                self._stream=state["stream_id"]
                self._state,self._reason="RUNNING",None
                return 0
            count=self._consumer.consume_once()
            state=self._consumer.snapshot()
            delta=state["cursor"]-self._cursor
            if (type(count) is not int or count<0
                or state.get("live_alert_authority") is not False
                or state.get("checkpoint_mode")!=self._checkpoint_mode
                or state.get("checkpoint_plan")!=self._checkpoint_plan
                or state.get("stream_id")!=self._stream
                or state.get("origin_sequence",0)!=self._origin
                or state.get("receipt_proof_required") is not self._proof_mode
                or state.get("source_observations")!=self._source_observations+count
                or (delta!=count if not self._proof_mode else
                    (delta<count or (count==0 and delta!=0)))):
                raise RuntimeError("recovery cursor accounting mismatch")
            self._cursor=state["cursor"]
            self._source_observations=state["source_observations"]
            self._state="RUNNING" if count else "CAUGHT_UP"
            return count
        except Exception as exc:
            self._failure(exc)
            return 0

    def snapshot(self):
        return {"status":self._state,"reason":self._reason,
                "checkpoint_mode":self._checkpoint_mode,
                "stream_id":self._stream,"last_acknowledged_cursor":self._cursor,
                "source_observations":self._source_observations,
                "origin_sequence":self._origin,
                "receipt_proof_required":self._proof_mode,
                "attempts":self._attempts,"recoveries":self._recoveries,
                "max_recoveries":self._max_recoveries,
                "retry_in_seconds":(max(0.,self._retry_at-self._clock())
                    if self._retry_at is not None else None),
                "prior_retirement_confirmed":self._retirement_confirmed,
                "live_alert_authority":False,"live_cutover_verified":False}

    def close(self):
        if self._state=="STOPPED":
            return
        self._retry_at=None
        if self._retire():
            self._state="STOPPED"
        else:
            self._state,self._reason="FENCED","RETIREMENT_UNCONFIRMED"
