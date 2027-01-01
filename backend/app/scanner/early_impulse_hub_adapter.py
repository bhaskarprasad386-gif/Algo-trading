"""Read-only Early Impulse consumer of the durable-admission Shared Runner hub.

The hub owns the only worker/queue. This adapter never attaches a publish hook,
opens a broker session, registers physical subscriptions or runs engines under
the Shared Runner lock. Operator OFF and each admission floor fence old work.
"""
from __future__ import annotations

from collections import Counter
from os import environ
from dataclasses import dataclass
from threading import Event, RLock
from time import monotonic_ns, time_ns
from typing import Any

from app.market_data.contracts import MarketDataRecord
from app.scanner.early_impulse_clock import (
    ROLE_CLOCK_COUNTERS, ROLES, exchange_status, receive_status, valid_clock,
)
from app.scanner.early_impulse_contract_selection import (
    _has_canonical_role_identity, select_nearest_atm_pair,
)
from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner
from app.scanner.early_impulse_option_record import option_row
from app.scanner.early_impulse_provider_session import ProviderSessionFence, SessionDecision

CONSUMER = "early-impulse-pro:shared-runner"
CAPACITY = 2048


def _identity(descriptor: Any) -> tuple:
    return (descriptor.key.value, descriptor.symbol, descriptor.instrument_type,
            descriptor.underlying, descriptor.expiry, descriptor.strike,
            descriptor.option_type, descriptor.expiry_type)


def _record_identity(record: MarketDataRecord) -> tuple:
    return (record.instrument.value, record.symbol, record.instrument_type.value,
            record.underlying, record.expiry, record.strike,
            record.option_type.value if record.option_type else None, record.expiry_type)


@dataclass(frozen=True)
class _Plan:
    epoch: int
    roles: tuple[tuple[str, str], ...]
    identities: tuple[tuple, ...]
    pair: tuple[tuple, ...]
    underlying: str
    breadth: tuple[tuple, ...] = ()

    @property
    def selection(self) -> dict | None:
        if len(self.pair) != 2:
            return None
        ce, pe = self.pair
        return {"underlying": self.underlying, "strike": ce[5],
                "expiry": ce[4], "expiry_type": ce[7], "ce_key": ce[0], "pe_key": pe[0]}


def _make_plan(universe: dict, specs: dict[str, tuple[str, str]], *, breadth_shadow=False) -> _Plan:
    epoch = universe.get("run_generation")
    if (universe.get("enabled") is not True
            or universe.get("initial_option_bootstrap_done") is not True
            or isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0):
        raise RuntimeError("Shared Runner universe is not ready")
    if set(specs) != {"spot", "future", "cross"}:
        raise ValueError("configure spot, future and cross first")
    active = universe.get("active_descriptors", {})
    selected = {}
    for role, (underlying, kind) in specs.items():
        matches = [d for key, d in active.items() if getattr(d.key, "value", None) == key
                   and d.underlying == underlying and d.instrument_type == kind
                   and _has_canonical_role_identity(d)]
        if len(matches) != 1:
            raise RuntimeError(f"expected exactly one active {underlying} {kind} for {role}")
        selected[role] = matches[0]
    underlying = specs["spot"][0]
    spot = (universe.get("latest_spots", {}) or {}).get(underlying, {})
    pair = select_nearest_atm_pair(tuple(universe.get("option_descriptors", ())),
                                   underlying, spot.get("price"))
    # Option evidence is optional. Never borrow an unavailable/ambiguous or
    # inactive pair from the other underlying, nor expand broker subscriptions.
    if pair and any(active.get(d.key.value) != d for d in pair):
        pair = None
    roles = tuple(sorted((d.key.value, role) for role, d in selected.items()))
    breadth = ()
    if breadth_shadow and pair:
        from .early_impulse_option_breadth_shadow import select_breadth_descriptors
        breadth = tuple(_identity(d) for d in select_breadth_descriptors(active,pair,underlying))
    return _Plan(epoch, roles, tuple(sorted((_identity(d) for d in selected.values()), key=lambda x: x[0])),
                 tuple(_identity(d) for d in pair) if pair else (), underlying,breadth)


class EarlyImpulseHubAdapter:
    """Independent, bounded scanner lifecycle with automatic semantic rebinding."""
    def __init__(self, runner: Any, *, consumer_name: str = CONSUMER, on_signal=None, session_open=lambda: True, impulse_lifecycle=False, confirmation_only=None, native_iv_reader=None):
        self.runner = runner
        self.consumer_name = consumer_name
        self._on_signal = on_signal
        self._mi_mode = getattr(runner,"_market_intelligence_mode","off")
        self._mi_context = None
        self._session_open = session_open
        self._alert_callback_errors = 0
        if confirmation_only is not None and type(confirmation_only) is not bool:
            raise ValueError("invalid impulse confirmation policy")
        self._confirmation_only = (environ.get("EARLY_IMPULSE_CONFIRMATION_ONLY") == "1"
                                   if confirmation_only is None else confirmation_only)
        self._early_warnings = not self._confirmation_only and environ.get("EARLY_IMPULSE_EARLY_WARNINGS") == "1"
        self._breadth_enabled = self._confirmation_only and environ.get("EARLY_IMPULSE_OPTION_BREADTH_SHADOW") == "1"
        self._breadth_shadow = None
        self._intraday_enabled = self._confirmation_only and environ.get("EARLY_IMPULSE_INTRADAY_SHADOW") == "1"
        self._intraday_shadow = None
        self._native_iv_reader = native_iv_reader
        self._shadow_enabled = environ.get("EARLY_IMPULSE_HISTORY_SHADOW") == "1"
        self._shadow_service = environ.get("EARLY_IMPULSE_HISTORY_SERVICE") == "1"
        self._shadow = None
        self._shadow_plan_generation = None
        self._shadow_start_failures = 0
        self.signal_runner = EarlyImpulseLiveRunner(
            elapsed_time_windows=True, latest_available=True, impulse_lifecycle=impulse_lifecycle,
            futures_intelligence=environ.get("EARLY_IMPULSE_FUTURES_INTELLIGENCE") == "1",
            feature_isolation=environ.get("EARLY_IMPULSE_FEATURE_PROCESS") == "1",
            confirmation_only=self._confirmation_only,
        )
        self._lock = RLock()
        self._lifecycle = RLock()
        self._off = Event()
        self._off.set()
        self._desired = False
        self._owned = False
        self._registration = 0
        self._generation = 0
        self._floor_ns = 0
        self._option_floor_ns = 0
        self._specs: dict[str, tuple[str, str]] = {}
        self._roles: dict[str, str] = {}
        self._plan: _Plan | None = None
        self._identities: dict[str, tuple] = {}
        self._provider_fence: ProviderSessionFence | None = None
        self._provider_session_changes = 0
        self._provider_session_rejections = 0
        self._provider_session_exhaustions = 0
        self._role_clock_counts = {role: Counter() for role in ROLES}
        self._last_error: str | None = None
        self._rebinds = 0
        self._rejected = 0
        self._primary_not_ready_skips = 0
        self._attempts = 0
        self._failures = 0
        self._max_evaluation_ns = 0

    def _hub(self) -> dict:
        return self.runner.consumer_snapshot(self.consumer_name)

    def _plan_now(self) -> _Plan:
        return _make_plan(self.runner.strategy_universe_snapshot(), self._specs, breadth_shadow=self._breadth_enabled)

    def _fence_locked(self, reason: str | None = None) -> None:
        self._retire_shadow_locked()
        self._plan = None
        self._breadth_shadow = None
        self._intraday_shadow = None
        self._identities.clear()
        self._provider_fence = None
        self._generation += 1
        self.signal_runner.disable()
        self.signal_runner.set_option_pair_selection(None)
        if reason is not None:
            self._last_error = reason

    def _detach(self, reason: str | None = None) -> bool:
        # Never join the hub worker while holding our state lock. An old
        # callback can finish only after observing the new registration fence.
        with self._lock:
            self._registration += 1
            self._fence_locked(reason)
            owned = self._owned
        if owned:
            retired = self.runner.unregister_consumer(self.consumer_name, timeout=2.0)
            with self._lock:
                self._owned = not retired
                if not retired:
                    self._last_error = "EARLY_IMPULSE_CONSUMER_RETIREMENT_PENDING"
            if retired:
                self.signal_runner.close_feature_worker()
            return retired
        self.signal_runner.close_feature_worker()
        return True

    def _retire_shadow_locked(self):
        self._shadow_plan_generation = None
        if self._shadow is not None:
            self._shadow.request_stop()

    def _start_shadow_locked(self, plan):
        self._retire_shadow_locked()
        if not self._shadow_enabled:
            return
        # Never spawn a second child before actual retirement. A rebind that
        # overlaps retirement skips shadow for that entire plan; no partial
        # warmup is advertised as complete history.
        if self._shadow is not None and not self._shadow.retired:
            self._shadow_start_failures += 1
            return
        try:
            from .early_impulse_history_shadow import HistoryShadow
            transport = {}
            if self._shadow_service:
                from .early_impulse_history_service import HistoryServiceClient
                transport["transport_factory"] = HistoryServiceClient
            if self._confirmation_only:
                transport.update(confirmation_only=True,
                    structure_context=self.signal_runner.confirmation_structure_snapshot())
            self._shadow = HistoryShadow(roles=self._roles, underlying=plan.underlying,
                epoch=plan.epoch, generation=self._generation,
                mono=self._floor_ns, wall=time_ns(), selection=plan.selection, **transport)
            self._shadow.start()
            self._shadow_plan_generation = self._generation
        except Exception:
            self._shadow_start_failures += 1
            self._retire_shadow_locked()

    def _apply_plan_locked(self, plan: _Plan) -> None:
        self._generation += 1
        self._floor_ns = self._option_floor_ns = monotonic_ns()
        self._roles = dict(plan.roles)
        self.signal_runner.configure_roles(self._roles)
        self.signal_runner.set_option_underlying(plan.underlying)
        self.signal_runner.set_option_pair_selection(plan.selection)
        self.signal_runner.on_session("LIVE", plan.epoch, feed_ready=True, connected=True)
        self.signal_runner.set_consumer_generation(self._generation)
        self.signal_runner.enable()
        self._identities = {d[0]: d for d in (*plan.identities, *plan.pair)}
        self._provider_fence = ProviderSessionFence(self._identities)
        self._intraday_shadow = None
        if self._intraday_enabled:
            from .early_impulse_intraday_context import IntradayContext
            self._intraday_shadow = IntradayContext()
        self._breadth_shadow = None
        if plan.breadth and plan.selection:
            from .early_impulse_option_breadth_shadow import BreadthShadow
            self._breadth_shadow = BreadthShadow(plan.breadth,underlying=plan.underlying,
                atm=plan.selection["strike"],expiry=plan.selection["expiry"],epoch=plan.epoch,
                generation=self._generation,floor_ns=self._floor_ns)
        self._plan = plan
        self._last_error = None
        self._rebinds += 1
        self._start_shadow_locked(plan)

    def configure_roles(self, roles: dict[str, str]) -> dict:
        if not isinstance(roles, dict) or len(roles) != 3 or set(roles.values()) != {"spot", "future", "cross"}:
            raise ValueError("configure exactly one spot, future and cross")
        universe = self.runner.strategy_universe_snapshot()
        active = universe.get("active_descriptors", {})
        specs = {}
        for key, role in roles.items():
            d = active.get(key)
            if d is None or not _has_canonical_role_identity(d) or d.underlying not in {"NIFTY", "BANKNIFTY"}:
                raise ValueError("role must reference an active canonical NIFTY/BANKNIFTY instrument")
            specs[role] = (d.underlying, d.instrument_type)
        spot = specs["spot"]
        if (spot[1] != "index" or specs["future"] != (spot[0], "future")
                or specs["cross"][1] != "index" or specs["cross"][0] == spot[0]):
            raise ValueError("future must match spot; cross must be the other index")
        plan = _make_plan(universe, specs)
        if dict(plan.roles) != roles:
            raise ValueError("role map does not match active universe")
        with self._lifecycle:
            self._off.set()
            self._desired = False
            if not self._detach():
                raise RuntimeError("previous consumer is still retiring")
            with self._lock:
                self._specs, self._roles = specs, dict(roles)
                self.signal_runner.configure_roles(roles)
                self.signal_runner.set_option_underlying(spot[0])
                self._last_error = None
        return self.snapshot()

    def _start(self) -> None:
        if self._off.is_set() or not self._desired:
            raise RuntimeError("Early Impulse is OFF")
        if self._owned and not self._detach():
            raise RuntimeError("previous consumer is still retiring")
        plan = self._plan_now()
        with self._lock:
            if self._off.is_set():
                raise RuntimeError("Early Impulse OFF during start")
            self._registration += 1
            registration = self._registration
            self._apply_plan_locked(plan)
            # A registration may succeed before register_consumer returns.
            # Own the unique lane now so partial creation can be retired.
            self._owned = True
        try:
            register = getattr(self.runner,"register_primary_live_consumer",self.runner.register_consumer)
            register(
                self.consumer_name, lambda record: self._on_record(record, registration), capacity=CAPACITY,
            )
            if self._off.is_set() or self._plan_now() != plan:
                raise RuntimeError("universe or OFF changed during consumer registration")
            if self._hub().get("consumers", {}).get(self.consumer_name, {}).get("status") != "RUNNING":
                raise RuntimeError("Shared Runner consumer lane did not start")
        except Exception:
            self._detach("EARLY_IMPULSE_REGISTRATION_FAILED")
            raise

    def start(self) -> dict:
        with self._lifecycle:
            if not self._specs:
                raise ValueError("configure active Shared Runner instruments first")
            self._desired = True
            self._off.clear()
            if self._plan is None or self._hub().get("consumers", {}).get(self.consumer_name, {}).get("status") != "RUNNING":
                self._start()
        return self.snapshot()

    def recovery_requested(self) -> bool:
        with self._lock:
            return self._desired and not self._off.is_set() and self._plan is None

    def recover(self, max_attempts: int = 3) -> dict:
        if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or not 1 <= max_attempts <= 3:
            raise ValueError("max_attempts must be between 1 and 3")
        with self._lifecycle:
            if self._off.is_set() or not self._desired:
                raise RuntimeError("operator-disabled Early Impulse")
            if self._plan is not None:
                return self.snapshot()
            for _ in range(max_attempts):
                self._attempts += 1
                try:
                    self._start()
                    return self.snapshot()
                except (RuntimeError, ValueError) as exc:
                    self._failures += 1
                    self._last_error = str(exc)
                    if self._off.is_set():
                        raise
            raise RuntimeError(self._last_error or "Early Impulse recovery failed")

    def _apply_option_rollover_locked(self, plan: _Plan) -> None:
        # A breadth-only update must not retire the active pair's session.
        pair_changed = self._plan.pair != plan.pair
        rollover_ns = monotonic_ns()
        if pair_changed:
            self._option_floor_ns = rollover_ns
            self.signal_runner.set_option_pair_selection(plan.selection)
        self._identities = {d[0]: d for d in (*plan.identities, *plan.pair)}
        assert self._provider_fence is not None
        # Session provenance belongs to the feed key, even if a token is reused.
        self._provider_fence.rotate_keys(self._identities)
        if pair_changed and self._shadow_enabled:
            self._start_shadow_locked(plan)
        self._breadth_shadow = None
        if plan.breadth and plan.selection:
            from .early_impulse_option_breadth_shadow import BreadthShadow
            self._breadth_shadow = BreadthShadow(
                plan.breadth, underlying=plan.underlying,
                atm=plan.selection["strike"], expiry=plan.selection["expiry"],
                epoch=plan.epoch, generation=self._generation, floor_ns=rollover_ns,
            )
        self._plan = plan
        self._last_error = None
        self._rebinds += 1

    def reconcile_active_universe(self) -> dict:
        with self._lifecycle:
            if self._off.is_set() or not self._desired:
                return self.snapshot()
            try:
                plan = self._plan_now()
            except (RuntimeError, ValueError) as exc:
                self._detach(str(exc))
                return self.snapshot()
            lane = self._hub().get("consumers", {}).get(self.consumer_name, {})
            with self._lock:
                current = self._plan
            if current is None or lane.get("status") != "RUNNING" or plan.epoch != current.epoch:
                self._detach("EARLY_IMPULSE_LANE_OR_EPOCH_CHANGED")
            elif plan != current:
                with self._lock:
                    if not self._off.is_set():
                        # Preserve core spot/future/cross history when only the ATM
                        # option pair/breadth rotates; only wipe core state when
                        # core roles or identities change.
                        if (plan.roles == current.roles and plan.identities == current.identities
                                and self._provider_fence is not None):
                            self._apply_option_rollover_locked(plan)
                        else:
                            self._apply_plan_locked(plan)
            return self.snapshot()

    def _on_record(self, record: Any, registration: int) -> None:
        primary_ready = getattr(self.runner,"primary_live_ready",lambda:True)
        if self._off.is_set() or not isinstance(record, MarketDataRecord):
            return
        if not primary_ready():
            self._primary_not_ready_skips += 1
            return
        state = getattr(self.runner,"strategy_live_state",lambda:self.runner.state)()
        started = monotonic_ns()
        admitted = None
        with self._lock:
            plan = self._plan
            if self._off.is_set() or registration != self._registration or plan is None:
                return
            key = record.instrument.value
            expected = self._identities.get(key)
            if expected is None:
                shadow = self._breadth_shadow
                if (shadow is not None and key in shadow.identities
                        and _record_identity(record)==shadow.identities[key]
                        and state.is_instrument_allowed(record.instrument)
                        and self.runner.strategy_epoch_snapshot()==(True,plan.epoch)):
                    shadow.observe(record)
                    self._max_evaluation_ns = max(self._max_evaluation_ns, monotonic_ns()-started)
                # Peripheral options never evaluate or publish a live candidate.
                return
            role = self._roles.get(key, "option")
            clocks = self._role_clock_counts[role]
            received = record.received_at_monotonic_ns
            exchanged = record.exchange_timestamp_ns
            clocks["records"] += 1
            if (_record_identity(record) != expected
                    or not state.is_instrument_allowed(record.instrument)):
                clocks["identity_rejected"] += 1
                self._rejected += 1
                return
            ingress_status = receive_status(received, started, self.signal_runner.max_age_ns)
            if ingress_status == "receive_missing":
                clocks[ingress_status] += 1
                self._rejected += 1
                return
            if received < self._floor_ns or (role == "option" and received < self._option_floor_ns):
                clocks["pre_floor"] += 1
                self._rejected += 1
                return
            if self.runner.strategy_epoch_snapshot() != (True, plan.epoch):
                clocks["owner_retired"] += 1
                self._fence_locked("EARLY_IMPULSE_OWNER_EPOCH_CHANGED")
                return
            if valid_clock(record.received_at_wall_ns):
                ingress_source = exchange_status(exchanged, record.received_at_wall_ns, self.signal_runner.max_age_ns)
                if ingress_source in ("exchange_lag", "exchange_future"):
                    clocks["source_" + ingress_source.removeprefix("exchange_") + "_at_ingress"] += 1
            else:
                clocks["ingress_wall_missing"] += 1
            source_status = exchange_status(exchanged, time_ns(), self.signal_runner.max_age_ns)
            clocks[ingress_status if ingress_status != "fresh" else source_status] += 1
            # Shared owner epochs do not necessarily change when one broker
            # socket is replaced. Retire local evidence on observed selected
            # provider-session transitions without touching the owner or peers.
            # Clock status is diagnostic only; session transitions still fence old evidence.
            assert self._provider_fence is not None
            decision = self._provider_fence.observe(key, record.provider_session_id, received)
            if decision is SessionDecision.EXHAUSTED:
                self._provider_session_exhaustions += 1
                self._fence_locked("EARLY_IMPULSE_PROVIDER_SESSION_HISTORY_EXHAUSTED")
                return
            if decision is SessionDecision.REJECT:
                self._provider_session_rejections += 1
                self._rejected += 1
                return
            if decision is SessionDecision.CHANGED:
                self._provider_session_changes += 1
                if source_status != "fresh":
                    clocks["session_changes_on_invalid_source"] += 1
                self._generation += 1
                self._floor_ns = max(self._floor_ns, received)
                self.signal_runner.set_consumer_generation(self._generation)
                if self._intraday_shadow is not None:
                    self._intraday_shadow.reset()
                if self._breadth_shadow is not None:
                    self._breadth_shadow.reset(self._generation,self._floor_ns)
                if self._shadow_plan_generation is not None:
                    self._shadow.advance_generation(self._generation)
            if self._intraday_shadow is not None and role in ("spot","future"):
                self._intraday_shadow.observe(role,record)
            if self._breadth_shadow is not None:
                if key in self._breadth_shadow.identities:
                    self._breadth_shadow.observe(record)
                elif role=="future":
                    self._breadth_shadow.observe_future(record)
            result = None
            if self._shadow_plan_generation is not None:
                # The shadow applies its own per-leg receive-order checks.
                # All selected records already passed owner/identity/session
                # fences, including bad refreshes that retire an option pair.
                self._shadow.offer(record, self._generation,
                                   max(monotonic_ns(), received), time_ns())
            if key in self._roles:
                result = self.signal_runner.on_tick(
                    record, plan.epoch, True, received, self._generation, publish=False,
                )
            else:
                # Only identity/lifecycle and valid data may retire a cached leg.
                previous = self.signal_runner.accepted_option_quotes().get(key, {})
                if received <= previous.get("received_at_monotonic_ns", 0):
                    self._rejected += 1
                    return
                row = option_row(record, previous, epoch=plan.epoch, generation=self._generation)
                if self.signal_runner.on_option_quote(row, plan.epoch):
                    result = self.signal_runner.evaluate_latest_option(plan.epoch, received, publish=False)
            if result is not None and self._mi_mode != "off":
                from app.market_data.market_intelligence_admission import assess_context,publication_allowed
                future = next((i for i in plan.identities if i[2]=="future"),None)
                frames_reader = getattr(self.runner,"market_intelligence_frames",None)
                self._mi_context = assess_context(frames_reader() if callable(frames_reader) else (),
                    scanner="EARLY_IMPULSE_PRO",underlying=plan.underlying,direction=result.get("direction"),
                    now_ns=time_ns(),source_ns=exchanged,future_key=future[0] if future else None,
                    future_expiry=future[4] if future else None,generation=plan.epoch,require_directional=True)
                result["market_intelligence"] = self._mi_context
                if not publication_allowed(self._mi_mode,self._mi_context):
                    result["publication_ready"] = False
            if result is not None and result.get("eligible") and (result.get("publication_ready", True) or self._early_warnings):
                # Feature evaluation is complete before acquiring the owner
                # epoch lock. Only exact current universe and final local
                # store admission are serialized with owner rotation/OFF.
                with self.runner.strategy_epoch_guard(plan.epoch) as valid:
                    try:
                        current = (valid and primary_ready() and not self._off.is_set() and self._session_open()
                                   and self._hub().get("consumers", {}).get(self.consumer_name, {}).get("status") == "RUNNING"
                                   and self._plan_now() == plan)
                    except (RuntimeError, ValueError):
                        current = False
                    if current:
                        entry = self.signal_runner.commit_candidate(result) if result.get("publication_ready", True) else False
                        warning = (not entry and self._mi_mode != "enforce" and self._early_warnings and self.signal_runner.commit_warning(result))
                        if entry or warning:
                            admitted = {key: result.get(key) for key in (
                                "underlying", "direction", "score", "grade", "entry", "invalidation", "target_1", "timestamp"
                            )}
                            if self._confirmation_only:
                                for key in ("decision_policy", "confirmation_gates", "noise_floor", "pressure_sequence"):
                                    admitted[key] = result[key]
                            if self._mi_mode != "off":
                                admitted["market_intelligence"] = result.get("market_intelligence")
                            if warning:
                                admitted["stage"] = "PRE_IMPULSE_WARNING"
                            if environ.get("EARLY_IMPULSE_DURABLE_DELIVERY") == "1":
                                admitted["delivery_identity"] = (
                                    plan.epoch, self._generation, result["received_at_ns"],
                                    result["execution_instrument"], record.provider_session_id,
                                )
                    else:
                        self._fence_locked("EARLY_IMPULSE_CANDIDATE_RETIRED")
            self._max_evaluation_ns = max(self._max_evaluation_ns, monotonic_ns() - started)
        # Alert admission is a bounded, nonblocking callback after all owner and
        # scanner locks have been released. Never execute network I/O here.
        if admitted is not None and self._on_signal is not None and not self._off.is_set() and self._session_open():
            try:
                self._on_signal(admitted)
            except Exception:
                with self._lock:
                    self._alert_callback_errors += 1

    def stop(self) -> dict:
        # Publish OFF before waiting for an in-flight lifecycle action.
        self._off.set()
        with self._lifecycle:
            self._desired = False
            self._detach()
        return self.snapshot()

    def _breadth_evidence_locked(self, current):
        shadow=self._breadth_shadow
        if not current or shadow is None:
            return None
        wall=time_ns()
        result=shadow.snapshot(wall)
        from .early_impulse_iv_structure import native_iv_structure
        values=()
        if self._native_iv_reader is not None:
            try:
                stream="NIFTY_WEEKLY" if shadow.underlying=="NIFTY" else "BANKNIFTY_MONTHLY"
                values=self._native_iv_reader(stream,now_ns=wall)
            except (RuntimeError,ValueError,TypeError,AttributeError):
                result["native_iv_read_error"]=True
        result["native_iv_structure"]=native_iv_structure(
            values,tuple(shadow.identities.values()),underlying=shadow.underlying,
            expiry=shadow.expiry,atm=shadow.atm,wall_ns=wall)
        return result

    def snapshot(self) -> dict:
        hub = self._hub()
        lane = hub.get("consumers", {}).get(self.consumer_name, {})
        primary_ready = bool(getattr(self.runner, "primary_live_ready", lambda: True)())
        with self._lock:
            plan = self._plan
            state = self.signal_runner.snapshot()
            current = (plan is not None and not self._off.is_set() and self._session_open()
                       and primary_ready
                       and lane.get("status") == "RUNNING"
                       and self.runner.strategy_epoch_snapshot() == (True, plan.epoch))
            if current:
                try:
                    current = self._plan_now() == plan
                except (RuntimeError, ValueError):
                    current = False
            if not current:
                state = {**state, "enabled": False, "feed_ready": False, "core_frame_ready": False,
                         "fresh_quote_count": 0, "available_quote_count": 0, "stale_quote_count": len(self._roles),
                         "last_result": None, "time_windows": {
                             key: {"ready": False, "coverage_seconds": 0.0, "samples": 0}
                             for key in (state.get("time_windows") or {})
                         }, "option_pair_ready": False, "option_pair_frame_received_ns": None,
                         "option_pair_state": "NOT_SELECTED", "option_pair_rejection_reason": "PLAN_NOT_CURRENT",
                         "option_pair_frame_aligned": False, "option_pair_evaluation_usable": False}
            selection = plan.selection if current else None
            quotes = self.signal_runner.accepted_option_quotes() if current else {}
            last_error = self._last_error or lane.get("last_error")
            if last_error is None and plan is not None and not primary_ready:
                last_error = "PRIMARY_FEED_NOT_READY"
            return {
                "status": "RUNNING" if current else "RETIRING" if self._owned and self._off.is_set() else "WAITING" if self._desired and not self._off.is_set() else "STOPPED",
                "desired_enabled": self._desired and not self._off.is_set(),
                "consumer": self.consumer_name, "transport": "SHARED_INDEX_CONSUMER_HUB",
                "configured_roles": dict(self._roles), "last_error": last_error,
                "local_feed": hub, "runner": state,
                "option_context": {"selection": {plan.underlying: selection} if selection else {},
                    "pair_ready": state["option_pair_ready"], "frame_aligned": state["option_pair_frame_aligned"],
                    "frame_received_ns": state["option_pair_frame_received_ns"], "evaluation_usable": state["option_pair_evaluation_usable"],
                    "available_quote_count": len(quotes), "quotes": quotes,
                    "fresh_quote_count": state["option_fresh_quote_count"] if current else 0,
                    "invalid_quote_count": len(state["option_pair_refresh"]["invalidation_reasons"]),
                    "selected_contract_count": len(plan.pair) if selection else 0},
                "recovery": {"attempts_total": self._attempts, "failures_total": self._failures,
                             "rebinds_total": self._rebinds, "retirement_pending": self._owned and self._off.is_set()},
                "latency": {"rejected_records": self._rejected, "primary_not_ready_skips": self._primary_not_ready_skips,
                            "max_callback_duration_ms": self._max_evaluation_ns / 1e6},
                "alert_callback_errors": self._alert_callback_errors,
                "intraday_shadow": {"enabled":self._intraday_enabled,"live_alert_authority":False,
                    "evidence":self._intraday_shadow.snapshot(time_ns()) if current and self._intraday_shadow is not None else None},
                "option_breadth_shadow": {"enabled":self._breadth_enabled,
                    "live_alert_authority":False,
                    "evidence":self._breadth_evidence_locked(current)},
                "history_shadow": {
                    "enabled": self._shadow_enabled,
                    "transport": "SYSTEMD_SOCKET" if self._shadow_service else "LOCAL_SUBPROCESS",
                    "current_plan": current and self._shadow_plan_generation is not None,
                    "start_failures": self._shadow_start_failures,
                    "worker": self._shadow.snapshot() if self._shadow is not None else None,
                    "live_alert_authority": False,
                },
                "role_clock_diagnostics": {
                    role: {name: counts[name] for name in ROLE_CLOCK_COUNTERS}
                    for role, counts in self._role_clock_counts.items()
                },
                "provider_session_fence": {"changes_total": self._provider_session_changes,
                    "rejections_total": self._provider_session_rejections,
                    "exhaustions_total": self._provider_session_exhaustions},
                "owns_broker_websocket": False, "order_routing_enabled": False,
            }

    def page_state(self) -> tuple[dict, dict]:
        """Capture status and retained history against the same local admission fence."""
        with self._lock:
            return self.snapshot(), self.signal_runner.store.snapshot()

