"""Early Impulse read-only adapter over the Shared Runner's local fan-out.

This adapter owns only a local consumer queue. It cannot create broker sockets,
log in to a broker, download an instrument master, or mutate Shared Runner owners.
"""
from __future__ import annotations

from contextlib import contextmanager, nullcontext
from datetime import date, datetime
from math import isfinite
from threading import Event, RLock
from time import monotonic_ns, sleep, time_ns
from typing import Any

from app.market_data.common_strategy_feed import CommonStrategyMarketFeed
from app.market_data.contracts import InstrumentKey
from app.market_data.shared_index_local_feed import SharedIndexRunnerLocalFeedManager
from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner

CONSUMER = "early-impulse-pro:shared-runner"


def _parse_option_expiry(value: str) -> date | None:
    text = str(value or "").strip().upper()
    for fmt in ("%Y-%m-%d", "%d%b%Y", "%d-%b-%Y", "%d%b%y", "%d-%b-%y"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def _has_canonical_role_identity(descriptor: Any) -> bool:
    """Validate role metadata against the locked NSE/NFO canonical identity."""
    kind = str(getattr(descriptor, "instrument_type", "") or "").strip().lower()
    expected_exchange = "NSE" if kind == "index" else "NFO" if kind == "future" else None
    key = getattr(descriptor, "key", None)
    if expected_exchange is None or not isinstance(key, InstrumentKey):
        return False
    return all(
        str(value or "").strip().upper() == expected_exchange
        for value in (
            getattr(descriptor, "exchange", None),
            getattr(descriptor, "segment", None),
            getattr(key, "exchange", None),
            getattr(key, "segment", None),
        )
    )


def select_nearest_atm_pair(descriptors: tuple[Any, ...], underlying: str, spot: float) -> tuple[Any, Any] | None:
    """Return one unambiguous, valid ATM CE/PE pair from active descriptors."""
    normalized_underlying = str(underlying or "").strip().upper()
    if (
        normalized_underlying not in {"NIFTY", "BANKNIFTY"}
        or isinstance(spot, bool) or not isinstance(spot, (int, float))
        or not isfinite(spot) or spot <= 0
    ):
        return None

    # Keep the scanner's option context on the same canonical expiry family
    # as the live IV universe: NIFTY weekly, BANKNIFTY monthly. Shared Runner
    # may own both families simultaneously; choosing the globally nearest
    # expiry can silently attach the wrong BANKNIFTY weekly chain.
    required_expiry_type = "WEEKLY" if normalized_underlying == "NIFTY" else "MONTHLY"
    candidates = []
    for item in descriptors or ():
        if (
            str(getattr(item, "underlying", "") or "").strip().upper() != normalized_underlying
            or str(getattr(item, "instrument_type", "") or "").strip().lower() != "option"
            or str(getattr(item, "expiry_type", "") or "").strip().upper() != required_expiry_type
        ):
            continue
        key = getattr(item, "key", None)
        strike = getattr(item, "strike", None)
        side = str(getattr(item, "option_type", "") or "").strip().upper()
        expiry = str(getattr(item, "expiry", "") or "").strip()
        expiry_type = str(getattr(item, "expiry_type", "") or "").strip().upper()
        expiry_date = _parse_option_expiry(expiry)
        if (
            not isinstance(key, InstrumentKey)
            or isinstance(strike, bool) or not isinstance(strike, (int, float))
            or not isfinite(strike) or strike <= 0
            or side not in {"CE", "PE"}
            or expiry_date is None or not expiry_type
        ):
            continue
        # Descriptor identity must agree with the canonical key; never pair
        # metadata that points at a different exchange/segment.
        descriptor_exchange = str(getattr(item, "exchange", "") or "").strip().upper()
        descriptor_segment = str(getattr(item, "segment", "") or "").strip().upper()
        key_exchange = str(key.exchange or "").strip().upper()
        key_segment = str(key.segment or "").strip().upper()
        if (
            descriptor_exchange != "NFO" or descriptor_segment != "NFO"
            or key_exchange != "NFO" or key_segment != "NFO"
            or descriptor_exchange != key_exchange
            or descriptor_segment != key_segment
        ):
            continue
        candidates.append((item, float(strike), side, expiry, expiry_type, expiry_date))

    if not candidates:
        return None

    # Shared Runner may legitimately own weekly and monthly chains together.
    # Normalize supported broker expiry formats before ordering: raw strings
    # such as 27NOV2026 and 03DEC2026 do not sort chronologically.
    # Keep original expiry text in selected descriptor metadata.
    expiry_families = sorted({
        (expiry_date, expiry, expiry_type)
        for _, _, _, expiry, expiry_type, expiry_date in candidates
    })
    for expiry_date, expiry, expiry_type in expiry_families:
        family = [
            row for row in candidates
            if row[3] == expiry and row[4] == expiry_type and row[5] == expiry_date
        ]
        strike_distances = {
            strike: abs(strike - float(spot))
            for strike in {row[1] for row in family}
        }
        nearest_distance = min(strike_distances.values())
        nearest_strikes = [
            strike for strike, distance in strike_distances.items()
            if distance == nearest_distance
        ]
        # If spot is exactly between two strikes, registry ordering must not
        # decide which option pair supplies confirmation. Treat this expiry as
        # ambiguous and try the next expiry family, if one exists.
        if len(nearest_strikes) != 1:
            continue
        nearest_strike = nearest_strikes[0]
        at_strike = [row for row in family if row[1] == nearest_strike]
        by_side: dict[str, list[Any]] = {"CE": [], "PE": []}
        for item, _, side, _, _, _ in at_strike:
            by_side[side].append(item)
        # An ambiguous family is not resolved by registry order. Continue to
        # the next expiry only when this family lacks an unambiguous pair.
        if len(by_side["CE"]) != 1 or len(by_side["PE"]) != 1:
            continue
        ce, pe = by_side["CE"][0], by_side["PE"][0]
        if ce.key != pe.key:
            return ce, pe
    return None

class EarlyImpulseSharedRunnerAdapter:
    def __init__(self, runner: Any, local_feed: SharedIndexRunnerLocalFeedManager):
        self.runner = runner
        self.local_feed = local_feed
        self.signal_runner = EarlyImpulseLiveRunner()
        self.feed: CommonStrategyMarketFeed | None = None
        self._lock = RLock()
        # Independent atomic OFF fence: stop() can publish intent even while
        # _start() holds the adapter state lock during feed registration.
        self._off_requested = Event()
        # Serialize public lifecycle transitions without holding state lock
        # while CommonStrategyMarketFeed.stop() waits for callback completion.
        self._lifecycle_lock = RLock()
        # Fences callbacks retained by an old feed across stop/reconfigure/restart.
        self._callback_generation = 0
        # Operator intent is distinct from feed readiness/runtime status.
        # Recovery may retry only while this remains explicitly enabled.
        self._desired_enabled = False
        self._recovery_attempts = 0
        self._recovery_failures = 0
        self._last_recovery_at_ns: int | None = None
        self._roles: dict[str, str] = {}
        # Stable semantic role identity survives token/expiry rotation.
        self._role_specs: dict[str, tuple[str, str]] = {}
        self._epoch: int | None = None
        self._last_error: str | None = None
        self._option_keys: tuple[str, ...] = ()
        self._option_quotes: dict[str, dict[str, Any]] = {}
        self._option_cumulative: dict[str, dict[str, int]] = {}
        self._option_selection: dict[str, dict[str, Any]] = {}
        self._latency_samples = 0
        self._latency_invalid_clock = 0
        self._last_queue_delay_ns: int | None = None
        self._max_queue_delay_ns = 0
        self._last_callback_duration_ns: int | None = None
        self._max_callback_duration_ns = 0
        self._last_source_age_ns: int | None = None
        self._max_source_age_ns = 0
        self._max_queue_delay_limit_ns = self.signal_runner.max_age_ns
        self._queue_delay_rejections = 0
        self._source_age_rejections = 0
        self._invalid_source_timestamp_samples = 0
        self._future_source_timestamp_rejections = 0

    def _active_descriptors(self) -> dict[str, Any]:
        reader = getattr(self.runner, "strategy_universe_snapshot", None)
        if callable(reader):
            snapshot = reader()
            return dict(snapshot.get("active_descriptors", {}))
        # Compatibility path for the pre-atomic runner interface. Production
        # uses strategy_universe_snapshot() above; legacy adapters resolve only
        # currently active registry entries and never create subscriptions.
        lifecycle = getattr(self.runner, "lifecycle", None)
        active_keys = getattr(lifecycle, "active_keys", None)
        spot_feed = getattr(lifecycle, "_spot_feed", None)
        manager = getattr(spot_feed, "manager", None)
        registry = getattr(manager, "registry", None)
        get_descriptor = getattr(registry, "get", None)
        if not callable(active_keys) or not callable(get_descriptor):
            return {}
        descriptors = {}
        for key in active_keys():
            descriptor = get_descriptor(key)
            if descriptor is not None:
                descriptors[key.value] = descriptor
        return descriptors

    def _select_atm_option_descriptors(
        self, underlying: str, *, snapshot: dict[str, Any] | None = None,
    ) -> tuple[Any, ...]:
        """Select only the configured spot underlying's ATM CE/PE pair.

        A NIFTY scanner must not depend on BANKNIFTY option availability (or
        vice versa); both contracts must already be owned by Shared Runner.
        """
        if snapshot is not None:
            market = snapshot
        else:
            universe_reader = getattr(self.runner, "strategy_universe_snapshot", None)
            if callable(universe_reader):
                market = universe_reader()
            else:
                # Compatibility for older read-only runner adapters/test doubles.
                # The production Shared Runner always uses its atomic universe snapshot.
                legacy = self.runner.snapshot() if callable(getattr(self.runner, "snapshot", None)) else {}
                lifecycle = getattr(self.runner, "lifecycle", None)
                option_reader = getattr(lifecycle, "option_descriptors", None)
                market = {**legacy, "option_descriptors": tuple(option_reader()) if callable(option_reader) else ()}
        spots = market.get("latest_spots", {})
        descriptors = market.get("option_descriptors", ())
        spot_row = spots.get(underlying) or {}
        spot = spot_row.get("price")
        if (
            spot_row.get("fresh") is not True
            or not isinstance(spot, (int, float)) or isinstance(spot, bool)
            or not isfinite(spot) or spot <= 0
        ):
            if self._option_selection:
                self._option_selection = {}
                self._option_quotes.clear()
                self._option_cumulative.clear()
            self.signal_runner.set_option_pair_selection(None)
            return ()
        pair = select_nearest_atm_pair(descriptors, underlying, float(spot))
        if pair is None:
            if self._option_selection:
                self._option_selection = {}
                self._option_quotes.clear()
                self._option_cumulative.clear()
            # Clear both adapter-side cumulative counters and signal-runner
            # pair context. Reused broker tokens must never inherit volume/OI
            # baselines from a retired expiry or strike.
            self.signal_runner.set_option_pair_selection(None)
            return ()
        ce, pe = pair
        selection = {
            "underlying": underlying, "strike": float(ce.strike), "expiry": ce.expiry,
            "expiry_type": ce.expiry_type,
            "ce_key": ce.key.value, "pe_key": pe.key.value,
        }
        previous = self._option_selection.get(underlying)
        if previous != selection:
            # Broker tokens may be reused across expiry/contract rollover.
            # Token-keyed quote and cumulative maps are therefore invalidated
            # whenever the full contract identity changes.
            self._option_quotes.clear()
            self._option_cumulative.clear()
        self._option_selection = {underlying: selection}
        self.signal_runner.set_option_pair_selection(selection)
        return ce, pe

    def configure_roles(self, roles: dict[str, str]) -> dict:
        with self._lifecycle_lock:
            return self._configure_roles(roles)

    def _configure_roles(self, roles: dict[str, str]) -> dict:
        if not isinstance(roles, dict) or len(roles) != 3:
            raise ValueError("configure exactly three active instrument keys: spot, future and cross")
        allowed = {"spot", "future", "cross"}
        if set(roles.values()) != allowed:
            raise ValueError("role map must contain one each of spot, future and cross")
        active = self._active_descriptors()
        staged = {}
        role_specs = {}
        spot_underlying = None
        for raw_key, raw_role in roles.items():
            key, role = str(raw_key).strip(), str(raw_role).strip().lower()
            descriptor = active.get(key)
            if descriptor is None:
                raise ValueError(f"instrument is not currently active in Shared Runner: {key}")
            if descriptor.instrument_type not in {"index", "future"}:
                raise ValueError("this initial adapter batch accepts active index/future roles only")
            if not _has_canonical_role_identity(descriptor):
                raise ValueError("role descriptor exchange/segment does not match its canonical instrument key")
            if role == "spot" and descriptor.instrument_type != "index":
                raise ValueError("spot role must reference an index instrument")
            if role == "future" and descriptor.instrument_type != "future":
                raise ValueError("future role must reference an index future")
            if descriptor.underlying not in {"NIFTY", "BANKNIFTY"}:
                raise ValueError("only NIFTY/BANKNIFTY instruments are permitted")
            staged[key] = role
            role_specs[role] = (descriptor.underlying, descriptor.instrument_type)
            if role == "spot":
                spot_underlying = descriptor.underlying
        if role_specs["future"][0] != spot_underlying:
            raise ValueError("future role must match the spot underlying")
        if role_specs["cross"][1] != "index" or role_specs["cross"][0] == spot_underlying:
            raise ValueError("cross role must be the other active index underlying")
        with self._lock:
            self._callback_generation += 1
            old_feed, self.feed = self.feed, None
            self.signal_runner.disable()
        # stop() is a callback barrier. Never hold the adapter state lock while
        # waiting for it: callbacks may need that lock before they can finish.
        if old_feed is not None:
            old_feed.stop()
        with self._lock:
            self.signal_runner.configure_roles(staged)
            self.signal_runner.set_option_underlying(spot_underlying)
            self._roles = staged
            self._role_specs = role_specs
            self._option_keys = ()
            self._option_quotes.clear()
            self._option_cumulative.clear()
            self._option_selection.clear()
            self.signal_runner.set_option_pair_selection(None)
            self._epoch = None
            self._last_error = None
        return self.snapshot()

    def start(self) -> dict:
        with self._lifecycle_lock:
            # A serialized explicit ON supersedes any earlier OFF request.
            self._off_requested.clear()
            with self._lock:
                self._desired_enabled = True
                if self.feed is not None:
                    return self.snapshot()
            return self._start()

    def recovery_requested(self) -> bool:
        """Lock-only operator-intent check for the lifecycle supervisor."""
        with self._lock:
            return self._desired_enabled and not self._off_requested.is_set() and self.feed is None and bool(self._roles)

    def recover(self, max_attempts: int = 3) -> dict:
        """Run a bounded, operator-requested recovery without owning shared feeds.

        Retry work is deliberately outside the broker callback path. OFF intent
        blocks recovery, and lifecycle serialization prevents duplicate local
        consumers. Backoff is short and capped; exhaustion leaves the adapter
        stopped and reports the final error.
        """
        if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or not 1 <= max_attempts <= 3:
            raise ValueError("max_attempts must be between 1 and 3")
        with self._lifecycle_lock:
            with self._lock:
                if not self._desired_enabled or self._off_requested.is_set():
                    raise RuntimeError("Early Impulse is operator-disabled; start it before recovery")
                if self.feed is not None:
                    return self.snapshot()
            last_error = None
            for attempt in range(1, max_attempts + 1):
                with self._lock:
                    if not self._desired_enabled or self._off_requested.is_set():
                        raise RuntimeError("Early Impulse was disabled; recovery cancelled")
                    self._recovery_attempts += 1
                    self._last_recovery_at_ns = monotonic_ns()
                try:
                    result = self._start()
                    retired_feed = None
                    with self._lock:
                        if not self._desired_enabled or self._off_requested.is_set():
                            # OFF intent can arrive while _start() is waiting on
                            # Shared Runner readiness/subscription. Do not report
                            # a successful recovery after the operator disabled it.
                            self._callback_generation += 1
                            retired_feed, self.feed = self.feed, None
                        else:
                            self._last_error = None
                            return result
                    if retired_feed is not None:
                        retired_feed.stop()
                    with self._lock:
                        self.signal_runner.disable()
                        self._option_keys = ()
                        self._option_quotes.clear()
                        self._option_cumulative.clear()
                        self._option_selection.clear()
                        self.signal_runner.set_option_pair_selection(None)
                        self._epoch = None
                        self._last_error = "RECOVERY_CANCELLED: operator disabled Early Impulse during start"
                    raise RuntimeError("Early Impulse was disabled; recovery cancelled")
                except Exception as exc:
                    last_error = str(exc)
                    with self._lock:
                        if not self._desired_enabled or self._off_requested.is_set():
                            self._last_error = (
                                "RECOVERY_CANCELLED: operator disabled Early Impulse during recovery"
                            )
                            raise RuntimeError(
                                "Early Impulse was disabled; recovery cancelled"
                            ) from exc
                        self._recovery_failures += 1
                        self._last_error = f"RECOVERY_ATTEMPT_{attempt}_FAILED: {last_error}"
                    if attempt < max_attempts:
                        sleep(min(0.1 * (2 ** (attempt - 1)), 0.4))
            raise RuntimeError(f"Early Impulse recovery exhausted {max_attempts} attempts: {last_error}")

    def _resolve_active_roles(self, active: dict[str, Any]) -> dict[str, str]:
        """Rebind stable role identities to current Shared Runner-owned contracts.

        Rebinding is exact: one active descriptor must match each stored
        underlying/type pair. Ambiguity or a missing role fails closed.
        """
        if set(self._role_specs) != {"spot", "future", "cross"}:
            # Backward-compatible recovery for an older process version:
            # derive identity only while every original key remains active.
            if set(self._roles.values()) != {"spot", "future", "cross"} or any(
                key not in active for key in self._roles
            ):
                raise RuntimeError("role identity metadata is incomplete; configure roles again")
            self._role_specs = {
                role: (active[key].underlying, active[key].instrument_type)
                for key, role in self._roles.items()
            }
        resolved: dict[str, str] = {}
        for role, (underlying, instrument_type) in self._role_specs.items():
            matches = [
                key for key, descriptor in active.items()
                if descriptor.underlying == underlying
                and descriptor.instrument_type == instrument_type
                and _has_canonical_role_identity(descriptor)
            ]
            if len(matches) != 1:
                raise RuntimeError(
                    f"cannot safely rebind {role} role for {underlying}: "
                    f"expected one active {instrument_type}, found {len(matches)}"
                )
            resolved[matches[0]] = role
        if set(resolved.values()) != {"spot", "future", "cross"}:
            raise RuntimeError("resolved role map is incomplete")
        return resolved

    def _start(self) -> dict:
        with self._lock:
            if self._off_requested.is_set():
                raise RuntimeError("Early Impulse OFF intent fences feed start")
            if self.feed is not None:
                return self.snapshot()
            if not self._roles:
                raise ValueError("configure active Shared Runner instruments first")
            # Production Shared Runner supplies one lock-consistent snapshot.
            # Keep the narrow fallback for lightweight test doubles/older
            # integrations; it is never used by the concrete runner.
            snapshot_method = getattr(self.runner, "strategy_universe_snapshot", None)
            if callable(snapshot_method):
                universe = snapshot_method()
                readiness = universe
                if not readiness.get("enabled") or not readiness.get("initial_option_bootstrap_done"):
                    raise RuntimeError("Shared Index Market Data Runner is not ready")
                active = dict(universe.get("active_descriptors", {}))
            else:
                readiness = self.runner.readiness_snapshot()
                if not readiness.get("enabled"):
                    raise RuntimeError("Shared Index Market Data Runner is not enabled")
                universe = None
                active = self._active_descriptors()
            resolved_roles = self._resolve_active_roles(active)
            if resolved_roles != self._roles or self.signal_runner._roles != resolved_roles:
                # Adapter and signal-runner role maps are separate state. A
                # preconfigured adapter must not skip configuring a fresh engine.
                self.signal_runner.configure_roles(resolved_roles)
                self._roles = resolved_roles
            descriptors = [active[key] for key in self._roles]
            spot_underlying = self._role_specs["spot"][0]
            option_descriptors = (
                self._select_atm_option_descriptors(spot_underlying, snapshot=universe)
                if universe is not None
                else self._select_atm_option_descriptors(spot_underlying)
            )
            if len(option_descriptors) != 2:
                raise RuntimeError(f"fresh {spot_underlying} ATM CE/PE contracts are not both available in Shared Runner")
            descriptors.extend(option_descriptors)
            self._option_keys = tuple(item.key.value for item in option_descriptors)
            self._option_quotes.clear()
            self._option_cumulative.clear()
            feed = CommonStrategyMarketFeed(CONSUMER, manager=self.local_feed, warm_start=False)
            self._callback_generation += 1
            callback_generation = self._callback_generation
            epoch = int(readiness.get("run_generation") or 0)
            self.signal_runner.on_session("LIVE", epoch, feed_ready=True, connected=True)
            self.signal_runner.set_consumer_generation(callback_generation)
            self.signal_runner.enable()
            # Publish the expected feed/epoch before start(): a local feed
            # implementation may deliver a queued record synchronously while
            # registering/subscribing. The callback must see a coherent active
            # lifecycle rather than treating the first record as an epoch race.
            self.feed = feed
            self._epoch = epoch
            try:
                if self._off_requested.is_set():
                    raise RuntimeError("Early Impulse OFF intent fences feed registration")
                feed.start(
                    descriptors,
                    lambda record, generation=callback_generation: self._on_record_for_generation(record, generation),
                )
                # OFF may be published without taking this state lock while
                # feed.start() is blocked. Recheck before validating/committing.
                if self._off_requested.is_set():
                    raise RuntimeError("Early Impulse OFF intent arrived during feed registration")
                # Feed registration is deliberately outside the runner epoch
                # lock (it may start workers/callbacks). Recheck immediately
                # after it completes so a concurrent ON/OFF cannot leave a
                # successfully-started but already-obsolete local consumer.
                # Expiry/ATM rotation is intentionally independent of the
                # Shared Runner ON/OFF generation. Re-read its atomic universe
                # after registration so a same-generation option rollover
                # cannot leave this consumer attached to a retired CE/PE pair.
                runner_state_lock = getattr(self.runner, "_lock", None)
                runner_epoch_lock = getattr(
                    self.runner, "_generation_lock", runner_state_lock
                )
                # Option rotations do not advance run_generation. Hold the
                # runner state lock from the final universe snapshot through
                # the epoch fence so rotation cannot slip between validation
                # and local-consumer commit. Lock order remains adapter ->
                # runner state -> runner generation, matching lifecycle paths.
                with (runner_state_lock if runner_state_lock is not None else nullcontext()):
                    if callable(snapshot_method) and runner_epoch_lock is not None:
                        latest_universe = snapshot_method()
                        latest_epoch = int(latest_universe.get("run_generation") or 0)
                        if latest_epoch != epoch:
                            raise RuntimeError(
                                "Shared Runner generation changed during Early Impulse feed start"
                            )
                        latest_options = {
                            item.key.value: item
                            for item in tuple(latest_universe.get("option_descriptors", ()))
                            if getattr(getattr(item, "key", None), "value", None)
                        }
                        selected_keys = tuple(self._option_keys)
                        if (
                            latest_epoch != epoch
                            or len(selected_keys) != 2
                            or any(key not in latest_options for key in selected_keys)
                        ):
                            raise RuntimeError(
                                "Shared Runner option universe changed during Early Impulse feed start"
                            )
                        selected_pair = self._option_selection.get(spot_underlying) or {}
                        for key, side in (
                            (selected_pair.get("ce_key"), "CE"),
                            (selected_pair.get("pe_key"), "PE"),
                        ):
                            descriptor = latest_options.get(str(key or ""))
                            if (
                                descriptor is None
                                or str(getattr(descriptor, "underlying", "") or "").upper()
                                != str(selected_pair.get("underlying") or "").upper()
                                or getattr(descriptor, "strike", None) != selected_pair.get("strike")
                                or str(getattr(descriptor, "expiry", "") or "")
                                != str(selected_pair.get("expiry") or "")
                                or str(getattr(descriptor, "expiry_type", "") or "").upper()
                                != str(selected_pair.get("expiry_type") or "").upper()
                                or str(getattr(descriptor, "option_type", "") or "").upper() != side
                            ):
                                raise RuntimeError(
                                    "Shared Runner option universe changed during Early Impulse feed start"
                                )
                        latest_spot_row = (
                            latest_universe.get("latest_spots", {}) or {}
                        ).get(spot_underlying) or {}
                        latest_spot = latest_spot_row.get("price")
                        if (
                            latest_spot_row.get("fresh") is True
                            and isinstance(latest_spot, (int, float))
                            and not isinstance(latest_spot, bool)
                            and isfinite(latest_spot) and latest_spot > 0
                        ):
                            latest_pair = select_nearest_atm_pair(
                                tuple(latest_options.values()), spot_underlying, float(latest_spot)
                            )
                            latest_pair_keys = (
                                tuple(item.key.value for item in latest_pair) if latest_pair else ()
                            )
                            if latest_pair_keys != selected_keys:
                                raise RuntimeError(
                                    "Shared Runner ATM option pair changed during Early Impulse feed start"
                                )
                    with self._runner_epoch_guard(epoch) as epoch_current:
                        if not epoch_current:
                            raise RuntimeError(
                                "Shared Runner generation changed during Early Impulse feed start"
                            )
            except Exception:
                # If registration completed, stop() is the callback/worker
                # barrier. If start() failed before _started became true,
                # stop() may be a no-op, so always clear the consumer as the
                # final orphan-registration safeguard.
                try:
                    try:
                        # CommonStrategyMarketFeed sets _started only after
                        # subscribe succeeds. Clear a partially registered
                        # consumer directly; stop() is only a started-feed barrier.
                        if getattr(feed, "_started", getattr(feed, "started", False)):
                            feed.stop()
                    finally:
                        self.local_feed.clear_consumer(CONSUMER)
                finally:
                    self._callback_generation += 1
                    self.feed = None
                    self.signal_runner.disable()
                    self._option_keys = ()
                    self._option_quotes.clear()
                    self._option_cumulative.clear()
                    self._option_selection.clear()
                    self.signal_runner.set_option_pair_selection(None)
                    self._epoch = None
                raise
            self._last_error = None
        return self.snapshot()

    def reconcile_active_universe(self) -> dict:
        """Rebind a running local consumer after Shared Runner contract rotation.

        Called by the lifecycle supervisor, never by a market-data callback.
        It polls one atomic Shared Runner universe snapshot and restarts only
        this scanner's local consumer when the epoch, role contracts, or ATM
        CE/PE pair changes. It never adds Shared Runner subscriptions.
        """
        with self._lifecycle_lock:
            with self._lock:
                if not self._desired_enabled or self.feed is None:
                    return self.snapshot()

            reader = getattr(self.runner, "strategy_universe_snapshot", None)
            if not callable(reader):
                return self.snapshot()
            universe = reader()
            if not universe.get("enabled") or not universe.get("initial_option_bootstrap_done"):
                epoch = int(universe.get("run_generation") or 0)
                old_feed = None
                with self._lock:
                    with self._runner_epoch_guard(epoch) as epoch_current:
                        if epoch_current:
                            # OFF/bootstrap reset may produce no more ticks, so
                            # retire the local consumer from the supervisor path.
                            self._callback_generation += 1
                            old_feed, self.feed = self.feed, None
                            self.signal_runner.on_session(
                                "STOPPED", epoch, feed_ready=False, connected=False
                            )
                            self.signal_runner.disable()
                            self._option_keys = ()
                            self._option_quotes.clear()
                            self._option_cumulative.clear()
                            self._option_selection.clear()
                            self.signal_runner.set_option_pair_selection(None)
                            self._epoch = None
                            self._last_error = (
                                "SHARED_RUNNER_NOT_READY; waiting for runner recovery"
                            )
                if not epoch_current:
                    return self.snapshot()
                if old_feed is not None:
                    old_feed.stop()
                return self.snapshot()

            active = dict(universe.get("active_descriptors", {}))
            epoch = int(universe.get("run_generation") or 0)
            with self._lock:
                current_roles = dict(self._roles)
                current_option_keys = tuple(self._option_keys)
                current_epoch = self._epoch
                spot_underlying = self._role_specs.get("spot", (None, None))[0]

            try:
                resolved_roles = self._resolve_active_roles(active)
            except RuntimeError as exc:
                resolved_roles = {}
                role_error = str(exc)
            else:
                role_error = None

            # A feed epoch or role-contract change must be handled even if
            # the latest spot is temporarily stale. For ATM-only changes,
            # avoid churn until a fresh spot is available; still retire a pair
            # whose descriptors have already disappeared from the universe.
            spot_row = (universe.get("latest_spots", {}) or {}).get(spot_underlying) or {}
            spot = spot_row.get("price")
            spot_fresh = (
                spot_row.get("fresh") is True
                and isinstance(spot, (int, float)) and not isinstance(spot, bool)
                and isfinite(spot) and spot > 0
            )
            option_descriptors = tuple(universe.get("option_descriptors", ()))
            if spot_fresh:
                pair = select_nearest_atm_pair(
                    option_descriptors, spot_underlying, float(spot)
                )
                next_option_keys = tuple(item.key.value for item in pair) if pair else ()
            else:
                pair = None
                next_option_keys = current_option_keys

            # A broker token may be reused when an expiry rolls. Comparing
            # keys alone would miss that replacement and keep the old CE/PE
            # selection alive. Compare the full contract identity as well.
            with self._lock:
                current_selection = dict(self._option_selection.get(spot_underlying) or {})
            descriptor_by_key = {
                item.key.value: item for item in option_descriptors
                if getattr(getattr(item, "key", None), "value", None)
            }
            selected_option_identity_changed = False
            if current_option_keys:
                if len(current_option_keys) != 2 or not current_selection:
                    selected_option_identity_changed = True
                else:
                    for key, side in (
                        (current_selection.get("ce_key"), "CE"),
                        (current_selection.get("pe_key"), "PE"),
                    ):
                        descriptor = descriptor_by_key.get(str(key or ""))
                        if (
                            descriptor is None
                            or str(getattr(descriptor, "underlying", "") or "").upper()
                            != str(current_selection.get("underlying") or "").upper()
                            or getattr(descriptor, "strike", None) != current_selection.get("strike")
                            or str(getattr(descriptor, "expiry", "") or "")
                            != str(current_selection.get("expiry") or "")
                            or str(getattr(descriptor, "expiry_type", "") or "").upper()
                            != str(current_selection.get("expiry_type") or "").upper()
                            or str(getattr(descriptor, "option_type", "") or "").upper() != side
                        ):
                            selected_option_identity_changed = True
                            break
            selected_option_removed = any(key not in active for key in current_option_keys)
            changed = (
                role_error is not None
                or resolved_roles != current_roles
                or epoch != current_epoch
                or selected_option_removed
                or selected_option_identity_changed
                or (spot_fresh and next_option_keys != current_option_keys)
            )
            if not changed:
                return self.snapshot()

            old_feed = None
            with self._lock:
                # The universe snapshot was collected before role/ATM analysis.
                # Revalidate its runner epoch at the commit boundary; if ON/OFF
                # overtook this reconciliation, discard the stale decision.
                with self._runner_epoch_guard(epoch) as epoch_current:
                    if epoch_current:
                        # Fence queued callbacks before waiting for the feed barrier.
                        # Do not hold the runner generation lock across stop()/join().
                        self._callback_generation += 1
                        old_feed, self.feed = self.feed, None
                        self.signal_runner.disable()
                        self._option_keys = ()
                        self._option_quotes.clear()
                        self._option_cumulative.clear()
                        self._option_selection.clear()
                        self.signal_runner.set_option_pair_selection(None)
                        self._epoch = None
                        self._last_error = (
                            f"ROLE_REBIND_REQUIRED: {role_error}" if role_error
                            else "SHARED_UNIVERSE_ROTATED: rebinding local consumer"
                        )
            if not epoch_current:
                return self.snapshot()
            if old_feed is not None:
                old_feed.stop()

            # _start() takes a fresh atomic snapshot and resolves the exact
            # currently-owned contracts again, closing the detect/start race.
            try:
                result = self._start()
            except Exception as exc:
                with self._lock:
                    self._last_error = f"UNIVERSE_REBIND_FAILED: {str(exc)[:240]}"
                raise
            with self._lock:
                self._last_error = None
            return result

    @contextmanager
    def _runner_epoch_guard(self, expected_epoch: int):
        """Serialize scanner commits with Shared Runner start/stop generation changes.

        Lock order is adapter state -> Shared Runner generation lock -> signal
        runner lock. Shared Runner lifecycle never acquires the adapter lock,
        and the guarded sections contain only bounded in-memory scanner commits.
        """
        runner_lock = getattr(
            self.runner, "_generation_lock", getattr(self.runner, "_lock", None)
        )
        if runner_lock is None:
            # Callers have already taken their best available readiness/universe
            # snapshot. Re-reading here creates a third, non-atomic observation.
            yield not self._off_requested.is_set()
            return
        with runner_lock:
            current = getattr(self.runner, "_run_generation", None)
            if current is None:
                readiness = self.runner.readiness_snapshot()
                current = int(readiness.get("run_generation") or 0)
            yield current == expected_epoch and not self._off_requested.is_set()

    def _record_latency(self, callback_started_ns: int, received_ns: Any, exchange_ts: Any, generation: int | None = None) -> bool:
        """Record separate monotonic/wall-clock metrics and validate freshness."""
        with self._lock:
            if generation is not None and generation != self._callback_generation:
                return False
            valid_clock = (
                isinstance(received_ns, int) and not isinstance(received_ns, bool)
                and received_ns > 0 and callback_started_ns >= received_ns
            )
            queue_fresh = False
            if valid_clock:
                delay = callback_started_ns - received_ns
                self._last_queue_delay_ns = delay
                self._max_queue_delay_ns = max(self._max_queue_delay_ns, delay)
                self._latency_samples += 1
                queue_fresh = delay <= self._max_queue_delay_limit_ns
                if not queue_fresh:
                    self._queue_delay_rejections += 1
            else:
                self._latency_invalid_clock += 1
            source_fresh = False
            if (
                isinstance(exchange_ts, int) and not isinstance(exchange_ts, bool)
                and exchange_ts > 0
            ):
                source_age = time_ns() - exchange_ts
                if source_age < 0:
                    # Future exchange timestamps are not fresh data. Keep them
                    # distinct from stale source frames so clock skew is visible.
                    self._future_source_timestamp_rejections += 1
                elif source_age <= self.signal_runner.max_age_ns:
                    self._last_source_age_ns = source_age
                    self._max_source_age_ns = max(self._max_source_age_ns, source_age)
                    source_fresh = True
                else:
                    self._source_age_rejections += 1
            else:
                self._invalid_source_timestamp_samples += 1
            return queue_fresh and source_fresh

    def _on_record(self, record) -> None:
        # Compatibility entry point for direct callers/tests; live feeds use a
        # generation-capturing closure created by start().
        with self._lock:
            generation = self._callback_generation
        self._on_record_for_generation(record, generation)

    def _on_record_for_generation(self, record, generation: int) -> None:
        # Old feed callbacks must never mutate a newer lifecycle generation.
        with self._lock:
            if generation != self._callback_generation or self._off_requested.is_set():
                return
        # Measure the entire callback, including every early-return path.
        callback_started_ns = monotonic_ns()
        try:
            self._process_record(record, callback_started_ns, generation)
        finally:
            duration = max(0, monotonic_ns() - callback_started_ns)
            with self._lock:
                if generation == self._callback_generation:
                    self._last_callback_duration_ns = duration
                    self._max_callback_duration_ns = max(self._max_callback_duration_ns, duration)

    @contextmanager
    def _current_option_universe_guard(self, record):
        """Hold the Shared Runner universe stable while accepting an option tick.

        Option expiry/ATM rotations do not bump run_generation. The runner's
        state lock serializes this short validation+cache commit with rotation;
        no broker or worker operation is performed inside the guard.
        """
        runner_lock = getattr(self.runner, "_lock", None)

        def matches_current_universe() -> bool:
            reader = getattr(self.runner, "strategy_universe_snapshot", None)
            if not callable(reader):
                return False
            universe = reader()
            if not universe.get("enabled") or not universe.get("initial_option_bootstrap_done"):
                return False
            with self._lock:
                selection = dict(self._option_selection.get(
                    str(getattr(record, "underlying", "") or "").upper()
                ) or {})
                expected_keys = tuple(self._option_keys)
            key = getattr(getattr(record, "instrument", None), "value", "")
            descriptors = tuple(universe.get("option_descriptors", ()))
            descriptor = next((
                item for item in descriptors
                if getattr(getattr(item, "key", None), "value", None) == key
            ), None)
            side = str(getattr(getattr(record, "option_type", None), "value",
                               getattr(record, "option_type", "")) or "").upper()
            if (
                descriptor is None or not selection or key not in expected_keys
                or str(getattr(descriptor, "underlying", "") or "").upper()
                != str(selection.get("underlying") or "").upper()
                or getattr(descriptor, "strike", None) != selection.get("strike")
                or str(getattr(descriptor, "expiry", "") or "")
                != str(selection.get("expiry") or "")
                or str(getattr(descriptor, "expiry_type", "") or "").upper()
                != str(selection.get("expiry_type") or "").upper()
                or str(getattr(descriptor, "option_type", "") or "").upper() != side
                or str(getattr(record, "underlying", "") or "").upper()
                != str(selection.get("underlying") or "").upper()
                or getattr(record, "strike", None) != selection.get("strike")
                or str(getattr(record, "expiry", "") or "") != str(selection.get("expiry") or "")
                or str(getattr(record, "expiry_type", "") or "").upper()
                != str(selection.get("expiry_type") or "").upper()
            ):
                return False

            spot_row = (universe.get("latest_spots", {}) or {}).get(
                str(selection.get("underlying") or "").upper()
            ) or {}
            spot = spot_row.get("price")
            if (
                spot_row.get("fresh") is True
                and isinstance(spot, (int, float)) and not isinstance(spot, bool)
                and isfinite(spot) and spot > 0
            ):
                current_pair = select_nearest_atm_pair(
                    descriptors, str(selection["underlying"]), float(spot)
                )
                current_keys = tuple(item.key.value for item in current_pair) if current_pair else ()
                if current_keys != expected_keys:
                    return False
            return True

        # Global lock order is adapter state -> Shared Runner state.
        # _start() and lifecycle reconciliation already follow this order.
        # Taking runner._lock first here would deadlock against a concurrent
        # start/reconfigure path holding adapter._lock while reading a runner
        # snapshot. Keep both locks only around this bounded in-memory check
        # and option-cache commit performed by the caller.
        with self._lock:
            if runner_lock is None:
                yield matches_current_universe()
            else:
                with runner_lock:
                    yield matches_current_universe()

    def _option_cumulative_deltas(
        self, key: str, volume: int | None, oi: int | None,
    ) -> tuple[int | None, int | None]:
        """Update independent cumulative counters without inventing reset deltas.

        Missing one metric must not erase the last valid baseline for the other.
        Traded volume is cumulative and a decrease indicates a reset, so its
        delta is suppressed while the lower value becomes the new baseline.
        Open interest is a live outstanding-position snapshot, not a monotonic
        counter; decreases are valid negative deltas (unwinding) and are kept.
        """
        previous = self._option_cumulative.get(key, {})
        volume_delta = (
            volume - previous["volume"]
            if volume is not None and "volume" in previous and volume >= previous["volume"]
            else None
        )
        oi_delta = (
            oi - previous["oi"]
            if oi is not None and "oi" in previous
            else None
        )
        current = dict(previous)
        if volume is not None:
            current["volume"] = volume
        if oi is not None:
            current["oi"] = oi
        if current:
            self._option_cumulative[key] = current
        return volume_delta, oi_delta

    def _process_record(self, record, callback_started_ns: int, generation: int | None = None) -> None:
        received_ns = getattr(record, "received_at_monotonic_ns", None)
        exchange_ts = getattr(record, "exchange_timestamp_ns", None)
        # First read deliberately occurs outside the adapter lock. The
        # second read below is the epoch fence: if Shared Runner restarts
        # between reads, the old queued tick is retired before touching state.
        readiness = self.runner.readiness_snapshot()
        with self._lock:
            if generation is not None and generation != self._callback_generation:
                return
            readiness = self.runner.readiness_snapshot()
            epoch = int(readiness.get("run_generation") or 0)
            ready = bool(readiness.get("enabled"))
        if not ready:
            with self._lock:
                if generation is not None and generation != self._callback_generation:
                    return
                with self._runner_epoch_guard(epoch) as epoch_current:
                    if not epoch_current:
                        return
                    self.signal_runner.on_session("STOPPED", epoch, feed_ready=False, connected=False)
                    self.feed = None
                    # This callback is executing inside CommonStrategyMarketFeed's
                    # callback-epoch barrier. Retire only this local consumer.
                    self.local_feed.clear_consumer(CONSUMER)
                    self._option_keys = ()
                    self._option_quotes.clear()
                    self._option_cumulative.clear()
                    self._option_selection.clear()
                    self.signal_runner.disable()
                    self._last_error = "SHARED_RUNNER_NOT_READY; restart Early Impulse after feed readiness"
            return
        if self._epoch != epoch:
            with self._lock:
                if generation is not None and generation != self._callback_generation:
                    return
                with self._runner_epoch_guard(epoch) as epoch_current:
                    if not epoch_current:
                        return
                    # A Shared Runner restart invalidates selected ATM contracts
                    # and cumulative counters; never carry them into a new epoch.
                    self.signal_runner.on_session("LIVE", epoch, feed_ready=True, connected=True)
                    self._epoch = epoch
                    self.feed = None
                    self.local_feed.clear_consumer(CONSUMER)
                    self._option_keys = ()
                    self._option_quotes.clear()
                    self._option_cumulative.clear()
                    self._option_selection.clear()
                    self.signal_runner.disable()
                    self._last_error = "SHARED_RUNNER_EPOCH_CHANGED; restart Early Impulse after feed readiness"
            return
        # The local fan-out can only deliver keys that were subscribed while
        # Shared Runner owned them. Recheck the actual record key rather than
        # rebuilding the complete active descriptor registry on every tick.
        if not self.runner.state.is_instrument_allowed(record.instrument):
            with self._lock:
                if generation is not None and generation != self._callback_generation:
                    return
                with self._runner_epoch_guard(epoch) as epoch_current:
                    if not epoch_current:
                        return
                    self._last_error = "INSTRUMENT_ROTATED_OUT_OF_SHARED_RUNNER; reconfigure and restart"
                    self.feed = None
                    self.local_feed.clear_consumer(CONSUMER)
                    self._option_keys = ()
                    self._option_quotes.clear()
                    self._option_cumulative.clear()
                    self._option_selection.clear()
                    self.signal_runner.disable()
            return
        # Check the small, explicitly selected role/ATM set on core ticks.
        # This catches option expiry/strike rotation even when a retired option
        # never emits another tick after Shared Runner has removed it.
        if record.instrument.value in self._roles or record.instrument.value not in self._option_keys:
            tracked = tuple(self._roles) + self._option_keys
            if any(
                not self.runner.state.is_instrument_allowed(
                    InstrumentKey(*key.split(":", 2))
                )
                for key in tracked
            ):
                with self._lock:
                    if generation is not None and generation != self._callback_generation:
                        return
                    with self._runner_epoch_guard(epoch) as epoch_current:
                        if not epoch_current:
                            return
                        self._last_error = "SELECTED_CONTRACT_ROTATED_OUT_OF_SHARED_RUNNER; reconfigure and restart"
                        self.feed = None
                        self.local_feed.clear_consumer(CONSUMER)
                        self._option_keys = ()
                        self._option_quotes.clear()
                        self._option_cumulative.clear()
                        self._option_selection.clear()
                        self.signal_runner.disable()
                return
        exchange_ts = record.exchange_timestamp_ns
        received_ns = record.received_at_monotonic_ns
        # Reject stale queue items before either option context or signal
        # history changes. Queue delay is monotonic; source age is wall-clock.
        if not self._record_latency(callback_started_ns, received_ns, exchange_ts, generation):
            return
        now_wall_ns = time_ns()
        if exchange_ts - now_wall_ns > 1_000_000_000:
            return
        if record.instrument.value in self._option_keys:
            # Expiry rollover is not represented by run_generation. Validate
            # the exact current descriptor and ATM pair under the Shared
            # Runner universe lock before touching either leg's quote cache.
            with self._current_option_universe_guard(record) as option_current:
                if not option_current:
                    # A delayed record from a retired contract is not evidence
                    # that the currently selected pair is invalid. In particular,
                    # broker token reuse can make an old queued NIFTY record share
                    # a key with a new BANKNIFTY descriptor. Reject only this
                    # record; the supervisor owns universe reconciliation and
                    # must not have its valid new-pair caches cleared by stale data.
                    with self._lock:
                        if generation is not None and generation != self._callback_generation:
                            return
                        self._last_error = (
                            "STALE_OPTION_RECORD_REJECTED; current pair retained"
                        )
                    return
                with self._lock:
                    if generation is not None and generation != self._callback_generation:
                        return
                    with self._runner_epoch_guard(epoch) as epoch_current:
                        if not epoch_current:
                            return
                        # Reject reordered packets before changing the adapter's
                        # cumulative baselines or quote cache. The signal runner
                        # independently fences its accepted pair.
                        previous = self._option_quotes.get(record.instrument.value)
                        if previous and (
                            received_ns <= (previous.get("received_at_monotonic_ns") or 0)
                            or exchange_ts <= (previous.get("exchange_timestamp_ns") or 0)
                        ):
                            return
                        volume_delta, oi_delta = self._option_cumulative_deltas(
                            record.instrument.value, record.volume, record.oi,
                        )
                        self._option_quotes[record.instrument.value] = {
                            "key": record.instrument.value,
                            "volume_delta": volume_delta, "oi_delta": oi_delta,
                            "symbol": record.symbol, "underlying": record.underlying,
                            "strike": record.strike, "option_type": getattr(record.option_type, "value", record.option_type),
                            "expiry": record.expiry, "expiry_type": getattr(record, "expiry_type", None), "ltp": record.ltp, "bid": record.bid,
                            "ask": record.ask, "bid_qty": record.bid_qty, "ask_qty": record.ask_qty,
                            "volume": record.volume, "oi": record.oi,
                            "exchange_timestamp_ns": exchange_ts,
                            "received_at_monotonic_ns": received_ns,
                            # Provenance binds both option legs to the same
                            # Shared Runner epoch and local consumer lifecycle.
                            "feed_epoch": epoch,
                            "consumer_generation": generation,
                        }
                        self.signal_runner.on_option_quote(self._option_quotes[record.instrument.value], epoch)
            return
        with self._lock:
            if generation is not None and generation != self._callback_generation:
                return
            with self._runner_epoch_guard(epoch) as epoch_current:
                if not epoch_current:
                    return
                self.signal_runner.on_tick(
                    record, epoch, feed_ready=True, received_ns=received_ns,
                    consumer_generation=(generation if isinstance(generation, int) and generation > 0 else None),
                )

    def stop(self) -> dict:
        # Event.set() is independent of _lock: OFF is visible even while
        # _start() holds the state lock across a slow local-feed registration.
        self._off_requested.set()
        # Publish OFF intent before waiting for lifecycle serialization. If a
        # recovery worker currently owns the lifecycle lock, it must observe
        # this flag before any subsequent retry; if it is already in _start(),
        # this stop runs immediately afterward and tears that feed down.
        with self._lock:
            self._desired_enabled = False
        with self._lifecycle_lock:
            with self._lock:
                self._callback_generation += 1
                feed, self.feed = self.feed, None
            # Feed stop waits for any in-flight callback to leave its epoch
            # barrier. Keep the adapter state lock free during that wait.
            if feed is not None:
                feed.stop()
            with self._lock:
                self.signal_runner.disable()
                self._option_keys = ()
                self._option_quotes.clear()
                self._option_cumulative.clear()
                self._option_selection.clear()
                self._epoch = None
        return self.snapshot()

    def snapshot(self) -> dict:
        with self._lock:
            runner_snapshot = self.signal_runner.snapshot()
            return {
                "status": "RUNNING" if self.feed is not None else "STOPPED",
                "desired_enabled": self._desired_enabled and not self._off_requested.is_set(),
                "off_requested": self._off_requested.is_set(),
                "recovery": {
                    "policy": "OPERATOR_REQUESTED_BOUNDED_RETRY",
                    "max_attempts_per_request": 3,
                    "attempts_total": self._recovery_attempts,
                    "failures_total": self._recovery_failures,
                    "last_attempt_monotonic_ns": self._last_recovery_at_ns,
                },
                "consumer": CONSUMER,
                "configured_roles": dict(self._roles),
                "last_error": self._last_error,
                "latency": {
                    "samples": self._latency_samples,
                    "invalid_clock_samples": self._latency_invalid_clock,
                    "queue_delay_rejections": self._queue_delay_rejections,
                    "source_age_rejections": self._source_age_rejections,
                    "invalid_source_timestamp_samples": self._invalid_source_timestamp_samples,
                    "future_source_timestamp_rejections": self._future_source_timestamp_rejections,
                    "max_queue_delay_limit_ms": self._max_queue_delay_limit_ns / 1e6,
                    "last_queue_delay_ms": self._last_queue_delay_ns / 1e6 if self._last_queue_delay_ns is not None else None,
                    "max_queue_delay_ms": self._max_queue_delay_ns / 1e6,
                    "last_callback_duration_ms": self._last_callback_duration_ns / 1e6 if self._last_callback_duration_ns is not None else None,
                    "max_callback_duration_ms": self._max_callback_duration_ns / 1e6,
                    "last_source_age_ms": self._last_source_age_ns / 1e6 if self._last_source_age_ns is not None else None,
                    "max_source_age_ms": self._max_source_age_ns / 1e6,
                    "clock_domains": {"queue_delay": "monotonic", "source_age": "wall_clock"},
                },
                "local_feed": (
                    self.local_feed.snapshot()
                    if callable(getattr(self.local_feed, "snapshot", None))
                    else {"available": False, "consumer_count": 0, "subscription_count": 0}
                ),
                "runner": runner_snapshot,
                "option_context": {
                    "selection": dict(self._option_selection),
                    "pair_ready": runner_snapshot.get("option_pair_ready", False),
                    "frame_aligned": runner_snapshot.get("option_pair_frame_aligned", False),
                    "frame_received_ns": runner_snapshot.get("option_pair_frame_received_ns"),
                    "pair_state": runner_snapshot.get("option_pair_state", "UNKNOWN"),
                    "rejection_reason": runner_snapshot.get("option_pair_rejection_reason"),
                    "evaluation_usable": bool(runner_snapshot.get("option_pair_evaluation_usable", False)),
                    "selected_contract_count": len(self._option_keys),
                    # Never publish adapter-side quote copies already retired
                    # by the signal runner's atomic pair invalidation.
                    "quotes": {
                        key: dict(quote) for key, quote in self._option_quotes.items()
                        if key not in runner_snapshot.get("option_pair_refresh", {}).get("invalidation_reasons", {})
                    },
                    # Freshness alone is not quote usability. Keep the UI count
                    # consistent with the engine's fail-closed BBO/depth gate.
                    "fresh_quote_count": sum(
                        1 for key, quote in self._option_quotes.items()
                        if key not in runner_snapshot.get("option_pair_refresh", {}).get("invalidation_reasons", {})
                        and isinstance(quote.get("ltp"), (int, float))
                        and not isinstance(quote.get("ltp"), bool) and isfinite(quote["ltp"]) and quote["ltp"] > 0
                        and isinstance(quote.get("bid"), (int, float))
                        and not isinstance(quote.get("bid"), bool) and isfinite(quote["bid"]) and quote["bid"] > 0
                        and isinstance(quote.get("ask"), (int, float))
                        and not isinstance(quote.get("ask"), bool) and isfinite(quote["ask"]) and quote["ask"] >= quote["bid"]
                        and isinstance(quote.get("bid_qty"), (int, float))
                        and not isinstance(quote.get("bid_qty"), bool) and isfinite(quote["bid_qty"]) and quote["bid_qty"] >= 0
                        and isinstance(quote.get("ask_qty"), (int, float))
                        and not isinstance(quote.get("ask_qty"), bool) and isfinite(quote["ask_qty"]) and quote["ask_qty"] >= 0
                        and quote["bid_qty"] + quote["ask_qty"] > 0
                        and 0 <= time_ns() - int(quote.get("exchange_timestamp_ns") or 0) <= self.signal_runner.max_age_ns
                    ),
                    "invalid_quote_count": len(
                        runner_snapshot.get("option_pair_refresh", {}).get("invalidation_reasons", {})
                    ),
                    "mode": "READ_ONLY_ATM_CE_PE_CONTEXT",
                },
                "owns_broker_websocket": False,
                "order_routing_enabled": False,
            }
