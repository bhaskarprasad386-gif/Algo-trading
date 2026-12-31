"""Persistent alert event recording and restart-safe per-signal cooldowns."""
from __future__ import annotations

import hashlib
import json
from math import isfinite
from datetime import datetime
from zoneinfo import ZoneInfo
from typing import Any

from sqlalchemy import and_, or_, update
from sqlalchemy.exc import IntegrityError

from app.models.iv_early_entry_alert import IVEarlyEntryAlertEvent, IVEarlyEntryCooldown
from app.models.iv_early_entry_notification import IVEarlyEntryNotificationOutbox
from .models import AlertCandidate, AlertState


def _begin_immediate_if_sqlite(session: Any) -> None:
    bind = session.get_bind()
    if bind is not None and bind.dialect.name == "sqlite":
        conn = session.connection()
        raw = getattr(conn.connection, "driver_connection", conn.connection)
        if not getattr(raw, "in_transaction", False):
            conn.exec_driver_sql("BEGIN IMMEDIATE")


class _DuplicateDirectionalEpisode(Exception):
    """Internal rollback signal; no contract cooldown/outbox changes commit."""


class _OverlappingDirectionalEpisode(Exception):
    """Unchanged price corridor across rolling completed observations."""


class _DirectionalFlipBlocked(Exception):
    """Rollback opposite momentum publication without consuming claims."""


class AlertCooldownStore:
    def __init__(self, session_factory: Any, *, cooldown_seconds: int = 600) -> None:
        if cooldown_seconds < 1:
            raise ValueError("cooldown_seconds must be positive")
        self.session_factory = session_factory
        self.cooldown_ns = cooldown_seconds * 1_000_000_000

    @staticmethod
    def key(candidate: AlertCandidate) -> str:
        # Strategy A and B continue to share the same broad contract/direction key.
        return "|".join((
            candidate.underlying.upper(), candidate.expiry,
            f"{candidate.strike:g}", candidate.direction.upper(),
        ))

    @staticmethod
    def setup_fingerprint(candidate: AlertCandidate) -> str:
        """Stable setup identity; exclude per-tick values/timestamps."""
        metadata = candidate.metadata if isinstance(candidate.metadata, dict) else {}
        checks = metadata.get("checks") if isinstance(metadata.get("checks"), dict) else {}
        if candidate.strategy == "IV_VOLUME_MOMENTUM":
            history = checks.get("history_timestamps_ns", {})
            history = history if isinstance(history, dict) else {}
            bars = history.get("spot_bars", ())
            anchor = {
                "strategy": candidate.strategy,
                "spot_bar_window": list(bars)[-15:] if isinstance(bars, (list, tuple)) else [],
                "strike": float(candidate.strike),
                "direction": candidate.direction.upper(),
            }
        elif candidate.strategy == "OI_WALL_REJECTION":
            timestamps = checks.get("change_timestamps_ns", {})
            timestamps = timestamps if isinstance(timestamps, dict) else {}
            wall_history = checks.get("wall_history_timestamps_ns", ())
            anchor = {
                "strategy": candidate.strategy,
                # The completed rejection candle is the setup boundary.
                # OI wall observations may continue updating within that same
                # setup and must not turn every tick into a new alert identity.
                "rejection_candle": timestamps.get("rejection_candle"),
                "wall_strike": metadata.get("wall_strike", candidate.strike),
                "direction": candidate.direction.upper(),
            }
        else:
            explicit = metadata.get("setup_id") or metadata.get("setup_fingerprint")
            anchor = {
                "explicit_setup": str(explicit) if explicit is not None else None,
                "strike": float(candidate.strike),
                "direction": candidate.direction.upper(),
                "expiry": candidate.expiry,
            }
        encoded = json.dumps(anchor, sort_keys=True, separators=(",", ":"), default=str)
        return hashlib.sha256(encoded.encode("utf-8")).hexdigest()[:24]

    @staticmethod
    def _same_rolling_momentum_setup(previous_event, candidate: AlertCandidate) -> bool:
        """Do not manufacture a new setup from one rolling candle at the same spot.

        Compare only explicit completed-bar identities, not quote age or elapsed
        time. Disjoint setups and changed spot references remain eligible.
        """
        if (previous_event is None or candidate.strategy != "IV_VOLUME_MOMENTUM"
                or previous_event.strategy != candidate.strategy
                or previous_event.spot != candidate.spot):
            return False
        def bars(metadata):
            try:
                values = metadata["checks"]["history_timestamps_ns"]["spot_bars"][-15:]
                return tuple(values) if len(values) == 15 and all(type(v) is int for v in values) else ()
            except (KeyError, TypeError, ValueError):
                return ()
        try:
            previous = bars(json.loads(previous_event.metadata_json or "{}"))
        except (TypeError, ValueError):
            return False
        current = bars(candidate.metadata)
        return bool(previous and current and previous[1:] == current[:-1])

    @staticmethod
    def _directional_episode_key(candidate: AlertCandidate) -> str | None:
        if (candidate.strategy != "IV_VOLUME_MOMENTUM"
                or candidate.metadata.get("_directional_episode_claim") is not True):
            return None
        try:
            bars = candidate.metadata["checks"]["history_timestamps_ns"]["spot_bars"][-15:]
            short = candidate.metadata.get("short_joint_geometry") == "OBSERVED_SPOT_BARS_V1"
            if ((len(bars) not in (2, 3) if short else len(bars) != 15)
                    or any(type(stamp) is not int or stamp <= 0 for stamp in bars)
                    or any(b <= a for a,b in zip(bars,bars[1:]))):
                return None
        except (KeyError, TypeError, ValueError):
            return None
        digest = hashlib.sha256(json.dumps(bars, separators=(",", ":")).encode()).hexdigest()[:24]
        return "|".join(("EPISODE", candidate.underlying.upper(), candidate.expiry,
                         candidate.direction.upper(), digest))

    @staticmethod
    def _momentum_geometry(metadata):
        try:
            checks = metadata["checks"]
            bars = tuple(checks["history_timestamps_ns"]["spot_bars"][-15:])
            geometry = checks["consolidation_geometry"]
            low, high = geometry["low"], geometry["high"]
            short = metadata.get("short_joint_geometry") == "OBSERVED_SPOT_BARS_V1"
            if ((len(bars) not in (2, 3) if short else len(bars) != 15)
                    or any(type(v) is not int or v <= 0 for v in bars)
                    or any(b <= a for a,b in zip(bars,bars[1:]))
                    or any(type(v) not in (int,float) or not isfinite(v) or v <= 0
                           for v in (low,high)) or low > high):
                return None
            return bars, low, high
        except (KeyError, TypeError, ValueError):
            return None

    @classmethod
    def _overlapping_directional_episode(cls, session, candidate):
        """Candidate-only indexed read; never a per-observation history scan.

        Keep the exact-window unique fence independent. For rolling windows
        suppress only an unchanged, overlapping price corridor. A genuinely
        changed corridor, disjoint window or invalidated prior alert can rearm.
        """
        current = cls._momentum_geometry(candidate.metadata)
        if current is None:
            return False
        previous = (session.query(IVEarlyEntryAlertEvent)
            .filter(IVEarlyEntryAlertEvent.underlying == candidate.underlying,
                    IVEarlyEntryAlertEvent.expiry == candidate.expiry,
                    IVEarlyEntryAlertEvent.direction == candidate.direction,
                    IVEarlyEntryAlertEvent.strategy == candidate.strategy,
                    IVEarlyEntryAlertEvent.state.in_((AlertState.EARLY_ENTRY.value,
                        AlertState.INVALIDATED.value, AlertState.EXPIRED.value)),
                    IVEarlyEntryAlertEvent.observed_at_ns <= candidate.observed_at_ns)
            .order_by(IVEarlyEntryAlertEvent.observed_at_ns.desc(),
                      IVEarlyEntryAlertEvent.id.desc()).first())
        if previous is None or previous.state != AlertState.EARLY_ENTRY.value:
            return False
        try:
            prior = cls._momentum_geometry(json.loads(previous.metadata_json or "{}"))
        except (TypeError, ValueError):
            return False
        if prior is None:
            return False
        old_bars, low, high = prior
        new_bars, new_low, new_high = current
        return (low == new_low and high == new_high
                and old_bars != new_bars and bool(set(old_bars).intersection(new_bars))
                and low <= previous.spot <= high and low <= candidate.spot <= high)

    @staticmethod
    def _direction_guard_enabled(candidate):
        return (candidate.strategy in {"IV_VOLUME_MOMENTUM", "OI_WALL_REJECTION"}
                and (candidate.metadata.get("_directional_publication_guard") is True
                     or (candidate.strategy == "IV_VOLUME_MOMENTUM"
                         and candidate.metadata.get("_directional_episode_claim") is True)))

    @classmethod
    def _lock_direction_scope(cls, session, candidate):
        """Serialize qualified writers before reading any prior setup.

        Two permanent per-index lock rows in the existing cooldown table.
        PostgreSQL/SQLite upsert handles the initial insert race. No scan,
        new table, schema migration or time-based authorization.
        """
        if not cls._direction_guard_enabled(candidate):
            return
        dialect = session.get_bind().dialect.name
        if dialect == "postgresql":
            from sqlalchemy.dialects.postgresql import insert
        elif dialect == "sqlite":
            from sqlalchemy.dialects.sqlite import insert
        else:
            raise _DirectionalFlipBlocked("DIRECTION_SCOPE_LOCK_UNSUPPORTED")
        key = "DIRECTION_SCOPE|" + candidate.underlying.upper()
        stmt = insert(IVEarlyEntryCooldown).values(
            cooldown_key=key, last_alert_ns=0, expiry="", strategy="DIRECTION_SCOPE")
        session.execute(stmt.on_conflict_do_nothing(index_elements=["cooldown_key"]))
        session.execute(update(IVEarlyEntryCooldown)
            .where(IVEarlyEntryCooldown.cooldown_key == key)
            .values(last_alert_ns=IVEarlyEntryCooldown.last_alert_ns))

    @classmethod
    def _guard_momentum_direction(cls, session, candidate):
        """Check all outstanding opposite setups, not just the latest event.

        The per-index publication lock is already held. Read a bounded
        active set only for qualified candidates. Validate every opposite
        boundary before mutating any row or notification.
        """
        if not cls._direction_guard_enabled(candidate):
            return None
        local = datetime.fromtimestamp(candidate.observed_at_ns / 1e9,
                                       tz=ZoneInfo("Asia/Kolkata"))
        day_start = int(local.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()) * 10**9
        scope = session.query(IVEarlyEntryAlertEvent).filter(
            IVEarlyEntryAlertEvent.underlying == candidate.underlying,
            IVEarlyEntryAlertEvent.expiry == candidate.expiry,
            IVEarlyEntryAlertEvent.strategy.in_(("IV_VOLUME_MOMENTUM","OI_WALL_REJECTION")),
            IVEarlyEntryAlertEvent.state.in_((AlertState.EARLY_ENTRY.value,
                AlertState.INVALIDATED.value, AlertState.EXPIRED.value)),
            IVEarlyEntryAlertEvent.observed_at_ns >= day_start)
        latest = scope.order_by(IVEarlyEntryAlertEvent.observed_at_ns.desc(),
                                IVEarlyEntryAlertEvent.id.desc()).first()
        if latest is not None and latest.observed_at_ns > candidate.observed_at_ns:
            raise _DirectionalFlipBlocked("DIRECTIONAL_EVENT_ORDER_REGRESSION")
        opposite = (scope.filter(IVEarlyEntryAlertEvent.state == AlertState.EARLY_ENTRY.value,
                    IVEarlyEntryAlertEvent.direction != candidate.direction)
                    .order_by(IVEarlyEntryAlertEvent.id).limit(257).with_for_update().all())
        if len(opposite) > 256:
            raise _DirectionalFlipBlocked("ACTIVE_DIRECTION_HISTORY_LIMIT")
        if not opposite:
            return None
        evidence = []
        try:
            structure = candidate.metadata["market_structure"]
            spot, stamp = structure["spot"], structure["spot_timestamp_ns"]
            if (structure.get("quality") not in {"OBSERVED","WARMING"}
                    or structure.get("session_date") != local.date().isoformat()
                    or type(stamp) is not int
                    or not day_start <= stamp <= candidate.observed_at_ns
                    or type(spot) not in (int,float) or not isfinite(spot) or spot <= 0):
                raise ValueError("unverified geometry")
            for previous in opposite:
                prior_metadata = json.loads(previous.metadata_json or "{}")
                # Compare exchange spot sequence to exchange spot sequence.
                # Local evaluator time is only a conservative fallback for
                # older events without authoritative spot-source metadata.
                prior_structure = prior_metadata.get("market_structure") or {}
                prior_source = prior_structure.get("spot_timestamp_ns")
                if prior_source is None:
                    prior_source = previous.observed_at_ns
                elif (prior_structure.get("quality") not in {"OBSERVED","WARMING"}
                        or prior_structure.get("session_date") != local.date().isoformat()
                        or type(prior_source) is not int
                        or not day_start <= prior_source <= previous.observed_at_ns):
                    raise ValueError("invalid previous spot provenance")
                if stamp <= prior_source:
                    raise ValueError("spot source order did not advance")
                if previous.strategy == "OI_WALL_REJECTION":
                    wall = prior_metadata["wall_strike"]
                    if type(wall) not in (int,float) or not isfinite(wall) or wall <= 0:
                        raise ValueError("invalid prior wall")
                    low = high = wall
                else:
                    prior = cls._momentum_geometry(prior_metadata)
                    if prior is None:
                        raise ValueError("missing prior momentum corridor")
                    _, low, high = prior
                crossed = ((previous.direction == "BULLISH" and candidate.direction == "BEARISH" and spot < low)
                           or (previous.direction == "BEARISH" and candidate.direction == "BULLISH" and spot > high))
                if not crossed:
                    raise _DirectionalFlipBlocked("OPPOSITE_PRESSURE_PRIOR_SETUP_ACTIVE")
                evidence.append({"event_id":previous.id,"strategy":previous.strategy,
                                 "direction":previous.direction,
                                 "boundary":low if candidate.direction=="BEARISH" else high,
                                 "prior_spot_timestamp_ns":prior_source})
        except (KeyError, TypeError, ValueError):
            raise _DirectionalFlipBlocked("REVERSAL_EVIDENCE_UNAVAILABLE")
        for previous in opposite:
            previous.state = AlertState.INVALIDATED.value
            previous.reason = ("OI_WALL_BREACHED_ON_OPPOSITE_ENTRY"
                               if previous.strategy == "OI_WALL_REJECTION"
                               else "MOMENTUM_SETUP_BOUNDARY_BREACHED_ON_OPPOSITE_ENTRY")
            if cls._skip_queued_notifications(session, previous.id):
                previous.delivery_status = "SKIPPED"
        return {"spot":spot,"spot_timestamp_ns":stamp,"invalidated_setups":evidence}

    @classmethod
    def _claim_directional_episode(cls, session, candidate, episode_key):
        if episode_key is None:
            return
        if session.get(IVEarlyEntryCooldown, episode_key) is not None:
            raise _DuplicateDirectionalEpisode
        if cls._overlapping_directional_episode(session, candidate):
            raise _OverlappingDirectionalEpisode
        session.add(IVEarlyEntryCooldown(cooldown_key=episode_key,
            last_alert_ns=candidate.observed_at_ns, expiry=candidate.expiry,
            strategy="IV_VOLUME_MOMENTUM"))
        # The same transaction covers the contract cooldown, episode and
        # outbox. The unique key is the concurrency fence across strikes.
        session.flush()

    @staticmethod
    def _persist_candidate_event(
        session: Any, candidate: AlertCandidate, key: str,
        metadata: dict[str, Any],
    ) -> int:
        """Persist the alert and its notification outbox in the caller's transaction."""
        event = IVEarlyEntryAlertEvent(
            strategy=candidate.strategy, underlying=candidate.underlying,
            expiry=candidate.expiry, strike=candidate.strike,
            direction=candidate.direction, option_type=candidate.option_type,
            state=candidate.state.value, observed_at_ns=candidate.observed_at_ns,
            spot=candidate.spot, premium=candidate.premium,
            iv_change_points=candidate.iv_change_points,
            volume_ratio=candidate.volume_ratio, reason=candidate.reason,
            metadata_json=json.dumps(metadata, sort_keys=True, separators=(",", ":"), default=str),
            cooldown_key=key, delivery_status="PENDING",
        )
        session.add(event)
        session.flush()
        event_id = int(event.id)
        notification_payload = {
            "event_id": event_id, "strategy": candidate.strategy,
            "underlying": candidate.underlying, "expiry": candidate.expiry,
            "strike": candidate.strike, "direction": candidate.direction,
            "option_type": candidate.option_type, "state": candidate.state.value,
            "spot": candidate.spot, "premium": candidate.premium,
            "iv_change_points": candidate.iv_change_points,
            "volume_ratio": candidate.volume_ratio, "reason": candidate.reason,
            "observed_at_ns": candidate.observed_at_ns,
            # Internal dedup identity belongs in the event row, not in
            # the public notification metadata (same contract as latest()).
            "metadata": {k: v for k, v in metadata.items() if k != "_setup_fingerprint"},
        }
        session.add(IVEarlyEntryNotificationOutbox(
            event_id=event_id, channel="TELEGRAM", status="PENDING",
            payload_json=json.dumps(notification_payload, sort_keys=True, separators=(",", ":"), default=str),
            attempts=0, next_attempt_ns=candidate.observed_at_ns,
            lease_until_ns=None, last_error="",
        ))
        return event_id

    def record(self, candidate: AlertCandidate) -> dict[str, Any]:
        """Persist one event per structural setup; replace old setup claims."""
        if candidate.state != AlertState.EARLY_ENTRY:
            raise ValueError("only EARLY_ENTRY candidates can consume cooldown")
        key = self.key(candidate)
        fingerprint = self.setup_fingerprint(candidate)
        episode_key = self._directional_episode_key(candidate)
        metadata = dict(candidate.metadata or {})
        metadata["_setup_fingerprint"] = fingerprint
        if episode_key:
            metadata["_directional_episode_key"] = episode_key
        session = self.session_factory()
        try:
            try:
                with session.begin():
                    self._lock_direction_scope(session, candidate)
                    # A crash after destination commit but before pending-spool
                    # ACK must never create another event/outbox, even if the
                    # original alert has since been invalidated or expired.
                    previous_identity = session.query(IVEarlyEntryAlertEvent).filter_by(
                        cooldown_key=key, strategy=candidate.strategy,
                        observed_at_ns=candidate.observed_at_ns,
                    ).filter(IVEarlyEntryAlertEvent.state != AlertState.CONFLICT.value).first()
                    if previous_identity is not None:
                        # Preserve the existing same-setup rejection vocabulary.
                        return {"accepted": False, "reason": "DUPLICATE_SETUP",
                                "cooldown_key": key, "event_id": int(previous_identity.id)}
                    state = session.get(IVEarlyEntryCooldown, key)
                    if state is not None:
                        # Acquire the row write lock before reading the latest
                        # event so competing workers cannot both replace it.
                        session.execute(
                            update(IVEarlyEntryCooldown)
                            .where(IVEarlyEntryCooldown.cooldown_key == key)
                            .values(last_alert_ns=state.last_alert_ns)
                        )
                        previous_event = (
                            session.query(IVEarlyEntryAlertEvent)
                            .filter(IVEarlyEntryAlertEvent.cooldown_key == key)
                            .order_by(IVEarlyEntryAlertEvent.observed_at_ns.desc(),
                                      IVEarlyEntryAlertEvent.id.desc())
                            .first()
                        )
                        try:
                            previous_fingerprint = (
                                json.loads(previous_event.metadata_json or "{}").get("_setup_fingerprint")
                                if previous_event is not None else None
                            )
                        except (TypeError, ValueError, json.JSONDecodeError):
                            previous_fingerprint = None
                        elapsed = candidate.observed_at_ns - state.last_alert_ns
                        previous_active = (
                            previous_event is not None
                            and previous_event.state == AlertState.EARLY_ENTRY.value
                        )
                        same_setup = (previous_fingerprint == fingerprint
                                      or self._same_rolling_momentum_setup(previous_event, candidate))
                        legacy_duplicate = previous_fingerprint is None and elapsed < self.cooldown_ns
                        cross_strategy_duplicate = (
                            previous_event is not None
                            and previous_event.strategy != candidate.strategy
                            and elapsed < self.cooldown_ns
                        )
                        if previous_active and (same_setup or legacy_duplicate or cross_strategy_duplicate):
                            return {
                                "accepted": False,
                                "reason": "DUPLICATE_SETUP" if same_setup else "COOLDOWN_ACTIVE",
                                "cooldown_key": key,
                                "setup_fingerprint": fingerprint,
                                "remaining_ns": max(0, self.cooldown_ns - elapsed),
                            }
                        state.last_alert_ns = candidate.observed_at_ns
                        state.expiry = candidate.expiry
                        state.strategy = candidate.strategy
                    else:
                        session.add(IVEarlyEntryCooldown(
                            cooldown_key=key, last_alert_ns=candidate.observed_at_ns,
                            expiry=candidate.expiry, strategy=candidate.strategy,
                        ))

                    self._claim_directional_episode(session, candidate, episode_key)
                    flip_evidence = self._guard_momentum_direction(session, candidate)
                    if flip_evidence is not None:
                        metadata["directional_reversal_evidence"] = flip_evidence
                    event_id = self._persist_candidate_event(session, candidate, key, metadata)
                return {
                    "accepted": True, "event_id": event_id,
                    "cooldown_key": key, "setup_fingerprint": fingerprint,
                }
            except IntegrityError:
                # Two workers may race to create the first cooldown row. The
                # unique-key loser must re-enter a fresh transaction and apply
                # the same structural-setup decision against the committed
                # winner, rather than rejecting every different setup.
                session.rollback()
                try:
                    with session.begin():
                        self._lock_direction_scope(session, candidate)
                        if episode_key and session.get(IVEarlyEntryCooldown, episode_key) is not None:
                            raise _DuplicateDirectionalEpisode
                        state = session.get(IVEarlyEntryCooldown, key)
                        if state is None:
                            raise
                        session.execute(
                            update(IVEarlyEntryCooldown)
                            .where(IVEarlyEntryCooldown.cooldown_key == key)
                            .values(last_alert_ns=state.last_alert_ns)
                        )
                        session.refresh(state)
                        previous_event = (
                            session.query(IVEarlyEntryAlertEvent)
                            .filter(IVEarlyEntryAlertEvent.cooldown_key == key)
                            .order_by(IVEarlyEntryAlertEvent.observed_at_ns.desc(),
                                      IVEarlyEntryAlertEvent.id.desc())
                            .first()
                        )
                        try:
                            previous_fingerprint = (
                                json.loads(previous_event.metadata_json or "{}").get("_setup_fingerprint")
                                if previous_event is not None else None
                            )
                        except (TypeError, ValueError, json.JSONDecodeError):
                            previous_fingerprint = None
                        elapsed = candidate.observed_at_ns - state.last_alert_ns
                        previous_active = (
                            previous_event is not None
                            and previous_event.state == AlertState.EARLY_ENTRY.value
                        )
                        same_setup = (previous_fingerprint == fingerprint
                                      or self._same_rolling_momentum_setup(previous_event, candidate))
                        legacy_duplicate = previous_fingerprint is None and elapsed < self.cooldown_ns
                        cross_strategy_duplicate = (
                            previous_event is not None
                            and previous_event.strategy != candidate.strategy
                            and elapsed < self.cooldown_ns
                        )
                        if previous_active and (same_setup or legacy_duplicate or cross_strategy_duplicate):
                            return {
                                "accepted": False,
                                "reason": "DUPLICATE_SETUP" if same_setup else "COOLDOWN_ACTIVE",
                                "cooldown_key": key,
                                "setup_fingerprint": fingerprint,
                                "remaining_ns": max(0, self.cooldown_ns - elapsed),
                            }
                        state.last_alert_ns = candidate.observed_at_ns
                        state.expiry = candidate.expiry
                        state.strategy = candidate.strategy
                        self._claim_directional_episode(session, candidate, episode_key)
                        flip_evidence = self._guard_momentum_direction(session, candidate)
                        if flip_evidence is not None:
                            metadata["directional_reversal_evidence"] = flip_evidence
                        event_id = self._persist_candidate_event(session, candidate, key, metadata)
                    return {
                        "accepted": True, "event_id": event_id,
                        "cooldown_key": key, "setup_fingerprint": fingerprint,
                    }
                except IntegrityError:
                    # A second competing first-row insert is not expected after
                    # the winner has committed; preserve fail-closed behavior.
                    session.rollback()
                    raise
        except _DirectionalFlipBlocked as exc:
            session.rollback()
            return {"accepted": False, "reason": str(exc),
                    "cooldown_key": key, "setup_fingerprint": fingerprint}
        except (_DuplicateDirectionalEpisode, _OverlappingDirectionalEpisode) as exc:
            session.rollback()
            reason = ("OVERLAPPING_DIRECTIONAL_EPISODE" if isinstance(exc, _OverlappingDirectionalEpisode)
                      else "DUPLICATE_DIRECTIONAL_EPISODE")
            return {"accepted": False, "reason": reason,
                    "cooldown_key": key, "setup_fingerprint": fingerprint}
        finally:
            session.close()

    def record_conflict(self, candidate: AlertCandidate) -> dict[str, Any]:
        """Persist an opposing-signal candidate for manual review without cooldown."""
        if candidate.state not in {AlertState.EARLY_ENTRY, AlertState.CONFLICT}:
            raise ValueError("conflict records require an entry candidate")
        key = self.key(candidate)
        session = self.session_factory()
        try:
            self._lock_direction_scope(session, candidate)
            previous = session.query(IVEarlyEntryAlertEvent).filter_by(
                cooldown_key=key, strategy=candidate.strategy,
                observed_at_ns=candidate.observed_at_ns, state=AlertState.CONFLICT.value,
            ).first()
            if previous is not None:
                event_id = int(previous.id)
                session.rollback()
                return {"accepted": False, "event_id": event_id,
                        "state": "CONFLICT", "reason": "DUPLICATE_CONFLICT"}
            row = IVEarlyEntryAlertEvent(
                strategy=candidate.strategy, underlying=candidate.underlying,
                expiry=candidate.expiry, strike=candidate.strike,
                direction=candidate.direction, option_type=candidate.option_type,
                state=AlertState.CONFLICT.value, observed_at_ns=candidate.observed_at_ns,
                spot=candidate.spot, premium=candidate.premium,
                iv_change_points=candidate.iv_change_points,
                volume_ratio=candidate.volume_ratio, reason=candidate.reason,
                metadata_json=json.dumps(candidate.metadata, sort_keys=True, separators=(",", ":"), default=str),
                cooldown_key=key, delivery_status="SKIPPED",
            )
            session.add(row)
            session.commit()
            return {"accepted": True, "event_id": row.id, "state": "CONFLICT"}
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    @staticmethod
    def _skip_queued_notifications(session: Any, event_id: int) -> int:
        """Cancel notifications not yet claimed; an in-flight HTTP send cannot be recalled."""
        result = session.execute(
            update(IVEarlyEntryNotificationOutbox)
            .where(
                IVEarlyEntryNotificationOutbox.event_id == int(event_id),
                IVEarlyEntryNotificationOutbox.status.in_(("PENDING", "RETRY", "WAITING_CONFIG")),
            )
            .values(
                status="SKIPPED", lease_until_ns=None, lease_token=None,
                last_error="ALERT_NO_LONGER_ACTIVE",
            )
        )
        return int(result.rowcount or 0)

    def transition(self, event_id: int, state: AlertState, *, reason: str) -> bool:
        """Idempotently update an alert lifecycle state without consuming cooldown."""
        if state not in {AlertState.INVALIDATED, AlertState.EXPIRED, AlertState.CONFLICT}:
            raise ValueError("unsupported lifecycle transition")
        session = self.session_factory()
        try:
            _begin_immediate_if_sqlite(session)
            row = session.get(IVEarlyEntryAlertEvent, int(event_id))
            if row is None or row.state != AlertState.EARLY_ENTRY.value:
                return False
            row.state = state.value
            row.reason = str(reason)[:2000]
            if self._skip_queued_notifications(session, row.id):
                row.delivery_status = "SKIPPED"
            if state == AlertState.INVALIDATED:
                # Release only this event's cooldown claim. The timestamp
                # predicate prevents a late lifecycle update from clearing a
                # newer alert's cooldown for the same signal key.
                session.query(IVEarlyEntryCooldown).filter(
                    IVEarlyEntryCooldown.cooldown_key == row.cooldown_key,
                    IVEarlyEntryCooldown.last_alert_ns == row.observed_at_ns,
                ).delete(synchronize_session=False)
            session.commit()
            return True
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def invalidate_breached_oi_walls(self, *, spot: float, observed_at_ns: int, underlying: str | None = None) -> int:
        """Invalidate OI-wall alerts only when spot breaches the recorded wall level."""
        if not isinstance(spot, (int, float)) or spot <= 0:
            return 0
        session = self.session_factory()
        changed = 0
        try:
            _begin_immediate_if_sqlite(session)
            query = session.query(IVEarlyEntryAlertEvent).filter(
                IVEarlyEntryAlertEvent.strategy == "OI_WALL_REJECTION",
                IVEarlyEntryAlertEvent.state == AlertState.EARLY_ENTRY.value,
            )
            if underlying:
                query = query.filter(IVEarlyEntryAlertEvent.underlying == str(underlying).strip().upper())
            rows = query.all()
            for row in rows:
                try:
                    metadata = json.loads(row.metadata_json or "{}")
                    wall = float(metadata["wall_strike"])
                except (ValueError, TypeError, KeyError, json.JSONDecodeError):
                    continue
                breached = (
                    row.direction == "BULLISH" and float(spot) < wall
                ) or (
                    row.direction == "BEARISH" and float(spot) > wall
                )
                if breached and observed_at_ns >= row.observed_at_ns:
                    row.state = AlertState.INVALIDATED.value
                    row.reason = "OI_WALL_BREACHED_BY_LIVE_SPOT"
                    if self._skip_queued_notifications(session, row.id):
                        row.delivery_status = "SKIPPED"
                    session.query(IVEarlyEntryCooldown).filter(
                        IVEarlyEntryCooldown.cooldown_key == row.cooldown_key,
                        IVEarlyEntryCooldown.last_alert_ns == row.observed_at_ns,
                    ).delete(synchronize_session=False)
                    changed += 1
            if changed:
                session.commit()
            return changed
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    @staticmethod
    def _parse_expiry_day(value: Any):
        """Normalize the expiry formats accepted by the IV universe resolver."""
        raw = str(value or "").strip()
        for fmt in ("%Y-%m-%d", "%d%b%Y", "%d%b%y", "%d-%b-%Y", "%d-%b-%y"):
            try:
                return datetime.strptime(raw.upper(), fmt).date()
            except ValueError:
                continue
        return None

    def expire_session_alerts(self, *, now: datetime) -> int:
        """Expire prior-session or contract-expired alerts; do not impose a clock cutoff."""
        if now.tzinfo is None:
            raise ValueError("now must be timezone-aware")
        local = now.astimezone(ZoneInfo("Asia/Kolkata"))
        session = self.session_factory()
        changed = 0
        try:
            day_start_ns = int(local.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()) * 1_000_000_000
            pruned = session.query(IVEarlyEntryCooldown).filter(
                IVEarlyEntryCooldown.cooldown_key.like("EPISODE|%"),
                IVEarlyEntryCooldown.last_alert_ns < day_start_ns,
            ).delete(synchronize_session=False)
            rows = (session.query(IVEarlyEntryAlertEvent)
                    .filter(IVEarlyEntryAlertEvent.state == AlertState.EARLY_ENTRY.value)
                    .all())
            for row in rows:
                expiry_day = self._parse_expiry_day(row.expiry)
                if expiry_day is None:
                    row.state = AlertState.EXPIRED.value
                    row.reason = "INVALID_EXPIRY_FORMAT"
                    if self._skip_queued_notifications(session, row.id):
                        row.delivery_status = "SKIPPED"
                    changed += 1
                elif datetime.fromtimestamp(
                    row.observed_at_ns / 1_000_000_000,
                    tz=ZoneInfo("Asia/Kolkata"),
                ).date() < local.date():
                    # A process restart before today's close must not revive
                    # an EARLY_ENTRY alert from the previous trading session.
                    row.state = AlertState.EXPIRED.value
                    row.reason = "PRIOR_SESSION_ALERT"
                    if self._skip_queued_notifications(session, row.id):
                        row.delivery_status = "SKIPPED"
                    changed += 1
                elif expiry_day < local.date():
                    row.state = AlertState.EXPIRED.value
                    row.reason = "OPTION_EXPIRY_PASSED"
                    if self._skip_queued_notifications(session, row.id):
                        row.delivery_status = "SKIPPED"
                    changed += 1
            if changed or pruned:
                session.commit()
            return changed
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def mark_delivery(self, event_id: int, status: str) -> bool:
        normalized = str(status).upper()
        if normalized not in {"PENDING", "SENT", "FAILED", "SKIPPED", "WAITING_CONFIG", "UNCERTAIN"}:
            raise ValueError("unsupported delivery status")
        session = self.session_factory()
        try:
            row = session.get(IVEarlyEntryAlertEvent, int(event_id))
            if row is None:
                return False
            row.delivery_status = normalized
            session.commit()
            return True
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def latest(
        self, *, limit: int = 20,
        before_observed_at_ns: int | None = None,
        before_id: int | None = None,
        underlying: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return stable newest-first history, with a timestamp+ID keyset cursor."""
        limit = max(1, min(int(limit), 101))
        if (before_observed_at_ns is None) != (before_id is None):
            raise ValueError("both cursor fields must be provided together")
        session = self.session_factory()
        try:
            query = session.query(IVEarlyEntryAlertEvent)
            if underlying:
                query = query.filter(IVEarlyEntryAlertEvent.underlying == str(underlying).strip().upper())
            if before_observed_at_ns is not None and before_id is not None:
                query = query.filter(or_(
                    IVEarlyEntryAlertEvent.observed_at_ns < int(before_observed_at_ns),
                    and_(
                        IVEarlyEntryAlertEvent.observed_at_ns == int(before_observed_at_ns),
                        IVEarlyEntryAlertEvent.id < int(before_id),
                    ),
                ))
            rows = (query
                    .order_by(IVEarlyEntryAlertEvent.observed_at_ns.desc(),
                              IVEarlyEntryAlertEvent.id.desc())
                    .limit(limit).all())
            result = []
            for row in rows:
                metadata = json.loads(row.metadata_json or "{}")
                metadata.pop("_setup_fingerprint", None)
                result.append({
                    "id": row.id, "strategy": row.strategy, "underlying": row.underlying,
                    "expiry": row.expiry, "strike": row.strike, "direction": row.direction,
                    "option_type": row.option_type, "state": row.state,
                    "observed_at_ns": row.observed_at_ns, "observed_at_ns_text": str(row.observed_at_ns), "spot": row.spot,
                    "premium": row.premium, "iv_change_points": row.iv_change_points,
                    "volume_ratio": row.volume_ratio, "reason": row.reason,
                    "metadata": metadata,
                    "delivery_status": row.delivery_status,
                })
            return result
        finally:
            session.close()


__all__ = ["AlertCooldownStore"]
