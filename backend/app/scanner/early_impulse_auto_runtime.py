"""Auto-start both index scanners without creating a physical broker subscription."""
from __future__ import annotations

from threading import RLock
from time import time_ns
from typing import Any

from app.scanner.early_impulse_hub_adapter import CONSUMER, EarlyImpulseHubAdapter, _make_plan

INDICES = ("NIFTY", "BANKNIFTY")


class EarlyImpulseAutoRuntime:
    """Two independent local lanes; one failed index does not stop its peer."""

    def __init__(self, owner: Any, *, on_signal=None, alert_status=None, session_open=lambda: True, confirmation_only=None, native_iv_reader=None):
        self.owner = owner
        self._alert_status = alert_status
        self._session_open = session_open
        self.adapters = {
            index: EarlyImpulseHubAdapter(
                owner, consumer_name=f"{CONSUMER}:{index.lower()}", on_signal=on_signal,
                session_open=session_open, impulse_lifecycle=True, confirmation_only=confirmation_only,
                native_iv_reader=native_iv_reader
            )
            for index in INDICES
        }
        self._structure_reader = None
        if any(a._confirmation_only for a in self.adapters.values()):
            from .early_impulse_structure import ImpulseStructureReader
            self._structure_reader = ImpulseStructureReader()
        self._prior_structure_available: bool | None = None if self._structure_reader is None else False
        self._prior_structure_status: str | None = None if self._structure_reader is None else "UNINITIALIZED"
        self._prior_structure_reason: str | None = None
        self._last_pushed_structure: Any = None
        self._lock = RLock()
        self._desired = True
        self._configured = set()
        self._errors = {}

    def start(self) -> dict:
        with self._lock:
            self._desired = True
        return self.snapshot()

    def configure_roles(self, roles: dict) -> dict:
        raise ValueError("Both index roles are selected automatically from Shared Runner")

    def reconcile_active_universe(self) -> None:
        with self._lock:
            if not self._desired:
                return
            if not self._session_open():
                for index in tuple(self._configured):
                    try:
                        self.adapters[index].stop()
                        self.adapters[index].signal_runner.reset_impulse_session()
                        self._configured.discard(index)
                    except (RuntimeError, ValueError) as exc:
                        self._errors[index] = str(exc)
                return
            structure = self._structure_reader.snapshot_for(time_ns()) if self._structure_reader is not None else None
            structure_changed = False
            if self._structure_reader is not None:
                diag = self._structure_reader.diagnostics()
                self._prior_structure_available = structure is not None
                self._prior_structure_status = diag["status"]
                self._prior_structure_reason = diag["reason"]
                if structure != self._last_pushed_structure:
                    structure_changed = True
                    self._last_pushed_structure = structure
            for index, adapter in self.adapters.items():
                try:
                    if self._structure_reader is not None and (structure_changed or index not in self._configured):
                        adapter.signal_runner.set_confirmation_structure(structure)
                    if index not in self._configured:
                        other = "BANKNIFTY" if index == "NIFTY" else "NIFTY"
                        plan = _make_plan(self.owner.strategy_universe_snapshot(), {
                            "spot": (index, "index"), "future": (index, "future"),
                            "cross": (other, "index"),
                        })
                        adapter.configure_roles(dict(plan.roles))
                        self._configured.add(index)
                        adapter.start()
                    elif adapter.recovery_requested():
                        universe = self.owner.strategy_universe_snapshot()
                        if universe.get("enabled") and universe.get("initial_option_bootstrap_done"):
                            adapter.recover(max_attempts=1)
                    else:
                        adapter.reconcile_active_universe()
                    self._errors.pop(index, None)
                except (RuntimeError, ValueError) as exc:
                    self._errors[index] = str(exc)

    def recovery_requested(self) -> bool:
        # Reconciliation itself owns the recovery of each independent lane.
        return False

    def recover(self, max_attempts=1) -> dict:
        self.reconcile_active_universe()
        return self.snapshot()

    def stop(self) -> dict:
        with self._lock:
            self._desired = False
            self._configured.clear()
            for index, adapter in self.adapters.items():
                try:
                    adapter.stop()
                except (RuntimeError, ValueError) as exc:
                    self._errors[index] = str(exc)
        return self.snapshot()

    def page_states(self) -> dict:
        # Each pair is an atomic capture under its own local admission fence.
        # Avoid holding the supervisor lock across both worker snapshots.
        return {index: adapter.page_state() for index, adapter in self.adapters.items()}

    def telegram_snapshot(self) -> dict:
        return self._alert_status() if self._alert_status is not None else {"configured": False, "running": False}

    def snapshot(self) -> dict:
        with self._lock:
            states = {index: adapter.snapshot() for index, adapter in self.adapters.items()}
            primary = states["NIFTY"]
            return {
                **primary,
                "desired_enabled": self._desired,
                "indices": states,
                "auto_selected": True,
                "prior_structure_available": self._prior_structure_available,
                "prior_structure_status": self._prior_structure_status,
                "prior_structure_reason": self._prior_structure_reason,
                "auto_errors": dict(self._errors),
                "telegram": self.telegram_snapshot(),
            }
