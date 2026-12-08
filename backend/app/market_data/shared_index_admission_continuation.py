"""Internal durable-admission handoff; only lane workers may resume state work."""
from __future__ import annotations

from threading import Condition
from dataclasses import dataclass
from typing import Callable


class AdmissionTicket:
    """Read-only, non-cancellable receipt for a single recorder submission.

    Completion callbacks must only notify a scheduler (never execute state,
    user callbacks, or recorder operations). The recorder may resolve a ticket
    while holding its own condition; the scheduler never calls the recorder
    under its queue condition.
    """

    def __init__(self):
        self._condition = Condition()
        self._finished = False
        self._error: Exception | None = None
        self._wakeup: Callable[[], None] | None = None
        self._registered = False

    def done(self) -> bool:
        with self._condition:
            return self._finished

    def result(self, timeout: float | None = None) -> tuple[bool, int | None]:
        with self._condition:
            if not self._condition.wait_for(lambda: self._finished, timeout=timeout):
                raise TimeoutError("durable admission receipt is not terminal")
            if self._error is not None:
                raise self._error
            return True, None

    def _notify_when_done(self, notify: Callable[[], None]) -> None:
        with self._condition:
            if self._registered:
                raise RuntimeError("durable receipt already has a scheduler")
            self._registered = True
            if not self._finished:
                self._wakeup = notify
                return
        notify()

    def _resolve(self, error: Exception | None = None) -> None:
        with self._condition:
            if self._finished:
                raise RuntimeError("durable admission receipt already terminal")
            self._finished = True
            self._error = error
            wakeup, self._wakeup = self._wakeup, None
            self._condition.notify_all()
        # Clear the retained callback before invoking it. No receipt/closure
        # cycles accumulate across the high-frequency admission path.
        if wakeup is not None:
            wakeup()


@dataclass(frozen=True)
class DeferredAdmission:
    """Resume exactly once on a lane worker, after the receipt is terminal.

    A non-None fence reason suppresses live publication but still reconciles
    the durable receipt. The scheduler retains the exclusive key until resume
    and all downstream callbacks finish.
    """

    ticket: AdmissionTicket
    resume: Callable[[str | None], bool]


@dataclass(frozen=True)
class DeferredBatchAdmission:
    """One post-fsync receipt for a bounded same-key group.

    The mask distinguishes actual durable submissions from preflight declines.
    Resume every position in FIFO order, rechecking fences before each event.
    No callback or speculative state mutation is performed by the IPC owner.
    """

    ticket: AdmissionTicket
    admitted: tuple[bool, ...]
    resume_one: Callable[[int, str | None], bool]
