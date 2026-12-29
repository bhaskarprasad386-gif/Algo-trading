"""Internal durable-admission handoff; only lane workers may resume state work."""
from __future__ import annotations

from threading import Event, Lock
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Callable

# Futures has few high-rate keys; a bounded larger same-key prefix can
# amortize one durable receipt over a backlog without another collection wait.
MAX_FUTURES_MICROBATCH_SIZE = 16
MAX_OTHER_MICROBATCH_SIZE = 8
# Only the production options backlog scheduler may request this larger
# already-queued FIFO prefix; normal/custom option batches remain capped at 8.
MAX_OPTIONS_CATCHUP_MICROBATCH_SIZE = 16

# Parent-side scheduling hint only. Never persisted, never part of event
# identity, and never a substitute for the recorder's durable receipt.
# Only a transport that can drain a same-key prefix may amortize IPC
# across the longer collection window. A single event can still be a prefix.
MICROBATCH_DISPATCH: ContextVar[bool] = ContextVar("shared_index_microbatch_dispatch", default=False)
OPTIONS_BACKLOG: ContextVar[bool] = ContextVar("shared_index_options_backlog", default=False)
OPTIONS_CATCHUP_BATCH: ContextVar[bool] = ContextVar("shared_index_options_catchup_batch", default=False)
CORE_ADMISSION_ENQUEUED_NS: ContextVar[int] = ContextVar(
    "shared_index_core_admission_enqueued_ns", default=0)


@dataclass(frozen=True)
class AdmissionWakeup:
    """Internal scheduler-only notification that can share its lane wakeup."""

    target: Callable[[tuple[Any, ...]], None]
    work: Any

    def __call__(self) -> None:
        self.target((self.work,))


def notify_admission_wakeups(wakeups: list[Callable[[], None]]) -> None:
    """Deliver an ACK group's ready work in lane batches, preserving lane FIFO.

    No state handlers are executed here. Ordinary one-shot callbacks retain
    their order and force a flush of any pending lane notifications.
    """
    grouped: dict[Callable, list[Any]] = {}
    first_error: BaseException | None = None

    def attempt(target, *args) -> None:
        nonlocal first_error
        try:
            target(*args)
        except BaseException as exc:
            # A broken scheduler must not strand unrelated lane wakeups.
            # The owner still observes the original failure after dispatch.
            if first_error is None:
                first_error = exc

    def flush() -> None:
        for target, work in grouped.items():
            attempt(target, tuple(work))
        grouped.clear()

    for wakeup in wakeups:
        if type(wakeup) is AdmissionWakeup:
            grouped.setdefault(wakeup.target, []).append(wakeup.work)
        else:
            flush()
            attempt(wakeup)
    flush()
    if first_error is not None:
        raise first_error


class AdmissionTicket:
    """Read-only, non-cancellable receipt for a single recorder submission.

    Completion callbacks must only notify a scheduler (never execute state,
    user callbacks, or recorder operations). The recorder may resolve a ticket
    while holding its own condition; the scheduler never calls the recorder
    under its queue condition.
    """

    def __init__(self):
        # Most receipts are scheduler-only continuations: allocate no
        # condition/event until a synchronous result caller actually waits.
        self._lock = Lock()
        self._waiter: Event | None = None
        self._finished = False
        self._error: Exception | None = None
        self._wakeup: Callable[[], None] | None = None
        self._registered = False

    def done(self) -> bool:
        with self._lock:
            return self._finished

    def result(self, timeout: float | None = None) -> tuple[bool, int | None]:
        with self._lock:
            if not self._finished:
                if self._waiter is None:
                    self._waiter = Event()
                waiter = self._waiter
            else:
                if self._error is not None:
                    raise self._error
                return True, None
        waiter.wait(timeout)
        with self._lock:
            if not self._finished:
                raise TimeoutError("durable admission receipt is not terminal")
            if self._error is not None:
                raise self._error
            return True, None

    def _notify_when_done(self, notify: Callable[[], None]) -> None:
        with self._lock:
            if self._registered:
                raise RuntimeError("durable receipt already has a scheduler")
            self._registered = True
            if not self._finished:
                self._wakeup = notify
                return
        notify()

    def _settle(self, error: Exception | None = None) -> Callable[[], None] | None:
        """Mark terminal under the recorder's receipt lock; return the scheduler wakeup.

        The caller owns invocation of the returned notification, exactly once.
        A registration racing settlement either obtains this callback or observes
        the terminal receipt and notifies inline, never both.
        """
        with self._lock:
            if self._finished:
                raise RuntimeError("durable admission receipt already terminal")
            self._finished = True
            self._error = error
            wakeup, self._wakeup = self._wakeup, None
            waiter, self._waiter = self._waiter, None
        if waiter is not None:
            waiter.set()
        return wakeup

    def _resolve(self, error: Exception | None = None) -> None:
        wakeup = self._settle(error)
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
