"""Opt-in cooperative CPU allocation for isolated background processes.

A fixed, explicitly configured roster owns one floor/ceiling per worker.
Only a background coordinator publishes grants; it never calls the feed,
opens the journal or changes OS quotas. All values are basis points of ONE
CPU core. A grant is a short-lived hint, not a hard cgroup reservation.
"""
from __future__ import annotations

from dataclasses import dataclass
import fcntl
import hashlib
import json
from math import isfinite
import os
from pathlib import Path
import re
import stat
from tempfile import NamedTemporaryFile
from time import monotonic_ns
from uuid import uuid4

SAMPLE_NS = 1_000_000_000
LEASE_NS = 3 * SAMPLE_NS
MAX_BYTES = 16_384
NAME = re.compile(r"[a-z0-9][a-z0-9_-]{0,31}\Z")
LEASE = re.compile(r"[0-9a-f]{32}\Z")


def _integer(value, low, high):
    if type(value) is not int or not low <= value <= high:
        raise ValueError("invalid shared CPU allocation integer")
    return value


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate CPU allocation field")
        result[key] = value
    return result


def _read(path: Path):
    # No arbitrary-size allocation, FIFO blocking or symlink traversal for
    # individual mailbox files. The directory itself is trusted provisioning.
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as source:
        if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
            raise ValueError("CPU allocation mailbox must be a regular file")
        raw = source.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES:
        raise ValueError("CPU allocation mailbox exceeds bound")
    return json.loads(raw, object_pairs_hook=_unique_pairs)


def _write(path: Path, value):
    raw = json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False).encode()
    if len(raw) > MAX_BYTES:
        raise ValueError("CPU allocation mailbox exceeds bound")
    temporary = None
    try:
        with NamedTemporaryFile(dir=path.parent, prefix=".cpu-", delete=False) as stream:
            temporary = stream.name
            stream.write(raw)
        # Short-lived local hints need atomic visibility, not durable fsync.
        os.replace(temporary, path)
        temporary = None
    finally:
        if temporary is not None:
            os.unlink(temporary)


def _lock(path: Path):
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError("CPU allocation lock must be a regular file")
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return fd
    except BaseException:
        os.close(fd)
        raise


@dataclass(frozen=True)
class WorkerLimit:
    name: str
    floor: int
    ceiling: int
    weight: int


@dataclass(frozen=True)
class AllocationPolicy:
    total: int
    workers: tuple[WorkerLimit, ...]

    @classmethod
    def load(cls, path):
        return cls.from_dict(_read(Path(path)))

    @classmethod
    def from_dict(cls, source):
        if not isinstance(source, dict) or set(source) != {"total_bps", "workers"}:
            raise ValueError("exact CPU allocation policy fields required")
        total = _integer(source["total_bps"], 500, 10_000)
        roster = source["workers"]
        if not isinstance(roster, dict) or not 1 <= len(roster) <= 16:
            raise ValueError("CPU allocation roster requires 1..16 workers")
        workers = []
        if any(not isinstance(name, str) for name in roster):
            raise ValueError("invalid CPU allocation worker name")
        for name, value in sorted(roster.items()):
            if not isinstance(name, str) or NAME.fullmatch(name) is None:
                raise ValueError("invalid CPU allocation worker name")
            if not isinstance(value, dict) or set(value) != {"floor_bps", "ceiling_bps", "weight"}:
                raise ValueError("exact worker limit fields required")
            floor = _integer(value["floor_bps"], 500, total)
            workers.append(WorkerLimit(name, floor,
                                       _integer(value["ceiling_bps"], floor, total),
                                       _integer(value["weight"], 1, 16)))
        if sum(w.floor for w in workers) > total:
            raise ValueError("worker floors exceed aggregate CPU budget")
        return cls(total, tuple(workers))

    @property
    def floors(self):
        return sum(w.floor for w in self.workers)

    @property
    def identity(self):
        # Explicit config identity prevents a reader silently mixing rosters.
        return hashlib.sha256(json.dumps([self.total, [
            [w.name, w.floor, w.ceiling, w.weight] for w in self.workers]
        ], separators=(",", ":")).encode()).hexdigest()

    def worker(self, name):
        for worker in self.workers:
            if worker.name == name:
                return worker
        raise ValueError("unenrolled CPU allocation worker")


def allocate(policy: AllocationPolicy, total: int, demand: dict[str, int]) -> dict[str, int]:
    """Deterministic weighted water filling, always reserving every floor.

    Only workers requesting work share the remaining budget. Demand is a
    bounded bucket, not a raw sequence-distance estimate of event count.
    Saturated workers relinquish unused share to other demanding workers.
    """
    total = _integer(total, policy.floors, policy.total)
    if set(demand) - {w.name for w in policy.workers}:
        raise ValueError("unknown worker demand")
    grants = {w.name: w.floor for w in policy.workers}
    scores = {w.name: w.weight * _integer(demand.get(w.name, 0), 0, 3)
              for w in policy.workers}
    remaining = total - policy.floors
    while remaining:
        active = [w for w in policy.workers if scores[w.name] and grants[w.name] < w.ceiling]
        if not active:
            break
        score = sum(scores[w.name] for w in active)
        # Integer basis points; distribute rounding remainder deterministically.
        shares = [(w, min(w.ceiling - grants[w.name],
                           remaining * scores[w.name] // score)) for w in active]
        assigned = sum(amount for _, amount in shares)
        if not assigned:
            for w in sorted(active, key=lambda w: (-scores[w.name], w.name))[:remaining]:
                grants[w.name] += 1
                remaining -= 1
        else:
            for w, amount in shares:
                grants[w.name] += amount
            remaining -= assigned
    return grants


def _validate_directory(directory):
    directory = Path(directory)
    if not directory.is_absolute() or not directory.is_dir():
        raise ValueError("existing absolute CPU allocation mailbox directory required")
    return directory


def _bind_policy(directory: Path, policy: AllocationPolicy):
    # Prevent accidental mix of different rosters/floors across restarts.
    # A policy change requires a fresh, provisioned mailbox after retirement.
    fd = _lock(directory / "policy.lock")
    try:
        path = directory / "policy.json"
        expected = {"policy": policy.identity}
        try:
            existing = _read(path)
        except FileNotFoundError:
            _write(path, expected)
        else:
            if existing != expected:
                raise ValueError("CPU allocation directory bound to a different policy")
    finally:
        os.close(fd)


def _fresh(stamp, now):
    return type(stamp) is int and 0 <= now-stamp < LEASE_NS


def _valid_lease(value):
    return isinstance(value, str) and LEASE.fullmatch(value) is not None


class SharedCPUCoordinator:
    """Single writer, fixed roster, bounded pressure sampling and recovery."""

    def __init__(self, directory, policy: AllocationPolicy, *, pressure_reader=None):
        from .process_cpu_budget import read_linux_cpu_pressure
        self.directory = _validate_directory(directory)
        self.policy = policy
        _bind_policy(self.directory, policy)
        self.pressure_reader = pressure_reader if pressure_reader is not None else read_linux_cpu_pressure
        self._fd = _lock(self.directory / "coordinator.lock")
        self._next_ns = 0
        self._capacity = policy.floors
        self._healthy = 0
        self._last = None
        self.samples = self.failures = 0

    def close(self):
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def publish_once(self, *, now_ns=None):
        if self._fd is None:
            raise RuntimeError("CPU coordinator is closed")
        now = monotonic_ns() if now_ns is None else now_ns
        if now < self._next_ns:
            return self._last
        self._next_ns = now + SAMPLE_NS
        self.samples += 1
        try:
            pressure = self.pressure_reader()
            if type(pressure) not in (int, float) or not isfinite(pressure) or not 0 <= pressure <= 100:
                raise ValueError("invalid host CPU pressure")
        except (OSError, ValueError, UnicodeError):
            pressure = None
            self.failures += 1
        if pressure is None or pressure >= 10:
            self._capacity = self.policy.floors
            self._healthy = 0
            state = "UNAVAILABLE" if pressure is None else "PRESSURED"
        elif pressure <= 2:
            self._healthy += 1
            if self._healthy >= 3:
                self._healthy = 0
                step = max(1, (self.policy.total - self.policy.floors + 3) // 4)
                self._capacity = min(self.policy.total, self._capacity + step)
            state = "HEALTHY"
        else:
            self._healthy = 0
            state = "HOLD"
        demand, leases = {}, {}
        for worker in self.policy.workers:
            try:
                row = _read(self.directory / ("worker-" + worker.name + ".demand.json"))
                if (not isinstance(row, dict) or set(row) != {"policy", "lease", "sample_ns", "demand"}
                        or row["policy"] != self.policy.identity
                        or not _valid_lease(row["lease"]) or not _fresh(row["sample_ns"], now)):
                    raise ValueError("invalid worker demand lease")
                demand[worker.name] = _integer(row["demand"], 0, 3)
                leases[worker.name] = row["lease"]
            except (OSError, ValueError, UnicodeError, RecursionError):
                demand[worker.name], leases[worker.name] = 0, None
        grants = allocate(self.policy, self._capacity, demand)
        plan = {"policy": self.policy.identity, "sample_ns": now, "state": state,
                "capacity_bps": self._capacity, "grants": grants, "leases": leases}
        _write(self.directory / "grants.json", plan)
        self._last = plan
        return plan


class SharedCPUClient:
    """One exclusive worker slot; publish demand and sample bounded grants.

    Missing, stale, foreign or malformed plans can only return its floor.
    A restarted worker uses a new lease, and cannot inherit old extra grants.
    """

    def __init__(self, directory, policy: AllocationPolicy, name: str):
        self.directory = _validate_directory(directory)
        self.policy = policy
        self.limit = policy.worker(name)
        _bind_policy(self.directory, policy)
        self.lease = uuid4().hex
        self._fd = _lock(self.directory / ("worker-" + name + ".lock"))
        self.state = "STARTING"
        self.valid_until_ns = 0
        self.samples = self.failures = 0

    def close(self):
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def sample(self, demand: int, *, now_ns=None) -> float:
        if self._fd is None:
            raise RuntimeError("CPU allocation worker is closed")
        demand = _integer(demand, 0, 3)
        now = monotonic_ns() if now_ns is None else now_ns
        self.samples += 1
        try:
            _write(self.directory / ("worker-" + self.limit.name + ".demand.json"),
                   {"policy": self.policy.identity, "lease": self.lease,
                    "sample_ns": now, "demand": demand})
            plan = _read(self.directory / "grants.json")
            # Use the supplied deterministic sample clock. Production may
            # conservatively reject a plan concurrently published after it.
            if (not isinstance(plan, dict)
                    or set(plan) != {"policy", "sample_ns", "state", "capacity_bps", "grants", "leases"}
                    or plan["policy"] != self.policy.identity
                    or not _fresh(plan["sample_ns"], now)
                    or plan["state"] not in ("HEALTHY", "HOLD", "PRESSURED", "UNAVAILABLE")):
                raise ValueError("invalid CPU allocation plan")
            capacity = _integer(plan["capacity_bps"], self.policy.floors, self.policy.total)
            grants, leases = plan["grants"], plan["leases"]
            names = {w.name for w in self.policy.workers}
            if not isinstance(grants, dict) or not isinstance(leases, dict) or set(grants) != names or set(leases) != names:
                raise ValueError("invalid CPU allocation roster")
            for w in self.policy.workers:
                _integer(grants[w.name], w.floor, w.ceiling)
                if leases[w.name] is None:
                    if grants[w.name] != w.floor:
                        raise ValueError("unleased grant must be floor")
                elif not _valid_lease(leases[w.name]):
                    raise ValueError("invalid CPU allocation lease")
            if sum(grants.values()) > capacity or (
                    plan["state"] in ("PRESSURED", "UNAVAILABLE") and capacity != self.policy.floors):
                raise ValueError("aggregate CPU allocation exceeds cap")
            if leases[self.limit.name] != self.lease:
                raise ValueError("CPU allocation lease mismatch")
            self.state = plan["state"]
            self.valid_until_ns = plan["sample_ns"] + LEASE_NS
            # Idle work immediately relinquishes its extra allocation locally.
            grant = grants[self.limit.name] if demand else self.limit.floor
            return grant / 10_000
        except (OSError, ValueError, UnicodeError, RecursionError):
            self.failures += 1
            self.state = "FALLBACK"
            self.valid_until_ns = 0
            return self.limit.floor / 10_000
