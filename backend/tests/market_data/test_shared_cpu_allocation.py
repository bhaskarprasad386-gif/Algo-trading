"""Aggregate CPU policy, fencing, expiry and cooperative debt regressions."""
import json
from itertools import product

import pytest

from app.core import process_cpu_budget as budgets
from app.core.shared_cpu_budget import (
    AllocationPolicy, SharedCPUClient, SharedCPUCoordinator, allocate, LEASE_NS,
)


def policy(total=5000):
    return AllocationPolicy.from_dict({
        "total_bps": total,
        "workers": {
            "replay-a": {"floor_bps": 1000, "ceiling_bps": 2500, "weight": 1},
            "replay-b": {"floor_bps": 1000, "ceiling_bps": 2500, "weight": 1},
            "api": {"floor_bps": 1000, "ceiling_bps": 2000, "weight": 1},
        },
    })


def test_allocation_invariants_and_fairness():
    configured = policy()
    for demands in product(range(4), repeat=3):
        demand = dict(zip(("replay-a", "replay-b", "api"), demands))
        for capacity in range(3000, 5001, 137):
            grants = allocate(configured, capacity, demand)
            assert sum(grants.values()) <= capacity
            for slot in configured.workers:
                assert slot.floor <= grants[slot.name] <= slot.ceiling
                if demand[slot.name] == 0:
                    assert grants[slot.name] == slot.floor
            assert sum(grants.values()) == min(capacity, sum(
                s.ceiling if demand[s.name] else s.floor for s in configured.workers))
            if demands[0] == demands[1]:
                assert abs(grants["replay-a"] - grants["replay-b"]) <= 1
    # A lagging worker receives more extra share, but never erases another floor.
    result = allocate(configured, 5000, {"replay-a": 1, "replay-b": 3, "api": 0})
    assert result == {"replay-a": 1500, "replay-b": 2500, "api": 1000}


@pytest.mark.parametrize("bad", [True, 499, 2999, 10001, 5000.0, "5000"])
def test_invalid_aggregate_total(bad):
    with pytest.raises(ValueError):
        policy(bad)


def advance(coordinator, clients, tick, demands=(1, 3, 1)):
    # Same monotonic clock; worker publications precede coordinator sample;
    # new grants are read on the next client sample.
    for client, demand in zip(clients, demands):
        client.sample(demand, now_ns=tick)
    return coordinator.publish_once(now_ns=tick)


def test_pressure_transitions_and_worker_restart(tmp_path):
    clock = 10_000_000_000
    pressure = [0.]
    configured = policy()

    def reader():
        if isinstance(pressure[0], Exception):
            raise pressure[0]
        return pressure[0]

    with SharedCPUCoordinator(tmp_path, configured, pressure_reader=reader) as coordinator, \
            SharedCPUClient(tmp_path, configured, "replay-a") as first, \
            SharedCPUClient(tmp_path, configured, "replay-b") as second, \
            SharedCPUClient(tmp_path, configured, "api") as api:
        for i in range(12):
            plan = advance(coordinator, (first, second, api), clock + i*10**9)
        assert plan["capacity_bps"] == 5000
        assert plan["grants"]["replay-b"] > plan["grants"]["replay-a"]
        assert coordinator.publish_once(now_ns=clock+11*10**9+1) == plan
        assert coordinator.samples == 12
        clock += 12*10**9
        assert second.sample(3, now_ns=clock) > .10
        prior = second.lease
        second.close()
        with SharedCPUClient(tmp_path, configured, "replay-b") as replacement:
            assert replacement.lease != prior
            assert replacement.sample(3, now_ns=clock) == .10
            pressure[0] = 20.
            plan = advance(coordinator, (first, replacement, api), clock)
            assert plan["state"] == "PRESSURED" and sum(plan["grants"].values()) == 3000
            assert replacement.sample(3, now_ns=clock) == .10
            pressure[0] = OSError("PSI unavailable")
            clock += 10**9
            plan = advance(coordinator, (first, replacement, api), clock)
            assert plan["state"] == "UNAVAILABLE" and plan["capacity_bps"] == 3000
            pressure[0] = 5.
            plan = advance(coordinator, (first, replacement, api), clock+10**9)
            assert plan["state"] == "HOLD" and plan["capacity_bps"] == 3000


def test_stale_reports_idle_and_fixed_roster(tmp_path):
    configured = policy()
    with SharedCPUCoordinator(tmp_path, configured, pressure_reader=lambda: 0.) as coordinator, \
            SharedCPUClient(tmp_path, configured, "replay-a") as first, \
            SharedCPUClient(tmp_path, configured, "replay-b") as second:
        with pytest.raises(OSError):
            SharedCPUCoordinator(tmp_path, configured)
        with pytest.raises(OSError):
            SharedCPUClient(tmp_path, configured, "replay-a")
        with pytest.raises(ValueError):
            SharedCPUClient(tmp_path, configured, "unknown")
        with pytest.raises(ValueError, match="different policy"):
            SharedCPUClient(tmp_path, policy(4900), "api")
        start = 10**10
        for i in range(12):
            plan = advance(coordinator, (first, second), start+i*10**9, (3, 1))
        now = start+12*10**9
        assert first.sample(0, now_ns=now) == .10
        # Only first remains fresh. Both slots still reserve their floor.
        first.sample(3, now_ns=now+LEASE_NS)
        plan = coordinator.publish_once(now_ns=now+LEASE_NS)
        assert plan["leases"]["replay-b"] is None
        assert plan["grants"]["replay-b"] == 1000
        assert plan["grants"]["replay-a"] == 2500
        coordinator.close()
        assert first.sample(3, now_ns=now+2*LEASE_NS) == .10
        assert first.state == "FALLBACK"


@pytest.mark.parametrize("defect", ["capacity", "grant", "foreign", "future", "missing", "duplicate", "oversize", "symlink"])
def test_bad_plan_never_grants_above_floor(tmp_path, defect):
    configured = policy()
    with SharedCPUClient(tmp_path, configured, "replay-a") as client, \
            SharedCPUCoordinator(tmp_path, configured, pressure_reader=lambda: 0.) as coordinator:
        now = 10**10
        client.sample(3, now_ns=now)
        plan = coordinator.publish_once(now_ns=now)
        path = tmp_path / "grants.json"
        if defect == "capacity":
            plan["capacity_bps"] = 5001
        elif defect == "grant":
            plan["grants"]["replay-a"] = 2500  # above recorded aggregate total
        elif defect == "foreign":
            plan["policy"] = "other"
        elif defect == "future":
            plan["sample_ns"] = now+1
        elif defect == "missing":
            del plan["leases"]["api"]
        if defect in ("capacity", "grant", "foreign", "future", "missing"):
            path.write_text(json.dumps(plan))
        elif defect == "duplicate":
            path.write_text('{"policy":1,"policy":2}')
        elif defect == "oversize":
            path.write_bytes(b"x"*20_000)
        else:
            path.unlink()
            path.symlink_to(tmp_path / "policy.json")
        assert client.sample(3, now_ns=now) == .10
        assert client.state == "FALLBACK"


def test_expired_grant_does_not_forgive_debt_or_earn_extra_credit(monkeypatch):
    clock = [10**10, 0]
    monkeypatch.setattr(budgets, "monotonic_ns", lambda: clock[0])
    monkeypatch.setattr(budgets, "process_time_ns", lambda: clock[1])

    class Client:
        limit = policy().worker("replay-a")
        valid_until_ns = clock[0]+100_000_000
        state = "HEALTHY"
        samples = failures = 0

        def sample(self, demand, *, now_ns):
            self.samples += 1
            return .25 if now_ns < self.valid_until_ns else .10

    client = Client()
    budget = budgets.ProcessCPUBudget(.25, min_fraction=.10, shared_client=client)
    budget.set_demand(3)
    budget.delay_seconds()
    assert budget.fraction == .25
    assert budget._credit_ns == 50_000_000
    # 100ms at .25, 400ms after expiry at floor .10, 400ms CPU.
    clock[0] += 500_000_000
    clock[1] += 400_000_000
    assert budget.delay_seconds() == .1
    assert budget.fraction == .10
    assert budget.snapshot()["cpu_debt_ns"] == 285_000_000
    assert client.samples == 1
    with pytest.raises(ValueError):
        budgets.ProcessCPUBudget(.20, min_fraction=.10, shared_client=client)


def _hold_worker_slot(directory, conn, configured):
    with SharedCPUClient(directory, configured, "replay-a") as owner:
        conn.send(owner.lease)
        while True:
            now = conn.recv()
            conn.send(owner.sample(3, now_ns=now))


def test_spawned_worker_crash_releases_slot_without_inheriting_grant(tmp_path):
    import multiprocessing as mp

    ctx = mp.get_context("spawn")
    parent, child = ctx.Pipe()
    configured = policy()
    process = ctx.Process(target=_hold_worker_slot, args=(tmp_path, child, configured))
    process.start()
    child.close()
    try:
        assert parent.poll(10)
        old_lease = parent.recv()
        with SharedCPUCoordinator(tmp_path, configured, pressure_reader=lambda: 0.) as coordinator:
            with pytest.raises(OSError):
                SharedCPUClient(tmp_path, configured, "replay-a")
            now = 10**10
            for i in range(12):
                tick = now+i*10**9
                parent.send(tick)
                assert parent.poll(5)
                parent.recv()
                coordinator.publish_once(now_ns=tick)
            parent.send(now+12*10**9)
            assert parent.poll(5)
            assert parent.recv() == .25
            # Only this synthetic child dies. Its OS lease is released.
            process.terminate()
            process.join(5)
            assert not process.is_alive()
            with SharedCPUClient(tmp_path, configured, "replay-a") as replacement:
                assert replacement.lease != old_lease
                assert replacement.sample(3, now_ns=now+12*10**9) == .10
                plan = coordinator.publish_once(now_ns=now+12*10**9)
                assert plan["leases"]["replay-a"] == replacement.lease
                assert replacement.sample(3, now_ns=now+12*10**9+1) == .25
                coordinator.close()
                assert replacement.sample(3, now_ns=now+12*10**9+LEASE_NS) == .10
    finally:
        parent.close()
        if process.is_alive():
            process.kill()
            process.join(5)
        process.close()
