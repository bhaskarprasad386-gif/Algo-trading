# Analytics Isolation — VPS Certification Template

## Certification boundary

This procedure validates whether the dedicated analytics service remains isolated
from the existing market-data and IV scanner runtime on the target VPS. It is an
operator-run, read-only observation exercise except for starting/stopping the
analytics benchmark in its dedicated service/cgroup.

Do not connect the benchmark to a broker, database, Redis, order router, Shared
Runner callback, or IV scanner execution path. Do not change scanner formulas,
quote eligibility, expiry selection, freshness rules, sampling cadence, or live
trading state. Do not move the market-data service into the analytics cgroup.

A local synthetic benchmark is not VPS certification. A VPS run is not a pass
unless the baseline and pressure phases use the same host, software revision,
market session conditions, and comparable feed activity, with raw reports saved.

## Preconditions — all required

- [ ] Confirm the deployed revision and working-tree/deployment state.
- [ ] Confirm live trading remains OFF.
- [ ] Confirm analytics service real/effective/saved/filesystem UIDs and GIDs all match the dedicated analytics UID and IPC primary GID; confirm the worker matches the same identity.
- [ ] Confirm the analytics worker cgroup is a dedicated leaf under the delegated
      analytics service cgroup.
- [ ] Confirm CPU and memory controllers are enabled and the worker leaf contains
      exactly one resident worker before the run; record its identity and limits.
- [ ] Confirm the market-data/Shared Runner service PID is not in the analytics
      manager or worker cgroup.
- [ ] Confirm analytics service has no broker, DB, Redis, or order credentials.
- [ ] Confirm a stop/rollback operator and maintenance window are available.
- [ ] Record the benchmark commit SHA, VPS kernel, CPU count, RAM, cgroup limits,
      Python version, and systemd unit revision.

If any precondition fails, do not start the pressure phase.

## Mandatory machine-verifiable isolation evidence

Each baseline, pressure, and recovery JSON artifact must include a top-level
`isolation` object. The validator fails closed if any field is absent or
contradictory. Do not replace observed values with assumed values.

Required fields:

- `expected_uid`, `expected_gid`: dedicated non-root analytics service identity.
- `service_identity`: real/effective/saved/filesystem UID and GID values.
- `worker_identity`: same eight identity values in baseline, pressure, and recovery.
- `worker_cgroup_populated`: true in all phases because the service owns one
  persistent resident worker; idle versus pressure is established by the analytics
  job counters, queue depth, outstanding-job count, and resource-usage deltas.
- `service_cgroup`, `worker_cgroup`, `market_data_cgroup`: absolute cgroup
  v2 paths; worker must be a dedicated leaf below the analytics service cgroup.
- `analytics_ingress_mode`: must be `production_connected` for production
  certification; prototype-only ingress is never eligible.
- `producer_identity`: actual producer UID/GID/PID and cgroup, configured
  allowed-client UID/cgroup, and `pid_in_configured_cgroup=true`. The actual
  producer cgroup must equal both the configured cgroup and
  `market_data_cgroup`; a root producer is acceptable only with this exact
  cgroup binding.
- `worker_cgroup_is_dedicated_leaf`, `cpu_controller_enabled`,
  `memory_controller_enabled`: observed booleans, all true.
- `worker_cgroup_child_count`: observed child-cgroup count, must be zero.
- `worker_cgroup_process_count`: observed process count; exactly one in every phase.
  A zero or multiple-process worker leaf fails closed.
- `market_data_pid_in_worker_cgroup`: observed boolean, must be false.
- `worker_cpu_quota_usec`, `worker_cpu_period_usec`,
  `worker_memory_max_bytes`: finite cgroup limits. CPU quota must not exceed
  the approved analytics CPU budget and memory.max must equal the approved
  worker memory limit.
- `has_broker_credentials`, `has_database_credentials`,
  `has_redis_credentials`, `has_order_routing_credentials`: all false.

The service UID/GID and all cgroup paths must remain stable across the three
phases. A passing comparison is still classified **OBSERVED — NOT CERTIFIED**;
a reviewer must inspect raw artifacts and approve the final decision.

Example structure (replace every value with measured evidence):

```json
{
  "isolation": {
    "expected_uid": 991,
    "expected_gid": 992,
    "service_identity": {
      "real_uid": 991, "effective_uid": 991, "saved_uid": 991, "filesystem_uid": 991,
      "real_gid": 992, "effective_gid": 992, "saved_gid": 992, "filesystem_gid": 992
    },
    "worker_identity": {
      "real_uid": 991, "effective_uid": 991, "saved_uid": 991, "filesystem_uid": 991,
      "real_gid": 992, "effective_gid": 992, "saved_gid": 992, "filesystem_gid": 992
    },
    "analytics_ingress_mode": "production_connected",
    "producer_identity": {
      "uid": 0,
      "gid": 0,
      "configured_uid": 0,
      "pid": 1234,
      "cgroup": "/system.slice/algo-trading.service",
      "configured_cgroup": "/system.slice/algo-trading.service",
      "pid_in_configured_cgroup": true
    },
    "worker_cgroup_populated": true,
    "service_cgroup": "/system.slice/algo-analytics.service",
    "analytics_ingress_mode": "production_connected",
    "producer_identity": {
      "uid": 0,
      "gid": 0,
      "configured_uid": 0,
      "pid": 1234,
      "cgroup": "/system.slice/algo-trading.service",
      "configured_cgroup": "/system.slice/algo-trading.service",
      "pid_in_configured_cgroup": true
    },
    "worker_cgroup": "/system.slice/algo-analytics.service/worker",
    "market_data_cgroup": "/system.slice/algo-trading.service",
    "worker_cgroup_is_dedicated_leaf": true,
    "worker_cgroup_child_count": 0,
    "worker_cgroup_process_count": 1,
    "cpu_controller_enabled": true,
    "memory_controller_enabled": true,
    "market_data_pid_in_worker_cgroup": false,
    "worker_cpu_quota_usec": 50000,
    "worker_cpu_period_usec": 100000,
    "worker_memory_max_bytes": 536870912,
    "has_broker_credentials": false,
    "has_database_credentials": false,
    "has_redis_credentials": false,
    "has_order_routing_credentials": false
  }
}
```

Set `worker_cgroup_populated=true`, include the measured `worker_identity`, and
record exactly one resident process in all three phases. In baseline and recovery,
prove idleness through zero outstanding jobs and drained queues, not an empty cgroup.
The example IDs, paths, and limits are illustrative only and are not evidence
about the production VPS.

## Phase A — baseline observation

Observe the normal market-data and scanner runtime without analytics pressure.
Use the existing diagnostics and logs; do not add synchronous instrumentation to
the feed callback path.

Record at least 15 minutes of stable baseline where market activity is
representative. Capture:

| Area | Required observations |
|---|---|
| Host | CPU utilization/load, available memory, swap activity, disk I/O |
| Feed | per-socket state, reconnects, ticks received, normalized records emitted/delivered |
| Callback | callback duration p50/p95/p99/max, slow callback count, callback queue depth |
| Admission | event/journal admission latency and rejection/overflow counters |
| Scanner | desired state, runner readiness, NIFTY/BANKNIFTY spot freshness, option quote coverage |
| Evaluation | IV sample/evaluation cadence and last successful evaluation timestamp |
| Analytics | service PID, worker PID, cgroup cpu.stat, memory.current, memory.events |

Save raw logs, JSON snapshots, and timestamps. Record feed message volume so the
pressure phase can be compared on a per-message basis.

## Phase B — analytics-only pressure

Run the synthetic ingress benchmark using the dedicated analytics worker cgroup.
Start with low load, then increase only within the approved CPU and memory budget.
Use the ingress runbook command and retain its JSON report.

Do not start CPU stress workers on a production VPS unless explicitly approved.
Prefer cgroup-limited worker load first. If host contention testing is approved,
use only the minimum number of synthetic stress workers needed and stop on any
market-data degradation.

Observe the same host, feed, callback, admission, scanner, evaluation, and
analytics fields as Phase A. Capture at least 15 minutes of steady pressure and
include startup, saturation, drain, worker restart, and shutdown timestamps.

## Phase C — recovery and post-pressure

- [ ] Stop benchmark submissions and allow the bounded drain period to complete.
- [ ] Confirm all accepted analytics jobs are terminal or explicitly marked unknown.
- [ ] Confirm no automatic replay of unknown-outcome jobs occurred.
- [ ] Confirm analytics worker returns to idle, remains the single process in its
      dedicated cgroup, and has zero outstanding jobs / drained queues.
- [ ] Confirm analytics service exits cleanly or returns to its intended idle state.
- [ ] Observe another 15 minutes of market-data and scanner runtime.
- [ ] Compare feed, callback, admission, scanner, and evaluation metrics to baseline.

## Required result fields

Record p50/p95/p99/max for callback and ingress latency separately. Never label
producer submit latency as callback latency. Record raw counts as well as rates.

| Metric | Baseline | Pressure | Recovery | Expected interpretation |
|---|---:|---:|---:|---|
| Host CPU / available memory | | | | Context for contention |
| Feed ticks received | | | | Compare at similar market activity |
| Normalized records emitted/delivered | | | | No unexplained delivery gap |
| Callback p50/p95/p99/max | | | | No analytics-induced regression |
| Slow callbacks / queue depth | | | | No sustained growth |
| Admission p50/p95/p99/max | | | | No new bottleneck |
| Socket reconnects / failures | | | | No pressure-correlated instability |
| IV sample cadence | | | | Existing cadence preserved |
| IV evaluation cadence | | | | Existing cadence preserved |
| Spot freshness / option coverage | | | | Existing readiness policy preserved |
| Analytics accepted/rejected | n/a | | n/a | Bounded best-effort admission |
| Analytics success/failed/unknown | n/a | | | Outcomes fully accounted |
| Worker cgroup CPU / memory peak | n/a | | n/a | Within configured resource budget |
| Worker cgroup memory.events | n/a | | n/a | No unexplained OOM events |

## Acceptance gates

A reviewer must verify all of the following before certification:

1. All preconditions passed and raw artifacts are retained.
2. Ingress benchmark packet accounting is complete.
3. Every admitted analytics job has a terminal success/failure/unknown outcome;
   no job is silently dropped or replayed after an unknown outcome.
4. Worker CPU and memory remain within the configured cgroup limits; no
   unexplained OOM or repeated restart loop occurs.
5. Shared Runner socket health, feed delivery, callback latency, event/journal
   admission, and queue depth show no analytics-correlated degradation beyond
   the project's pre-approved operational tolerances.
6. IV scanner readiness, spot/option freshness, sampling cadence, and evaluation
   cadence remain consistent with the existing policy.
7. Recovery returns the analytics worker/cgroup to the expected state and
   market-data/scanner metrics return to baseline range.

Operational tolerances for callback p99, feed delivery, scanner cadence, and
recovery time must be supplied by the project owner before the pressure phase.
Do not invent thresholds after seeing the results. If no approved tolerances
exist, report the run as **OBSERVED — NOT CERTIFIED**.

## Stop conditions

Immediately stop benchmark submissions and terminate synthetic CPU stress if any
of the following occurs:

- Shared Runner socket disconnect/reconnect loop or callback worker retirement
  anomaly appears.
- Feed delivery or event/journal admission degrades outside approved tolerance.
- Scanner readiness, spot freshness, option coverage, or evaluation cadence
  degrades relative to the baseline.
- Host memory pressure, swap thrashing, OOM event, or disk saturation appears.
- Analytics worker repeatedly crashes/restarts or fails to drain/fence jobs.
- The analytics process is found in a market-data cgroup or has unexpected
  credentials/access.

Do not respond to a failed gate by changing scanner thresholds or freshness
rules. Preserve the artifacts, stop the analytics pressure, and investigate.

## Final certification record

- Repository / PR / commit:
- VPS hostname (internal inventory label only):
- Test date and market session:
- Kernel / Python / CPU / RAM:
- Analytics service identity:
- Analytics cgroup path and configured CPU/memory limits:
- Baseline artifact locations:
- Pressure artifact locations:
- Recovery artifact locations:
- Approved operational tolerances:
- Failed or inconclusive gates:
- Reviewer:
- Decision: PASS / FAIL / OBSERVED — NOT CERTIFIED

A PASS applies only to the tested revision, VPS, cgroup configuration, and load
profile. It does not authorize connecting analytics to Shared Runner or IV Scanner;
that requires a separate reviewed integration batch.
