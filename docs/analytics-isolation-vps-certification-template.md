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
- [ ] Confirm CPU and memory controllers are enabled and the worker leaf is empty
      before the run.
- [ ] Confirm the market-data/Shared Runner PID remains in its own systemd cgroup,
      separate from analytics manager and worker cgroups.
- [ ] Confirm analytics ingress requires the producer UID and the exact unified
      cgroup path of `algo-trading.service`; UID 0 alone is never sufficient. Require
      Linux 6.5+ `SO_PEERPIDFD` support so PID reuse cannot bypass the check.
- [ ] Confirm `ProtectProc=default` is used only to read peer `/proc/PID/cgroup`
      metadata; the analytics service has no ptrace capability or broker/network access.
- [ ] Confirm analytics service has no broker, DB, Redis, or order credentials.
- [ ] Confirm a stop/rollback operator and maintenance window are available.
- [ ] Record the benchmark commit SHA, VPS kernel, CPU count, RAM, cgroup limits,
      Python version, and systemd unit revision.

If any precondition fails, do not start the pressure phase. The producer-cgroup
check must fail closed when `/proc` metadata is unavailable or the peer PID is
outside the exact configured cgroup.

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
- [ ] Confirm analytics worker exits and the dedicated cgroup becomes empty.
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
