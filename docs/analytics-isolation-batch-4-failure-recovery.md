# Analytics Isolation Batch 4 — Failure and Recovery Gates

## Scope

Batch 4 hardens only the opt-in analytics sidecar. It does not connect the
synthetic worker to Shared Runner, IV Scanner, broker APIs, Redis, or databases.
No production service, cgroup, market feed, or trading state is changed by the
test suite.

## Failure matrix

| Scenario | Expected behavior | Evidence |
|---|---|---|
| Application queue full | Reject best-effort analytics admission; do not grow a second application queue | `test_unix_service_saturation_is_bounded_and_rejects_excess_jobs` |
| Worker exits with accepted work outstanding | Fence each unresolved job as `outcome=unknown`; never replay it | `test_unix_service_recovers_worker_crash_and_surfaces_unknown_outcome` |
| Graceful shutdown exceeds budget | Terminate isolated worker within bounded allowance; classify unfinished work as unknown | `test_service_shutdown_counts_interrupted_job_as_unknown_not_success` |
| Worker restart fails during cgroup placement | Keep Unix ingress loop alive in reject-only mode; count the recovery error; do not exceed restart budget | `test_worker_restart_failure_is_contained_and_ingress_stays_reject_only` |
| Restart budget exhausted | Do not silently start an unbounded restart loop | Supervisor restart-budget tests |

## Recovery failure semantics

A failed worker restart is contained by the analytics service loop. The service
continues to accept and classify IPC packets, but the supervisor remains
unavailable and rejects new work. The failed restart attempt is counted in
`recovery_errors`; the supervisor's configured restart budget remains the
authority for retry limits. This behavior protects service observability and
prevents an exception in the isolated worker lifecycle from terminating the
ingress loop.

Unknown outcomes are not success, are not retried, and are not automatically
reconciled. A caller must treat them as indeterminate and use an idempotent,
independent reconciliation process if the analytics domain later requires one.

## Verification boundary

These tests are deterministic failure-injection tests against a local synthetic
AF_UNIX service. They do not establish production latency isolation. The
following still require operator-captured, same-host/same-revision VPS evidence:

- Baseline, pressure, and recovery observations with at least 15 minutes per phase.
- Shared Runner callback p50/p95/p99 and slow-callback counts.
- Feed emitted/delivered accounting and socket health.
- IV Scanner readiness, NIFTY/BANKNIFTY spot freshness, option quote coverage,
  sample cadence, and evaluation cadence.
- Analytics worker CPU, memory, OOM, accepted, terminal, unknown, and outstanding
  job accounting.
- Explicit owner-approved tolerances and independent review of the resulting
  comparison report.

The offline validator must continue to emit
`production_latency_certified=false`, even when all observed comparisons pass.
No result from this batch authorizes enabling the analytics sidecar in the
production market-data path or changing scanner behavior.
