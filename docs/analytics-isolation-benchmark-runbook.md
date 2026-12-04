# Analytics Isolation Benchmark Runbook

## Purpose and safety boundary

`backend/scripts/benchmark_analytics_isolation.py` measures the isolated process
supervisor's admission latency, worker execution latency, throughput, rejections,
terminal outcomes, sampled worker RSS, and child CPU time.

**It is not an end-to-end market-data benchmark.** It does not measure the AF_UNIX
service ingress, Shared Runner callbacks, broker WebSocket delivery, IV sampling,
scanner evaluation, or scanner continuity. A passing report must never be used
as production latency certification.

The benchmark uses a deterministic CPU-only handler. It does not connect to a
broker, database, Redis, scanner, order router, or live trading path.

## Local / non-production smoke run

From the backend directory and the project's virtual environment:

```bash
python scripts/benchmark_analytics_isolation.py \
  --duration 30 \
  --rate 10 \
  --iterations 10000 \
  --output /tmp/analytics-isolation-smoke.json
```

This run validates the process supervisor and emits a JSON report. Without a
cgroup path it does not validate cgroup CPU/memory enforcement.

For an intentional saturation test, use a bounded queue and burst submissions:

```bash
python scripts/benchmark_analytics_isolation.py \
  --duration 10 \
  --rate 0 \
  --iterations 100000 \
  --queue-capacity 32 \
  --result-capacity 32 \
  --drain-timeout 60 \
  --output /tmp/analytics-isolation-saturation.json
```

Queue rejections during this saturation profile are expected evidence of bounded
admission, not a pass/fail defect by themselves. Review accepted, rejected,
completed, failed/unknown, and unresolved counts together.

## cgroup-enforced run

Run only in a dedicated, approved analytics cgroup with CPU and memory controllers
already delegated and enabled. The worker leaf must be empty and dedicated to this
benchmark. Do not point it at the market-data service cgroup or a shared cgroup.

```bash
python scripts/benchmark_analytics_isolation.py \
  --duration 60 \
  --rate 10 \
  --iterations 50000 \
  --cgroup-path /sys/fs/cgroup/<dedicated-analytics-parent>/worker \
  --require-cgroup \
  --cpu-quota-us 50000 \
  --cpu-period-us 100000 \
  --memory-limit-mib 512 \
  --output /var/tmp/analytics-isolation-cgroup.json
```

Replace the illustrative cgroup path only after the host delegation layout has
been independently inspected. Do not create or modify cgroups manually as part
of an unreviewed production run.

## Report interpretation

- `admission_latency_ms`: time spent in the producer-side supervisor submit call.
- `worker_execution_latency_ms`: child handler duration, not feed-to-scanner latency.
- `worker_rss_kib_sampled`: one RSS sample; not peak RSS.
- `worker_child_cpu_seconds`: child CPU usage accumulated during the run.
- `rejected`: best-effort work rejected by bounded admission.
- `failed_or_unknown`: worker errors and fenced uncertain outcomes.
- `unresolved`: accepted jobs without a terminal result at report time.

The report always sets `production_latency_certified=false`. A production
certification additionally requires a separate baseline/stress run that records
Shared Runner callback, local consumer queue, journal admission, IV sampler,
60-second evaluator, broker-IV, database/notification, host CPU/RSS/disk and
scanner continuity metrics before and during analytics pressure.


## AF_UNIX ingress saturation regression

The service regression suite includes a real local AF_UNIX/SOCK_SEQPACKET client,
service, bounded supervisor queue, and deliberately slow synthetic worker. The
saturation case records producer-side UnixAnalyticsClient.submit() latency while
the worker and its one waiting slot are pressured. It asserts a generous local
p99 ceiling of 50 ms and max ceiling of 100 ms, while also verifying bounded
admission and explicit rejection.

Run it with:

```bash
pytest -q tests/market_data/test_analytics_service.py -k saturation
```

This is a deterministic regression guard for the local ingress path only. It is
not evidence of target-VPS Shared Runner callback latency, CPU isolation under
host contention, or IV Scanner continuity. Those gates require the actual VPS
runtime and correlated before/during measurements; do not infer them from this
test.


The service snapshot also reports `results_unknown` separately from aggregate
`results_failed`. Shutdown/crash fencing increments this counter for admitted jobs
whose terminal result cannot be proven. A graceful shutdown test asserts such work
is never reported as successful and that the service exits within its bounded
worker-reap allowance.
