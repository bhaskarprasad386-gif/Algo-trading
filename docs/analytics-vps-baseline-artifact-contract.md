# Analytics VPS Baseline Artifact Contract

## Purpose

The offline validator `backend/scripts/validate_analytics_vps_certification.py`
compares operator-captured baseline, pressure, and recovery JSON artifacts. It
does not collect metrics, connect to the VPS, invoke systemd, or touch a live
market-data process. It deliberately never returns a production certification
or authorizes scanner integration.

## Required phase artifact

Create one JSON file per phase: `baseline`, `pressure`, and `recovery`.
Each file must contain:
- `phase`: exact phase name
- `commit_sha`, `host_id`, `kernel`, `python`, `market_session`, `captured_at`
- `duration_seconds`: at least 900
- `metrics`: all metric groups and fields in the example below

`captured_at` is the timezone-aware ISO-8601 **start** of that phase's observation window. The validator rejects timestamps without an explicit UTC offset and rejects overlapping or out-of-order baseline → pressure → recovery windows. Gaps between phases are allowed; retain the real timestamps and explain any material gap in the run notes.

The three files must describe the same commit, VPS host, kernel, Python runtime,
and market session. Compare only equivalent market-session windows with similar
feed activity; a reviewer must still assess comparability.

## Metric schema

```json
{
  "phase": "baseline",
  "commit_sha": "tested-git-sha",
  "host_id": "internal-vps-inventory-label",
  "kernel": "uname -r",
  "python": "python --version",
  "market_session": "YYYY-MM-DD/session-label",
  "captured_at": "ISO-8601-with-timezone",
  "duration_seconds": 900,
  "metrics": {
    "host": {
      "cpu_percent": 0,
      "memory_available_bytes": 0,
      "swap_in_bytes": 0,
      "disk_read_bytes": 0,
      "disk_write_bytes": 0
    },
    "feed": {
      "ticks_received": 0,
      "normalized_records_emitted": 0,
      "normalized_records_delivered": 0,
      "socket_reconnects": 0,
      "socket_states": {"3:0": "CONNECTED"}
    },
    "callback": {
      "slow_count": 0,
      "queue_depth_max": 0,
      "duration_ms": {"samples": [1.0, 2.0]}
    },
    "admission": {
      "rejected": 0,
      "latency_ms": {"samples": [1.0, 2.0]}
    },
    "scanner": {
      "desired_state": "ON",
      "runner_ready": true,
      "nifty_spot_fresh": true,
      "banknifty_spot_fresh": true,
      "option_quote_fresh": 100,
      "option_quote_total": 124
    },
    "evaluation": {
      "sample_interval_seconds": {"samples": [1.0, 1.0]},
      "interval_seconds": {"samples": [60.0, 60.0]}
    },
    "broker_iv": {"latency_ms": {"samples": [10.0, 11.0]}},
    "database": {"queue_latency_ms": {"samples": [1.0, 2.0]}},
    "notification": {"queue_latency_ms": {"samples": [1.0, 2.0]}},
    "analytics": {
      "cpu_usage_usec": 0,
      "memory_peak_bytes": 0,
      "memory_events_oom": 0,
      "jobs_accepted": 0,
      "jobs_success": 0,
      "jobs_failed": 0,
      "jobs_unknown": 0,
      "jobs_outstanding": 0
    }
  }
}
```

All sample arrays must be non-empty numeric observations. Count and byte-counter
fields (ticks, reconnects, slow callbacks, rejections, swap and disk I/O) must be
phase-local deltas, not lifetime counters read from process start or host boot.
The exception is `analytics.memory_events_oom`: capture the cumulative cgroup
OOM-event counter at each phase endpoint so the validator can compare pressure
and recovery against the baseline endpoint. Capture `analytics.cpu_usage_usec`
as the CPU-time delta accumulated within that phase, not the cgroup's lifetime
counter. Scanner quote counts are phase-end snapshots and baseline must contain
at least one fresh quote with a nonzero total. Preserve raw source artifacts
separately; do not replace raw measurements with rounded summaries.

## Approved tolerance file

The project owner must supply a separate JSON file with explicit values:
```json
{
  "max_callback_p99_regression_pct": 0,
  "min_feed_delivery_ratio": 1.0,
  "max_iv_sample_interval_regression_pct": 0,
  "max_iv_evaluation_interval_regression_pct": 0,
  "max_broker_iv_latency_p99_regression_pct": 0,
  "max_database_queue_latency_p99_regression_pct": 0,
  "max_notification_queue_latency_p99_regression_pct": 0,
  "worker_memory_limit_bytes": 536870912,
  "max_host_cpu_percent": 80,
  "min_host_memory_available_bytes": 536870912,
  "max_swap_increase_bytes_per_15m": 0,
  "max_disk_read_bytes_per_15m": 1073741824,
  "max_disk_write_bytes_per_15m": 1073741824,
  "min_feed_tick_rate_ratio": 0.8,
  "max_socket_reconnects_per_15m": 0,
  "max_callback_slow_count_per_15m": 0,
  "max_callback_queue_depth": 128,
  "max_admission_rejections_per_15m": 0,
  "max_admission_latency_p99_regression_pct": 20,
  "max_analytics_cpu_percent": 50,
  "min_option_quote_coverage_ratio": 0.9,
  "min_option_quote_fresh_count_retention_ratio": 0.9
}
```

The validator applies approved limits to both pressure and recovery for:
- Host CPU ceiling and available-memory floor.
- Swap-in increase versus baseline and disk read/write volume per 15 minutes.
- Feed tick-rate ratio versus baseline and socket reconnects per 15 minutes.
- Callback slow-count and queue-depth ceilings.
- Admission rejections per 15 minutes and admission-latency p99 regression.
- IV sampling/evaluation cadence and broker-IV/database/notification queue p99 regression.
- Analytics worker CPU percentage ceiling, memory cap, OOM delta in pressure and recovery, and terminal job accounting.
- Option quote quality ratio versus baseline and absolute fresh-option count retention versus baseline in both pressure and recovery; zero or invalid baseline coverage makes the evidence invalid. This prevents a misleading pass if both fresh and total quote counts collapse together.

Count and byte-volume fields are normalized to a 15-minute equivalent so phases
longer than 900 seconds can be compared consistently. The feed tick-rate ratio
compares per-second rates against baseline, not raw totals. Swap is gated on its
increase above the baseline rate; disk limits are approved absolute per-15-minute
volumes. The validator also requires scanner desired state ON/ENABLED in all
three phases and checks scanner readiness, spot freshness, and option quote
coverage ratio and fresh quote count retention versus baseline in pressure and
recovery. Worker CPU usage is
normalized as cgroup CPU time divided by phase wall time (100% equals one fully
occupied CPU core); the owner-approved ceiling must not exceed the configured
worker cgroup CPU quota. Memory peak and OOM deltas are checked separately in
both pressure and recovery.

All values shown above are illustrative schema examples, not recommended
production limits. Obtain written owner approval for actual values before any
pressure run. Never tune limits after viewing results to make a run pass.

## Run

```bash
python scripts/validate_analytics_vps_certification.py \
  --baseline /var/tmp/analytics-baseline.json \
  --pressure /var/tmp/analytics-pressure.json \
  --recovery /var/tmp/analytics-recovery.json \
  --approved-tolerances /var/tmp/analytics-approved-tolerances.json \
  --output /var/tmp/analytics-vps-comparison.json
```

Exit codes: `0` all implemented comparison checks pass; `1` one or more
checks fail; `2` artifacts or approved limits are invalid/incomplete.

Even exit code 0 means **OBSERVED — NOT CERTIFIED**. A reviewer must validate raw
artifacts, stop conditions, cgroup/security evidence, and operational
comparability. Integration and production approval remain separate decisions.
