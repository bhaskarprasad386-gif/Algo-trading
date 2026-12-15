# Phase 5 — Volatility Pulse Pro / Model IV feed isolation

## Findings and implementation

The Model IV lane is an optional consumer of existing Angel One Shared Runner
observations. It does not create a WebSocket, submit a broker subscription or
order, change the 26 NIFTY weekly / 22 BANKNIFTY monthly roster, or authorize
native strategy alerts. NIFTY monthly remains disabled. No quote/Greek age
rejection was added.

1. The refresh producer previously acquired the analytics publication lock.
   A stalled consumer or API read could block the producer. Offer/invalidate
   now try the lock without waiting and defer the latest request or invalidation
   per stream on contention. Old publication is fenced; on consuming a deferred
   request the model baseline is conservatively reset. Existing accepted
   source watermarks survive ordinary contention. Metrics and surface comparisons
   are calculated outside the lock, and diagnostic copies are made after release.
   A busy snapshot is WAITING, never a cached actionable result.
2. The previous result poll stopped as soon as a newer source frame superseded
   the request, potentially orphaning an accepted worker job. Poll now continues
   to terminal response or the bounded 1.8s result deadline; generation checks
   still reject obsolete results. At most one worker request is submitted at
   a time and dispatch starts are spaced by at least 250ms. Each stream has a
   replaceable pending slot and one transient replaceable deferred slot.
3. The dedicated v2 Model IV service admits at most one outstanding job across
   both streams, including legacy envelopes, until a correlated terminal
   supervisor outcome. No further backlog can form if a client times out or
   restarts. Generic analytics handlers and v1-only services retain existing
   semantics. Result cache capacity remains separately bounded.
4. Admission/transport/worker-result failure opens a shared model-only circuit
   with 0.5, 1, 2, 4, 8, 16 second monotonic backoff (capped at 16 seconds).
   The latest pending frames are retained, model flip baselines cleared, and
   successful terminal results reset the circuit. API exposes circuit state,
   retry delay, contention deferrals, and transport backoff count. These
   timers govern analytics workload, never quote eligibility.
5. Dedicated service identity must differ from the API UID. The dedicated
   worker configuration rejects CPU quota exceeding half one core or memory
   above 512 MiB. The example systemd unit retains outer CPU/memory caps and
   adds Nice=10 and CPUWeight=20. Install and verify those settings independently
   on the host; changing an example does not change an installed service.
6. Telegram sends a standalone uppercase bold VOLATILITY PULSE PRO heading
   for all trade and SESSION_LIVE notices, an explicit colored directional
   dot and bold BULLISH/BEARISH on the signal line, and a neutral warning
   for unrecognized directions. Outbox, dedup, retry, rate-limit handling,
   readiness proofs, and alert authority are unchanged.

## Regression and performance evidence (offline)

- Full IV/analytics/migration regression: 903 passed, 14 skipped (13 PostgreSQL-only cases without a test DB and one real SOCK_SEQPACKET round trip blocked by the sandbox). Targeted new/updated tests: 54 passed, 1 skipped.

- Fault injection: held model lock while producer offered/invalidate/read;
  verified non-blocking completion, obsolete-result fencing and source regression
  rejection. Simulated slow worker and burst frames, failed admission/backoff,
  and successful service recovery for both streams. Spawned worker tests verify
  one-in-flight admission including duplicate/new client IDs and legacy envelope,
  correct results, and bounded cache. Both indices/directions and unknown
  direction are covered by Telegram payload tests (mock transport only).
- Synthetic scratch benchmark with 48 prebuilt contract observations over
  2,000 two-stream offers: enabled median 0.683 ms and p95 0.861 ms; disabled
  median 0.0005 ms, p95 0.0006 ms. The isolated solver loop consumed about
  4.36 ms CPU per 48-contract pass over 1,000 passes. This is not a broker
  feed, end-to-end refresh, VPS latency, or load certification measurement.
- The window for result delivery and the circuit are intentionally bounded.
  Model availability is best effort; native scanner operation takes precedence.

## Production acceptance gates

No deployment, service restart, outbound Telegram message or live broker
connection occurred during this audit. Before claiming live readiness, verify
installed service identity and cgroup-v2 CPU/memory/weight limits, actual
Shared Runner socket group count and reconnect/sequence metrics, native refresh
duration, alert delivery/outbox, and both chain results across a market session.
The existing 30s cumulative per-worker RLIMIT_CPU and restart limit are
not changed. At continuous refresh rates they can exhaust during a session;
measure host CPU utilization and worker restart/terminal metrics before choosing
a session-appropriate finite CPU-time budget. Never loosen hard cgroup limits
or install a solver in the Shared Runner as a workaround. If analytics cannot
satisfy these gates, keep Model IV disabled/config-required; native alerts
remain independent.
