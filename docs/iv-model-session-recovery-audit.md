# Phase 6 — Volatility Pulse Pro: full-session Model IV recovery and alert continuity

## Frozen scope

Angel One only; Shared Runner remains the sole owner of three market-data
WebSocket groups. NIFTY weekly (26 options) and BANKNIFTY monthly (22 options)
only. NIFTY monthly disabled. No quote-age rejection, broker subscription,
strategy threshold change, order enablement, or Model IV authorization of
native alerts. Changes are restricted to optional model analytics and its
operational presentation, plus notification scheduling.

## Root causes and fixes

1. **Alive but blocked worker:** The Phase 5 single-in-flight cap prevented
   backlog but could remain occupied indefinitely if an alive worker slept,
   deadlocked, or stopped producing results. Dedicated live Model IV now has
   an accepted-work wall deadline (default 5 seconds, configurable 3–10).
   The supervisor fences admission before TERM/KILL, proves reaping before
   replacing the process, delivers terminal UNKNOWN for unresolved accepted
   work, and consumes the existing bounded restart budget. An unreapable
   process stays quarantined; neither direct start nor another submission
   can bypass ownership. No job is replayed. Restart attempts, including
   failed startup attempts, honor their backoff.
2. **Partial result read on process death:** the dedicated watchdog path
   uses a spawned-worker AF_UNIX SOCK_SEQPACKET pair for result delivery.
   The parent closes its duplicate sender, the receiver is nonblocking,
   and each complete packet is bounded to 64 KiB. A dead peer or missing
   packet cannot block the service receiver on a partial body. Generic
   analytics still use their existing multiprocessing result queue. The
   ordinary external v2 protocol and peer authorization are unchanged;
   this local socketpair is not a broker WebSocket.
3. **Finite session CPU budget:** RLIMIT_CPU is cumulative, not a per-job
   budget. Dedicated Model IV defaults to 900 seconds (15 minutes CPU over
   the process lifetime, not a continuously running core), with a maximum
   configured 1800 seconds. Generic analytics default remains 30 seconds.
   Explicit pre-existing settings are respected; values below 300s warn.
   CPU bandwidth is still capped at 0.5 core and memory at 512 MiB. The
   dedicated job queue is one slot, result cache at most 16, and messages
   and payloads at most 64 KiB. No systemd/cgroup caps were raised.
4. **Comparison revision identity:** the prior dedup fingerprint omitted
   native IV value/clock and pricing assumptions. Matched native revisions
   now refresh comparison even with unchanged quotes. Only BROKER_NATIVE
   exact quote identities qualify, newest matched IV clock wins, and
   equal-clock conflicting native samples are omitted. Pricing identity
   excludes native comparison revisions so they cannot synthesize a flip.
   An ATM transition or incomplete centered chain clears the previous
   flip baseline immediately, even if the intermediate calculation is
   superseded. Deferred same-roster frames retain the highest observed
   source clocks, reject sequence regressions and coalesce duplicate
   current frames without unnecessary recomputation.
5. **Notification continuity:** An always-nonempty trade outbox could starve
   the two once-per-session LIVE notices. Trade messages get five dispatch
   turns before a readiness turn; when no notice is ready, trades continue.
   Only one dispatch per scheduler cycle; both paths honor the shared
   provider rate-limit pause. A readiness message describes native scanner
   readiness, never claims Model IV LIVE on a backoff/unavailable service.
   Existing upper-case header and colored direction indicators retained.

## Offline evidence

- Real spawned child paused with SIGSTOP after startup: watchdog escalated
  TERM/KILL, old handle confirmed dead, service retained a correlated
  FAILED result and released its single admitted slot, and a fresh worker
  generated a valid 26-contract Model IV result. Separate delayed handler
  and unreapable-child fault tests verify bounded restart/fencing, rejection
  of overlapping work, and unknown accounting. Packet tests verify idle,
  dead sender, exact 64 KiB and oversized packet handling.
- Source comparison revisions, conflicting native samples, A->B->A ATM
  transition, contention sequence regression and duplicate frame tests.
- Notification sustained backlog simulation: five trade turns then one
  notice for each stream, no double dispatch; shared pause checked.
- Full combined IV, analytics supervisor and migration regression: 960 passed,
  14 skipped (13 PostgreSQL-dependent cases without local test DB and one
  local filesystem-path Unix ingress limitation).
- Targeted suite: 111 passed, 1 skipped (filesystem-path AF_UNIX ingress
  unavailable in the local sandbox; real local socketpair and spawned worker
  recovery passed).

## Deployment and acceptance

No production deployment, restart, outbound Telegram request or broker login
was made. Prior 48-contract synthetic solver measurement was approximately
4.36ms CPU per combined pass; once per second over the 6.25-hour regular
session estimates about 98 CPU seconds before host overhead. This motivates
a finite 900s default, not a production throughput or uptime guarantee.
Existing installed environment files may still explicitly set 30 seconds;
review the dedicated service configuration before activating Model IV.
Inspect actual installed cgroup caps, watchdog/restart counts, circuit
backoffs, native refresh durations, Shared Runner reconnects and both
chain results during market hours. Production certification requires that
evidence plus actual Telegram delivery; do not infer it from local tests.
