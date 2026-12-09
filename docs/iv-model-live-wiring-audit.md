# IV Scanner — independent live Model IV wiring

This extends the native-IV integrity audit without changing the selected
market-data universe, broker subscription ownership, native primary entry
rules, Telegram destinations, or order authority. Model IV is now an
independent live **analytical** signal lane, not a fallback or an execution
signal. The implementation is not a certification that a production host is
running a correctly isolated analytics service.

## Data path and bounded failure behavior

1. On the existing runtime refresh, read the exact shared option roster and
   spot record. No new WebSocket, REST calls, polling of broker data, or
   database writes. Require full identity-validated option quote coverage
   (NIFTY weekly 26, BANKNIFTY monthly 22). NIFTY monthly stays disabled.
2. Build a compact frame with immutable contract identities, actual quote
   and spot source clocks, ATM and expiry. No quote-age eligibility cutoff.
   Reject future or regressing source clocks, foreign/duplicate identities,
   and off-center rosters. Use only positive, non-crossed bid/ask midpoint
   with spread no greater than 8%; no last-trade substitution.
3. Send only the latest pending frame per stream over opt-in v2 Linux
   AF_UNIX/SOCK_SEQPACKET IPC from an off-refresh thread. One active job,
   bounded admission and result polling (1.8s job budget, 0.2s read timeout),
   bounded service result retention (up to 16 results). Legacy v1 one-way
   submissions remain unchanged. Queue pressure, unavailable worker, bad
   output or deadlines affect only Model IV, independently of native logic.
4. The spawned isolated worker uses the existing no-arbitrage Black–Scholes
   European solver, continuous rate/yield assumptions (existing scanner
   configuration: 6.5% and 0%), ACT/365F to expiry at 15:30 IST, premium in
   index points. Time to expiry is computed from max(option source clock,
   spot source clock), not from the refresh clock. Validate solver schema,
   engine, unit, exact result count, job ID, contract ID, quote source
   timestamp, iteration bounds, and price repricing tolerance before
   publishing annualized volatility in percentage points.
5. Model Skew uses ATM plus paired OTM offsets 1 and 2, requiring actual
   ATM CE/PE and at least two usable pairs. Model Flip uses actual ATM
   CE-minus-PE IV, crossing the threshold under the existing configured
   flip convention. Roster/ATM generation changes, invalid coverage and
   worker errors reset the previous baseline. Old in-flight results do not
   publish across roster/ATM handover. Identical input frames are deduped.
6. Broker comparison uses captured native IV only for matching contract
   identity and exact option quote source timestamp, with native provenance
   validation. Direction agreement uses the **same subset of matched pairs**
   on both surfaces; model and broker observations are correlated, not
   independent confirmations. The panel distinguishes full model skew from
   common-pair comparison, counts, contract validity, premium and timestamps.
   No Model IV output overwrites broker IV, native historical samples or
   primary alerts. Model analytics cannot authorize alerts or orders.

Additional native hardening: no future capture timestamp tolerance; missing
actual ATM CE or PE IV cannot produce skew solely from neighboring pairs.

## Activation and operational gate

Requested by default by the new application configuration; without a
dedicated positive numeric server UID the lane reports CONFIG_REQUIRED,
does not connect, and has no local fallback. To disable explicitly:
`IV_MODEL_IV_ENABLED=false`.

On a certified Linux production host, configure the dedicated analytics
service using `deploy/systemd/algo-analytics.env.example` and the existing
systemd unit. In its separate, non-secret environment set:

- `ANALYTICS_HANDLER=app.analytics.model_iv_worker:run_model_iv`
- `ANALYTICS_RESULT_DELIVERY_ENABLED=true`
- `ANALYTICS_ALLOWED_CLIENT_UID` to the API/runner's actual UID and
  `ANALYTICS_ALLOWED_CLIENT_CGROUP` to its exact unified cgroup path.
- Require worker cgroup delegation and a distinct, non-root service identity.
  Result delivery rejects an environment without these requirements.
- Preserve CPU/memory quotas and socket access restrictions. The CPU-time
  limit is cumulative per worker: certify an appropriate full-session budget
  and recovery limit; the generic 30s prototype default is not a live-session
  capacity claim. The analytics environment must contain no broker credentials,
  DB secrets or API tokens.

In the API environment set `IV_MODEL_IV_ENABLED=true`,
`IV_MODEL_IV_SERVER_UID` to that dedicated analytics service's actual
numeric UID and `IV_MODEL_IV_SOCKET_PATH=/run/algo-analytics/ingress.sock`
(or the matching normalized absolute path). Client verifies server UID;
server verifies client UID and exact cgroup using Linux SO_PEERPIDFD
(Linux 6.5+). Start/restart only through the existing approved deployment
and after-session procedures, not during active market hours.

Acceptance requires actual host cgroup, UID, socket permissions, full
session CPU/recovery budget, valid end-to-end live snapshots, isolation and
latency evidence. The repository's deterministic, spawned-worker and
transport tests are necessary but do not substitute for these production
checks. No deployment, restart or production credentials are part of this
implementation.
