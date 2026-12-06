# Early Impulse read-only hub integration (PR #844)

The integration candidate is based on the current main tree, retaining its
durable admission, partitioned event transport, consumer hub, journal, analytics
isolation, socket topology and existing IV runtime. It does not restore the
older Shared Runner publish-hook implementation or its drop-oldest queue
semantics. The legacy adapter remains for prior API/regression compatibility;
ASGI lifespan now configures only the hub adapter.

## Data and lifecycle contract

- Operator config selects exactly one active canonical spot, its current
  future and the other index. Start registers one independent bounded hub
  consumer; OFF unregisters only that named consumer. No new broker connection,
  physical subscription, instrument-master refresh or order path is permitted.
- Spot/future/cross frames and exact NIFTY weekly / BANKNIFTY monthly ATM
  contract fingerprints are derived from the existing atomic universe view.
  Missing/ambiguous options contribute no corroboration, not invented data.
- A rollover or rebind advances local generation, clears history/cumulative
  baselines and installs a monotonic receive-time floor. Queued old observations
  and tokens reused for different contracts cannot seed the replacement frame.
- Owner generation is checked at ingress with a minimal snapshot. Feature
  evaluation runs outside the owner lock. Final candidate admission rechecks
  exact universe and epoch under a short owner guard and only commits the still
  current result. The owner readiness contract is unchanged.
- A failed/overflowed hub queue or owner restart fences the result; recovery
  retires the old lane before registering a fresh lane. No stale backlog is
  replayed into the live strategy. Recovery requires retained operator ON intent.
- The supervisor reconciles independently from the feed, and shutdown cancels
  and joins the supervisor before stopping the local consumer.
- Canonical expiry family travels through the normalizer and historical replay;
  main's provider sequence, session identity and receive wall clock are retained.
- Existing score weights, scanner-only status and disabled order routing remain.

## Acceptance caveats

The original PR branch and main diverged substantially. This integration uses
main instead of PR versions of shared local-feed machinery, tests, dependencies,
workflow settings and general resilience documentation. Scanner-specific tests
are retained and new hub integration tests cover peer isolation, rollover with
token reuse, owner generation and OFF races, queue failure and registration
rollback. Actual market-hours verification and calibrated recorded-market replay remain
separate acceptance conditions. The elapsed-window and browser contracts below
are implemented, but do not establish predictive performance.

## Actual elapsed-time windows (30s / 60s / 180s)

- The production hub runner (not the deprecated compatibility adapter) retains
  up to 1,852 aligned frames at the existing 100ms evaluation throttle.
  Retention uses time, keeping a causal predecessor just beyond 180 seconds.
  Each window uses the newest anchor spanning its horizon on **every role's
  exchange and monotonic receive clocks**, with at most 2s anchor overhang.
- 30 seconds is the primary scoring window. Before it matures there is no
  candidate. 60 and 180 seconds expose independent coverage, spot-move and
  basis-change diagnostics, not additional competing signals or calibrated
  probability estimates. The five-engine weights (30/20/15/20/15) and
  75/85 score boundaries are unchanged.
- Core role/generation/contract changes, gaps and stale frames retire live
  results. Rebinds, including ATM rotation, conservatively restart warm-up.
  This may reduce signal frequency and must be measured in recorded replay.
- Futures impact now normalizes cumulative traded volume by elapsed seconds
  rather than packet count; incomplete/reset volume within the primary window
  fails that engine closed. Prior auction levels exclude the last two causal
  observations, and the extension/stop structure uses the primary range.
  These are material feature normalization changes, not calibrated claims.
- All candidate/option evidence must still be fresh at final admission. A
  browser history row cannot become a new signal.

## Offline reproducibility and accuracy gate

Use a **copied read-only journal shard**, a contiguous durable arrival sequence
range for a single owner/contract segment, and exact canonical role keys.
Run separate segments for owner restart or ATM/future rotation. Example:

```bash
cd backend
python -m app.backtesting.early_impulse_replay \
  --journal /path/to/copied-journal.sqlite \
  --start-sequence 1000 --end-sequence 20000 \
  --roles '{"NSE:NSE:SPOT_TOKEN":"spot","NFO:NFO:FUTURE_TOKEN":"future","NSE:NSE:CROSS_TOKEN":"cross"}' \
  --underlying NIFTY --dataset-kind recorded
```

Substitute actual canonical tokens, a real sequence range and, where recorded,
`--option-pair` with exact underlying/strike/expiry/expiry_type/ce_key/pe_key.
Only then can the replay use option confirmation. The replay streams stored
canonical records with instance-local clocks and the same production evaluator
and cooldown logic. It does not reconstruct live callback queue latency or
operator/owner universe transitions from market ticks alone. Missing clocks,
sequence/feed gaps and end-of-stream censor outcomes. Directional hits use the
first fresh spot quote at/after 30/60/180 seconds and the explicit minimum move
threshold in basis points; no execution prices, fills, costs or P&L are implied.
A synthetic positive scenario and gap/short-history/order tests establish
mechanical reproducibility only, not market performance. Record the dataset,
segment bounds, option availability, signal counts, censored counts, and
metrics for each session before considering strategy calibration.

## Browser page push

- Existing browser `/ws/page-updates` channel `early-impulse`, no second
  page WebSocket and no broker socket changes. One atomic compact status +
  bounded retained history read model is shared by REST
  `GET /api/v1/early-impulse/page` and full page PATCHes.
- Independent 1s background sampling coalesces changes with active 2s / idle
  8s heartbeat snapshots; journal writes use the existing bounded asynchronous
  publisher. No per-tick browser publishing and no raw market quote cache in
  the browser journal. Producer cancellation precedes scanner/publisher shutdown.
- Existing global provider handles sequence gaps and authoritative resync.
  Browser rejects stale/malformed snapshots, prevents a later HTTP response
  from rewinding a newer push, disables pushed live labels on disconnection,
  and uses non-overlapping 2s REST fallback while no current push is available.
  Server snapshot age, rather than WebSocket heartbeat, controls freshness.
  Clock skew beyond the finite tolerance fails closed. Old signals are
  historical even if the exact contract is still active.
- One production owner process is the source of the in-memory scanner state;
  do not interpret a web transport heartbeat as live market readiness.
