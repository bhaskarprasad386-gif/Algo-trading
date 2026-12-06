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
rollback. Actual market-hours verification, calibrated historical replay and
frontend page-push are separate acceptance conditions.
