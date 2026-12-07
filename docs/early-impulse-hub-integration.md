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
separate acceptance conditions. The latest-available and browser contracts below
are implemented, but do not establish predictive performance.

## Latest available broker observations (operator policy, 7 December 2026)

- **Active hub, standalone market-feature endpoint and offline replay use the
  latest-available policy.** Quote age, missing/regressing/future exchange
  timestamps, inter-role and CE/PE clock skew, and receive-age are diagnostics
  only. They do not block calculation, expire cached evidence, or invalidate
  a still-current candidate. No elapsed-time warm-up or 100ms admission throttle.
- Consume each valid selected arrival from the existing Shared Runner durable
  hub. The shared owner itself is unchanged; its canonical normalization,
  journal dedupe and malformed/future canonical timestamp checks remain upstream.
  A positive monotonic ingress marker is still required for registration-floor,
  duplicate/reordered-arrival and retired provider-session fencing, not age.
- Use up to 120 actual observations per instrument; require at least three
  actual spot observations and one valid quote for every core role before
  scoring. As-of spot/future basis frames retain the latest available values;
  independent momentum, volume and auction series use actual role observations,
  not invented repeated ticks. Volume counter resets still establish a new
  baseline. Market impact uses volume per observation, not elapsed seconds.
- 30/60/180s coverage summarizes the minimum actual receive span across the
  three roles; it never selects calculation inputs or gates score/eligibility.
  Core and option observations remain usable until a real replacement,
  invalid data/identity, owner/session/contract retirement or OFF. A valid
  accepted option refresh re-evaluates the latest core frame without adding
  a core observation. Exact CE/PE identity and valid LTP/BBO/depth still matter.
- Score weights (30/20/15/20/15), 75/85 thresholds, spread/entry/invalidation/
  conflict safety, scanner-only/no orders, alert cooldown and bounded history
  TTL are unchanged. Cooldown and TTL are output presentation/deduplication,
  not market-price acceptance. These are material changes to calculation
  inputs and volume normalization; prior elapsed-window calibration/evidence
  cannot certify this policy. Legacy direct-adapter tests preserve strict
  mode only for compatibility; no active application route uses it.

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
operator/owner universe transitions from market ticks alone. Missing arrival provenance, sequence gaps, real provider/contract boundaries and
end-of-stream censor outcomes. Time gaps alone do not reset the calculation.
Directional hits use the first observed spot quote at/after 30/60/180 seconds
(within a 2-second **measurement** tolerance, not a signal gate) and the explicit minimum move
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

## Consolidated recorded-journal and deployed-runtime acceptance

The offline multi-segment evidence tool uses the same replay evaluator, not a
second strategy implementation. Prepare **consistent standalone SQLite backups**
with the operator's approved export/SQLite backup procedure (never copy a
live WAL database file alone). Keep original durable arrival order, split at
owner, futures or ATM identity transitions, and calculate SHA-256 for each
backup. Do not export credentials or send private raw market data to CI.

Place a manifest alongside the copies. The following is a schema example;
replace the placeholders with real keys, digest, boundaries and session
labels and include independent NIFTY and BANKNIFTY segments:

```json
{
  "dataset_kind": "recorded",
  "minimum_move_bps": 0,
  "segments": [
    {
      "id": "NIFTY-session-segment",
      "journal": "recorded-copy.sqlite",
      "sha256": "REPLACE_WITH_64_LOWERCASE_HEX_CHARACTERS",
      "underlying": "NIFTY",
      "start_sequence": 1000,
      "end_sequence": 20000,
      "roles": {
        "NSE:NSE:SPOT_TOKEN": "spot",
        "NFO:NFO:FUTURE_TOKEN": "future",
        "NSE:NSE:CROSS_TOKEN": "cross"
      },
      "option_pair": null
    }
  ]
}
```

```bash
cd backend
python -m app.backtesting.early_impulse_acceptance --manifest /path/to/manifest.json
```

The manifest verifies file digests, rejects SQLite sidecars and overlapping
sequence/wall-time segments per underlying, checks explicit boundaries and
uses SQLite immutable/read-only/query-only access. Profiles are separate by
underlying and core-only / exact ATM observed / exact ATM insufficient.
Declaring an ATM pair without both observed legs and an admitted signal using
the pair does not qualify as comparable exact-ATM evidence. Exact ATM profiles
report pooled core and option-confirmed signals together, with separate usable
option admission counts; they do not measure the causal incremental value of
options. Report the evaluated/censored denominator and descriptive Wilson
interval alongside every horizon; correlated outcomes are not independent
observations. Dataset provenance/owner boundaries are operator-supplied;
the report never marks calibration or live accuracy as accepted. Do not tune
on the holdout data or claim execution results from spot-direction outcomes.

The **deployed** scanner can be checked during both an NSE-closed period
and an open period after the required actual core observations arrive:

```bash
cd backend
python -m app.scanner.early_impulse_runtime_acceptance \
  --mode open --repo /path/to/deployed/checkout \
  --expected-checkout ACTUAL_FULL_DEPLOYED_COMMIT_SHA \
  --base-url http://127.0.0.1:8000 \
  --browser-origin https://ACTUAL_FRONTEND_ORIGIN
```

Repeat with `--mode closed` outside market hours. The operator must independently
verify process build identity and the actual frontend rendering; checkout SHA
alone is insufficient. This probe opens one existing browser page subscription,
not a new broker connection. It uses bounded local REST GETs, validates three
shared Angel socket groups when open and total active/connecting/retiring
occupancy of at most three, verifies lane progress, no new queue/consumer/feed
delivery faults, stable generation, progressing calculated observations (not time maturity), bounded
history, scanner-only/IV isolation, and a real contiguous page PATCH followed
by a nonrewinding authoritative resync. Closed mode verifies retired live
readiness, not signal accuracy. It exits nonzero for unavailable or failed
evidence; no service restart, toggles, orders, database or configuration writes.
An authorized operator must provide the immutable journal and access to the
exact deployed revision. Neither synthetic fixtures nor CI substitute for
recorded-market replay, market-hours VPS evidence or visual browser acceptance.

### Recorded data-quality follow-up (7 December 2026 IST)

The operator's 4 December archive replay retained 13,041 arrivals in one
exact 8-minute sequence range, with 104 arrivals outside the timestamp filter
and no unresolved sequence positions. 9,205 arrivals were clock-stale in
each stream replay, including unselected instruments; 21 selected contract
provider-session transitions were observed in each underlying replay (not a
count of distinct socket reconnects). Both core-only profiles had zero
admitted signals and zero evaluated outcomes. Opening coverage lacked futures;
3 December samples exceeded the original sequence-span limit. These results
are insufficient evidence, not zero-percent directional accuracy.

Live and replay now share a bounded selected-contract provider-session fence.
A known provider-session transition retires aligned history and options
baselines in the scanner's local consumer generation, without rotating the
shared owner epoch, affecting peers or clearing owner-level cooldown. Retired
session IDs and pre-transition arrivals are rejected; missing IDs do not erase
known provenance. Bounded history exhaustion retires the live lane for normal
recovery, and makes the offline segment non-comparable. Runtime telemetry
reports only cumulative transition, rejection and exhaustion counts. Replay
also reports clock-fresh/stale/missing/session counts separately for spot,
future, cross and selected options. No thresholds were changed.

For **off-market reconnaissance only**, the bounded helper reads up to three
completed daily journal shards through read-only SQLite connections, samples
fixed first/middle/last eight-minute windows when coverage permits, and splits
oversized allocator discontinuities into separate original sequence ranges.
It preserves intervening arrivals even outside the timestamp selection,
reports unresolved positions, checks core identity uniqueness per underlying,
and censors gaps using the same replay evaluator. It writes only private
temporary standalone range files, deletes them after use, and never pools
potentially overlapping diagnostic windows into acceptance evidence.
The helper checks the local live-health session is CLOSED before starting.
Run it only when the market is closed, preferably with low scheduling priority:

```bash
cd backend
python -m app.backtesting.early_impulse_recorded_sample \
  --base-journal /opt/Algo-Trading/backend/shared_index_observations.sqlite3
```

It does not certify source ownership, ATM intent, complete market-day capture,
holdout independence or live accuracy. Actual deployed runtime and browser
acceptance remain separate gates.

### Spot-feed root-cause follow-up — 7 December 2026 IST

The second operator replay yielded two complete arrival ranges (31,285
distinct stream records in total). NIFTY futures were clock-fresh for
1,757/1,785 observations; BANKNIFTY futures 1,934/1,977; NIFTY spot 84/235;
BANKNIFTY spot 69/328. Both indices' core-only profiles had zero primary
evaluations or admitted signals. Across those two ranges there were 45
selected spot provider-session transitions **per underlying replay** (the
same spot streams are reused as spot/cross; do not double-count or infer
distinct socket reconnects). Dec 3 was still blocked by more than four
allocator discontinuities in each bounded window. Dec 4 opening coverage
lacked futures. These archived observations precede the current VPS checkout;
they cannot establish the health of the currently deployed transport.

The historical follow-up source review (superseded by the latest-available policy above) found that exchange-clock acceptance preceded
the local session fence. A fresh-ingress, exact-contract record from a new
provider session can carry a stale/missing exchange timestamp. The scanner
must retire the old local generation as soon as that validated provenance
changes, even though the new price itself must never enter a computation.
Live and offline replay now separate those two decisions. Reject old ingress,
retired IDs and unrelated/wrong contracts before admission; preserve the
owner epoch/cooldown on known transitions. Missing recorded ingress clocks
still censor offline evidence. At that historical revision, the 2s price freshness, 500ms alignment and
30/60/180s windows were still gates. The current operator policy removes those
scanner gates while retaining the shared transport and score thresholds.

Status `adapter.role_clock_diagnostics` now reports bounded process-lifetime
counts by selected role (not per token or raw session ID): missing/late
ingress, missing/late/future exchange clock, pre-floor/identity/owner
rejections, clock-fresh arrivals and session transitions on unusable source
prices. Source lag at recorded ingress is counted separately from source lag
at the scanner callback; the extra attribution counters are not additive
with the main clock verdicts. Replay has corresponding role reason counters
and does not reconstruct live worker latency. The runtime acceptance probe
validates the telemetry schema and outputs the role counts rather than
assuming every clock-fresh record was admitted.

Before changing shared-feed behavior or calibrating thresholds, collect a
new market-hours baseline on the actual deployed revision: the existing
`/api/v1/market-data/common-feed-health` and
`/api/v1/market-data/shared-index-runner/health-lite` endpoints expose
per-group ingress/delivery ages, recovery activity, core feed health,
spot freshness and socket occupancy without opening a new broker connection.
Take fresh samples spaced beyond the common-feed health cache TTL;
do not infer packet-level freshness from sampled status alone. After market
close, replay freshly recorded journal ranges using the same acceptance
pipeline. Keep the historical and current deployment results separate.
