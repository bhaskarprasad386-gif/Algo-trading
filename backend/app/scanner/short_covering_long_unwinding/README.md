# Four-regime positioning — audited implementation

## Scope and boundaries

The existing page `/strategies/short-covering-long-unwinding` now consumes
`/api/v1/scanner/positioning/live/ws` (read-only HTTP diagnostics at
`/api/v1/scanner/positioning/live`). Scanner-only: no orders, paper execution,
broker credentials, additional broker sockets, subscriptions, or REST quote
polling. NIFTY and BANKNIFTY spot/current futures, and optional context from
the already-running NIFTY Weekly and BANKNIFTY Monthly IV chains only.

Before this change the page was a static specification; the package had a
signed-evidence scoring scaffold and TTL-based liquidity helpers, with no
production adapter, four-regime classification, worker, or live API.
The old age and TTL gates are removed from that scaffold. Production
uses the new `live_engine` / `live_worker` modules.

### Isolation

```
Angel One / existing Shared Index Runner
    -> existing accepted state, tape + arrival rings (unchanged)
    -> existing shared atomic tape exporter (unchanged; /run/algo-vptx-feed)
    -> independently supervised algo-positioning process
    -> /run/algo-positioning/result.json (bounded atomic result)
    -> independent read-only API/browser hub (one reader, 16 clients max,
       each one latest-only slot); does not run analytics in FastAPI
```

The positioning worker also reads a separate optional 96 KiB mailbox
`/run/algo-vptx-feed/positioning-options.json`. A once-per-second daemon
exports only scalar references to the existing IV sampler's immutable latest
observations (26 NIFTY + 22 BANKNIFTY contracts). The daemon uses nonblocking
runtime, feed and sampler locks, checks the existing runner generation and
attachment/universe before and after capture, and serializes outside every
lock. No broker callback, subscription, network, database, history scan or
IV strategy evaluation is added. Busy/unavailable chains cannot block futures
work. The IV scanner must already be active for options context; the
positioning scanner does not start it. The shared spot/futures export and
both pre-existing strategy engines remain unchanged.

Both scanners reuse the same data export, not each other's strategy results.
VPT-X retains its own hub and execution service. Positioning does not start,
stop, register, or call the shared broker runtime. If the existing exporter is
unavailable, the scanner reports unavailable. The isolated service has
CPUQuota=15%, MemoryMax=64M, TasksMax=8, Nice=10, restricted network
(AF_UNIX only), no access to the backend .env. Watchdog restarts this worker
only. Install is optional and cannot roll back the backend for this worker's
failure; rollback removes the unit when reverting to a prior release. These
are enforced isolation boundaries, not a guarantee of zero system contention.

### Computation

- Source-ordered 180-observation tapes per lane; feature lookback 48 accepted
  observations, not seconds. Adjacent edges update incrementally, only two
  edges need repair for an insertion. Same-exchange-time distinct canonical
  identities are preserved. Each new futures observation is evaluated.
  Spot observations all update their lane; as-of matching prevents future
  information entering historical futures calculations. Unchanged frames do
  not repeat calculations. Source age never determines acceptance or expiry.
- The arrival ordinal ring records 512 arrivals per lane. A worker overrun
  is explicitly counted; existing read-only journal recovery verifies exact
  accepted ordinal count against anchor identities and replays bounded
  context after live publication. Recovery is non-actionable. If unavailable
  or mismatched, the gap remains visible, not falsely certified. Very old
  observations can fall outside the count-based price window and may still
  revise the separately bounded 128-sample compressed OI context. This is
  deliberately not an unlimited tick archive or promise of zero transport loss.
- Current contract, provider session, trading date and Shared Runner generation
  fence state. A rollover cannot become an artificial OI jump. Missing depth,
  volume, OI and spot do not discard valid futures prices. Cumulative volume
  resets do not become executed volume. Delayed accepted observations update
  their source-ordered context without rolling back the current price frontier
  or generating retrospective alerts.
- OI tracks the first and latest observations of each unchanged OI run, so
  its interval anchor survives thousands of repeated prints. A new distinct OI
  change and same-contract futures displacement classify:

| Price change | OI change | Observed regime |
|---|---|---|
| positive | negative | Short covering |
| negative | negative | Long unwinding |
| positive | positive | Long build-up |
| negative | positive | Short build-up |
| zero, missing, or no distinct OI change | any | Unknown / OI pending |

These labels are *compatible interpretations*, not proofs of participant intent.
An OI print has source provenance; do not infer the exact exchange OI update
instant separately from the supplied observation. Latest observed classification
is distinct from the current early directional pressure. OI is not imputed.

- Adaptive move unit = max(minimum tick unit, median absolute reference price
  move, median reference quote spread). Regime uses path efficiency,
  expansion and displacement (trending/balanced/expansion/chaotic).
- Local liquidity uses price-level crossings and reclaims/rejections relative
  to prior local highs/lows. Quote flow is a conservative **proxy** using
  cumulative volume delta and prior bid/ask; unclassified volume is retained
  and flow evidence multiplied by classified coverage. Absorption, depth
  depletion/refill and impact are explicitly proxies, not verified executions
  or hidden orders. Rolling VWAP is a quote-snapshot volume proxy, not
  exchange-native session VWAP.
- Session liquidity map (same current futures contract only): observed
  open/high/low/close, regular 09:15–09:30 source-clock opening range,
  prior regular trading-day high/low/close from the existing journal,
  observed volume-weighted price ±1 standard deviation, POC, 70% value
  area and up to three neighbour-confirmed HVN/LVN proxies. The existing
  exchange calendar resolves the prior regular session; unsupported years,
  absent history and contract rollover are explicitly unavailable. The
  session-clock definitions do **not** reject ticks from the base engine.
  Prior-day and current opening-range journal reads use indexed timestamp/
  sequence keyset pagination, a bounded 128-row page and 16 KiB per-row
  payload cap, query-only SQLite, and the existing query operation limit.
  Run at most one background history/recovery stage after live publication;
  round-robin both symbols and history jobs, with ordinal-gap recovery
  receiving 3/4 of cycles when pending. No broker fetch, writer lock,
  schema migration, new process/thread or feed callback work. Journal
  extrema are only exposed when the available range is read; opening
  journal extrema combine with live extrema but overlapping counts and
  volume never sum. Journal ranges are observed snapshots, not certified
  NSE session highs/lows. Previous live same-contract day levels may be
  displayed as explicitly partial while journal data is absent.
- The volume ledger uses a 128-observation repair window, folds older
  source-ordered adjacent edges into constant-space moments and at most
  257 fixed bins (10 NIFTY / 20 BANKNIFTY points). Repair a retained late
  insert by replacing the adjacent edge; older arrivals still revise range
  extrema, while volume that cannot be safely repaired is counted as
  unallocated. Missing volume, counter resets and ordinal gaps never
  manufacture a positive delta across the break. Confirmed gap replay may
  revise extrema only, not replay volume into an already folded ledger.
  The profile is recomputed once per changed publication, not per tick.
  Session VWAP/profile measure observed cumulative quote-volume increments
  since bootstrap (not exchange trade VWAP and not guaranteed full-session
  coverage); show profile coverage, overflow, bootstrap, gap and late
  counters. Historical pre-bootstrap volume is deliberately not invented.
  Session-level reclaim/rejection requires a meaningful excursion and
  return, at least three observed source samples, with opening range before
  the six-observation path. It contributes at most half the existing
  liquidity group (7.5 points of its existing 15-point cap); not a second
  correlated evidence group, and no historical alert. Session VWAP/profile
  are contextual, not extra score or mandatory gate. A session-map fault
  is quarantined separately from both futures/OI engines.
- Futures/spot basis and change, change of basis change, and peer-index
  as-of movement (informational only) avoid double-counting correlation.
  Raw basis is not directional evidence. No timestamp-tolerance filter.
- Bounded independent positive-evidence channels: displacement (40), local
  reclaim (15), quote flow/depth/absorption capped together (20), basis change
  (15) and volume structure (10). Missing groups receive no weight contribution,
  **not** renormalized upward. Score and coverage are separate. Conflict
  suppresses new alerts; thresholds are engineering heuristics and are not
  claimed to represent calibrated probabilities or optimal trading levels.
- State machine: IDLE → PRECONDITION → PRESSURE_BUILDING → PRE_IMPULSE →
  TRIGGERED → ACTIVE/ACCELERATION; EXHAUSTION, INVALIDATED, CONFLICT and
  MISSED are explicit. Pre-impulse is before its fixed local structure pivot,
  not after breakout; direction only until compatible new OI evidence is
  observed. Trigger requires a later source-frontier observation, fixed
  structural crossing, score and quote quality. Fixed invalidation and
  no-chase boundary (2 adaptive units beyond pivot) avoid chasing a missed
  move. No TTL, wall age or freshness gate. An invalidation or missed move
  requires pressure reset before rearming. Bootstrap and late revisions
  never create historical actionable events. Recent events are bounded to 24
  per index. There is no assertion of profitability or accuracy.
- Optional options confirmation uses matched CE/PE pairs from the exact
  already-locked expiry/ATM roster (NIFTY ±6, BANKNIFTY ±5). Each contract
  retains at most 24 source-ordered observations per metric, each chain at
  most 12 aggregate contexts. OI runs preserve distinct anchors. Quote,
  OI and broker-native IV source identities are independent; no locally
  calculated or imputed IV. Compute relative premium/IV tilt, CE/PE OI
  delta/velocity/acceleration, native IV change/acceleration, non-resetting
  cumulative volume delta and matched OI strike-centroid shift. Centroid
  shift is distribution movement, not proof of dealer positioning or
  participant intent. Repeated identical snapshots skip calculation; option
  sample coverage is explicit and missing pairs are not invented. Expiry
  change clears histories; ATM rotation retains only exact overlap. Source
  frontier and trading-date identity prevent future/same-day mismatches.
  There is no age or TTL filter; elapsed source intervals are used only
  for rates, and publication order prevents frame regression. Options are
  sampled context, not an every-option-tick archive. Group-capped premium/IV
  corroboration adds at most eight score points only with established
  futures pressure (base ≥32, ≥2 supporting groups); no new evidence group,
  options-only alert, retrospective alert, or renormalization. OI and
  migration are informational, not buy/sell inference.
- Browser hides/stops connection in background, bounded reconnect backoff,
  no client strategy math, responsive four-regime dashboard, fixed levels,
  independent NIFTY/BANKNIFTY selection, and last known data labeled on
  browser disconnect. Exchange session schedule sets NO LIVE TICKS on
  holidays/market close; observation/worker ages are diagnostics only.

## Phase 4: transition quality and isolated notifications

- Six-observation local trap detection distinguishes excursion, accepted
  outside, failed reclaim and reclaimed structure. Penetration, reversal
  and persistence contribute within the existing liquidity group; partial
  session levels have a half cap. Neither a price crossing nor a quoted
  quantity proves trapped participant positions.
- Early arm requires directional displacement, a score of at least 48,
  coverage of at least 60%, two supporting groups, margin of at least 12,
  and non-price-only corroboration. Late/already-crossed structure,
  excessive pivot distance, chaotic structure and observed contradictory
  flow suppress new setups. Trigger requires a subsequent observation,
  sufficient directional evidence, margin of at least 10, valid quote
  quality and at least 0.15 fixed arm movement units (minimum 0.05 price
  points) past the pivot. Failed break or failed follow-through has an
  explicit invalidation reason. Fixed setup geometry cannot move to
  manufacture an entry. No timestamp-age or elapsed-time expiry.
- Every accepted futures observation still advances core state; full UI
  projection and dual readiness diagnostics are constructed only at the
  cycle's final evaluation. Optional evidence remains bounded.
- A 32-event, source-identity-deduplicated bounded notification ring
  includes PRE_IMPULSE, TRIGGERED, ACCELERATION, EXHAUSTION, INVALIDATED
  and MISSED (ACTIVE is UI-only). A separate process consumes only the
  atomic read-only scanner result, with its own 128-pending SQLite
  outbox, bounded terminal history, source cursor and gap/overflow
  counters. First attach baselines existing events. Only confirmed
  rate limits are retried; ambiguous deliveries are recorded, not
  blindly resent. Delivery is best effort: bounded retention, outages
  or a process crash can still cause missed notifications. There is no
  delivery age cutoff or guarantee of real-time delivery.
- The sender has a 5% CPU quota and 64 MiB memory limit, with service-only
  Telegram credentials, no broker secrets, no feed access or strategy
  writes. On an authorized deployment it uses the existing configured
  destination when TELEGRAM_ENABLED and POSITIONING_TELEGRAM_ENABLED
  allow it (both default true); set POSITIONING_TELEGRAM_ENABLED=false
  to opt out. Existing IV/VPT-X delivery state is separate. The sender
  is independently stoppable and its runtime data survives rollback.
  Real delivery and VPS resource measurements remain unverified.

## Phase 5: isolated historical replay and outcome research

No service, timer, production import, API polling, broker call, order path or
automatic data capture is added. Research is explicitly invoked on a separate
research machine using closed, consistent SQLite copies of the existing Shared
Runner journal. Do **not** run this against the active VPS database, or copy a
WAL database with a plain file copy while it is being written. Use a previously
consistent detached export (including all committed rows) instead.

From `backend`, for example:

```sh
PYTHONPATH=. python -m scripts.replay_positioning_journal --offline-copy \
  /research/shared-index-day1.sqlite3 /research/shared-index-day2.sqlite3 \
  --max-rows 100000 --warmup 48 --move-bps 5 \
  --holdout-from 2026-12-07 \
  --output /research/positioning-report.json \
  --trace-output /research/positioning-trace.jsonl
```

The date and movement threshold above are **study parameters**, not trade
settings. The optional `--cost-points` must be explicitly supplied for
hypothetical after-cost expectancy; omitted cost produces null expectancy.
The measured spread is already reflected in the quote path. No price, fill,
fee, probability or capacity is fabricated. Existing outputs cannot be
overwritten; a corrupt input cannot publish a completed report.

- Ingress: merge copied shards by global journal admission sequence, not
  source timestamp. Validate payload SHA-256, normalized instrument identity,
  source timestamp, provider session/sequence and exact future expiry.
  Require one distinct contract per symbol/kind/day; ambiguous candidates
  fail closed instead of guessing which contract was active. Count skipped
  non-core observations, sequence holes, partial prices, retired identities,
  same-epoch late revisions, consumed rows and truncated input. A journal
  gap may be an unused allocation; neither a gap nor its absence proves
  lossless original live publication. Input SHA-256 is checked before and
  after. Up to 16 detached shards, 8 GiB input, 1 million records, 64 source
  dates, 512 retired identities and 128 KiB payload per row; fixed memory
  tapes and at most 256 pending measurement windows per index. Oversaturation
  is counted as censored evidence, never discarded silently.
- Replay: reuse the actual PositioningScanner feature, directional-score,
  OI, entry-quality, trap and setup transition functions. Feed one normalized
  accepted arrival at a time. Same-epoch delayed observations revise context
  without retrospective alerts. A new provider session/date fences the
  measurement windows. Warm-up (48 futures observations by default) and
  available same-day observed spot context are required for research alerts.
  Partial price evidence censors active research and resets the research
  setup. No source-age gate is introduced. Optional option/IV projections,
  historical live batch boundaries, prior-day journal recovery, delivery
  timing and transport gaps are not reconstructed; this is a causal
  futures/spot study, **not exact original-live replay**.
- PRE_IMPULSE: track actual paired setup ID, arm-to-trigger source-clock lead
  time, resolved watch conversion/invalidated/missed counts and censored
  unresolved watches. This is not the time experienced by a Telegram user.
- TRIGGERED: observe 30/60/180-second source windows from each trigger.
  Outcome windows are research labels, **not live expiry**. Compare
  observed price first touch of adverse fixed invalidation versus a
  symmetric 1R favourable target; count target-first, stop-first and neither.
  Compute observed MFE/MAE (points and R), last observed displacement,
  sample count, last observation offset, and coverage. Require a later
  source frontier strictly beyond the horizon and at least one later
  in-window price; retain multiple distinct observations at the same
  boundary timestamp. Incomplete/identity-fenced/partial/capacity cases
  are censored rather than treated as failed alerts. Missing between-print
  extrema cannot be measured. Precision/non-target rates are explicitly
  observed first-touch proxies, not real trade win rates.
- Recall: independent first price crossing of configured bps from the first
  observed price of each nonoverlapping 180-second source bucket, including
  warmup. Match same-direction PRE_IMPULSE or TRIGGERED strictly before
  the crossing in that bucket; same-timestamp alerts do not count early.
  One first crossing per bucket, empty/censored windows explicit. This
  defines an auditable opportunity denominator, not exhaustive move recall.
- Quote path: enter hypothetically on the first observed valid bid/ask
  strictly after trigger; exit at the last strictly later valid opposite
  quote in the observed horizon. Only with explicit cost is net expectancy
  computed. This is a spread-aware observational model, not actual fills,
  executable quantities, an order strategy or a stop simulation.
- Aggregate separately by NIFTY/BANKNIFTY, observed OI classification
  (including OI_PENDING), market regime, and directional score decile.
  Optional chronological source-date cutoff separates development and
  holdout without fitting or using holdout to change thresholds. Decile
  outcomes support future calibration, but do not turn evidence scores
  into probabilities. No automatic learning or live threshold changes.
- JSON report contains input manifest, parameters, coverage, denominators,
  censored outcomes and limitations. Optional private JSONL audit streams
  every replay signal (source identity and journal sequence), trigger
  outcome and independent reference window; its SHA-256 is in the report.
  Artifact numbers require a real detached dataset and a separate
  out-of-sample review; synthetic test results are not market accuracy.

## Phase 6: runtime integrity and production reliability

- Compact shape, bounded fields, contiguous arrival ordinals and exact
  overlapping identities (contract, provider session, expiry and source
  day) are validated before advancing cursors. Corrupt or regressed lanes
  quarantine only their own symbol. Duplicate cross-lane contract keys and
  the last 16 retired identities per lane are rejected; this is a bounded
  identity fence, not a tick-age or elapsed-time gate. Late admitted
  observations in the active epoch still enter the normal calculations.
- Gap recovery uses the existing read-only journal with positioning-specific
  full epoch checks, 16 KiB raw-row limit, at most 256 shards and 4,096
  inspected directory entries. Exceeding bounds leaves evidence unresolved.
  No extra context retention for positioning gap replay; exact count
  reconciliation remains required. VPT-X default recovery is unchanged.
- Source disable is idempotent. Isolated calculation failure permits one
  silent retained-context rebootstrap on an unchanged frame; optional
  options/session calculation faults do not interrupt futures calculation.
  Auxiliary session recovery is truncated to retained observations and
  marked accordingly, not represented as full-session reconstructed data.
- Signal-only per-arrival feature calculation omits display-only
  diagnostics; final projection computes those on demand. OI append updates
  are incremental with the existing bounded late-observation path.
  No signal thresholds, age/TTL gates, feed admissions or order settings
  change. The shared exchange calendar is dependency-free; its previous
  public import path remains compatible. Cold-import test prohibits
  the broker SDK, market_data, FastAPI and SQLAlchemy in the worker.
- Runtime reports current processing CPU, previous complete-cycle CPU and
  wall time, publication/background duration, peak RSS, overload and
  fault counters. At 60 ms used CPU only optional recovery work defers,
  with a maximum of three consecutive deferrals to avoid starvation.
  All accepted observations continue to be processed. A broken publication
  attempts a minimal non-actionable error result where possible and
  withholds watchdog acknowledgement until normal publication resumes.
  Disk errors can prevent any replacement; service recovery is still
  needed. The API rejects wrong strategy/routing flags; unknown calendar
  years remain unverified for display, never a tick-age decision.
- Read-only VPS verifier checks active service identities and distinct
  cgroups, actual CPU/memory caps, network isolation and scanner-only
  result flags. It performs no feed/broker calls or service changes.
  Its single snapshot cannot certify market-hours feed non-interference.

Local synthetic run (network blocked, 100 x 256 arrivals per scenario):
futures-only median/p95 CPU 22.08/26.56 ms; options-enabled 27.33/35.94 ms.
51,200 sustained arrivals accounted across both scenarios, in addition to
the burst tests. Options-enabled maximum result 12,840 bytes and process
peak RSS 32,372 KiB. Worst 2,048-arrival burst 87.68 ms futures-only /
73.47 ms options-enabled; the nominal 75 ms budget is not a hard
per-frame latency guarantee. Idle 0.512/0.552 ms, zero new evaluations.
Numbers are local process CPU/RSS, not VPS cgroup or market latency.

## Screenshot scope audit

| Specification | Current acceptance |
|---|---|
| Four regimes, independent bullish/bearish early pressure | Implemented; tests |
| Adaptive market state, local sweep/reclaim | Implemented as bounded local features |
| Absorption, flow, basis lead, book resiliency | Implemented as supported quote proxies |
| Institutional participant intent, true hidden liquidity, spoofing | Not inferable from current source; never fabricated |
| Prior-day H/L/close, opening range, observed session VWAP and volume profile | Implemented as bounded, same-contract observed proxies; prior-day and opening-range journal replay after publication. Pre-bootstrap full-day volume reconstruction and overnight H/L remain unavailable; no exchange-native claim |
| Options CE/PE OI velocity/acceleration, native IV, premium tilt, strike migration | Implemented: optional sampled context from existing active IV chains; matched-contract OI centroid shift, bounded confirmation; dealer gamma and participant intent not inferable from available data |
| FINNIFTY/MIDCPNIFTY | Excluded by user scope |
| Sequential event memory, pre-alert, trigger, conflict/invalidations | Implemented; count-bounded, no time TTL |
| Independent runtime/browser/rollback | Implemented; local synthetic and regression acceptance |
| Replay, MFE/MAE, precision/non-target proxy, reference-move recall, chronological holdout | Offline journal research and audit ledger implemented; actual market corpus, exact IV/live replay, calibration and real fill verification remain pending |
| Telegram | Separate bounded sender/outbox, local mocked transport tests; no real message sent; existing IV/VPT-X senders untouched |
| Production market-hours CPU, RSS, feed jitter and scanner latency | Pending CI + authorized VPS deployment + observed open-market comparison |

## Local verification

From `backend`:

```sh
PYTHONPATH=. python -m pytest -q tests/test_positioning_runtime_integrity.py tests/test_positioning_runtime_verifier.py tests/test_positioning_live.py tests/test_positioning_options.py tests/test_positioning_session.py tests/test_positioning_quality.py tests/test_positioning_telegram.py tests/test_positioning_replay.py tests/test_short_covering_long_unwinding*.py tests/test_vptx_live_stream.py tests/test_vptx_feed_reader.py tests/test_vptx_incremental_tape.py tests/test_vps_rollback_script.py
PYTHONPATH=. python benchmarks/positioning_burst.py --soak-cycles 100
PYTHONPATH=. python benchmarks/positioning_replay.py
```

The benchmark runs both futures-only and full 48-contract options projection
scenarios, checks all accepted arrivals, session volume accounting, bounded profile and no duplicate idle evaluations,
and reports CPU, payload size and result size. Local synthetic results
are not VPS or real-session latency certification; a worst-case 2048
observation burst can exceed the nominal 75 ms CPU budget per 500 ms at
the 15% quota. Gaps remain observable and recovery stays isolated.

From `frontend`: `npm run typecheck && npm run build`.
Before merging, require exact head CI green (backend, integration, shared feed
benchmark, Fast Broker Safety Gate, frontend). Run VPS health/read-only
diagnostics (`python scripts/verify_positioning_runtime.py`) under real session, compare Shared Runner callback/lane metrics,
connected groups, IV and VPT-X health, worker CPU/RSS/restarts and actual
observation/alert delay. No live-order activation.
