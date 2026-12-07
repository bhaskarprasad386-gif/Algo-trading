# Four-regime positioning — audited implementation

## Scope and boundaries

The existing page `/strategies/short-covering-long-unwinding` now consumes
`/api/v1/scanner/positioning/live/ws` (read-only HTTP diagnostics at
`/api/v1/scanner/positioning/live`). Scanner-only: no orders, paper execution,
broker credentials, additional broker sockets, subscriptions, or REST quote
polling. NIFTY and BANKNIFTY spot and current futures only.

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
- Browser hides/stops connection in background, bounded reconnect backoff,
  no client strategy math, responsive four-regime dashboard, fixed levels,
  independent NIFTY/BANKNIFTY selection, and last known data labeled on
  browser disconnect. Exchange session schedule sets NO LIVE TICKS on
  holidays/market close; observation/worker ages are diagnostics only.

## Screenshot scope audit

| Specification | Current acceptance |
|---|---|
| Four regimes, independent bullish/bearish early pressure | Implemented; tests |
| Adaptive market state, local sweep/reclaim | Implemented as bounded local features |
| Absorption, flow, basis lead, book resiliency | Implemented as supported quote proxies |
| Institutional participant intent, true hidden liquidity, spoofing | Not inferable from current source; never fabricated |
| PDH/PDL, overnight H/L, opening range, full-session AVWAP, volume profile | Not exported by this shared tape; explicit local-range/VWAP substitutes only |
| Options CE/PE OI velocity, native IV, strike migration, dealer gamma | Not implemented: existing shared export is spot/futures only. Must reuse an approved existing canonical option projection; do not add broker subscriptions or feed callback work |
| FINNIFTY/MIDCPNIFTY | Excluded by user scope |
| Sequential event memory, pre-alert, trigger, conflict/invalidations | Implemented; count-bounded, no time TTL |
| Independent runtime/browser/rollback | Implemented; local synthetic and regression acceptance |
| Probability calibration, real walk-forward, MFE/MAE/slippage, precision/recall | Requires recorded labeled market data; no fabricated accuracy; offline only |
| Telegram | Not present for this strategy; UI transition alerts only. Existing IV/VPT-X senders untouched |
| Production market-hours CPU, RSS, feed jitter and scanner latency | Pending CI + authorized VPS deployment + observed open-market comparison |

## Local verification

From `backend`:

```sh
PYTHONPATH=. python -m pytest -q tests/test_positioning_live.py tests/test_short_covering_long_unwinding*.py tests/test_vptx_live_stream.py tests/test_vptx_feed_reader.py tests/test_vptx_incremental_tape.py tests/test_vps_rollback_script.py
PYTHONPATH=. python benchmarks/positioning_burst.py
```

Observed local synthetic burst (including file decode and atomic output):
40 / 200 / 720 / 2048 observations in 3.80 / 9.84 / 28.37 / 76.14 ms
CPU respectively; all delivered arrivals counted. Unchanged frames averaged
0.426 ms CPU with zero repeated evaluations. These are local measurements,
not VPS or real-session latency certification. The largest burst can exceed
the nominal 75 ms CPU budget per 500 ms at the 15% quota; gaps are monitored
and recovery stays isolated.

From `frontend`: `npm run typecheck && npm run build`.
Before merging, require exact head CI green (backend, integration, shared feed
benchmark, Fast Broker Safety Gate, frontend). Run VPS health/read-only
diagnostics under real session, compare Shared Runner callback/lane metrics,
connected groups, IV and VPT-X health, worker CPU/RSS/restarts and actual
observation/alert delay. No live-order activation.
