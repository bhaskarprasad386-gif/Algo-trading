# Score-independent Early Impulse candidate
Production application wiring requires confirmation-only scanner and delivery together.
Legacy scoring remains available for offline replay and explicitly constructed research runners.
Do not deploy this release before exact-head CI, recorded replay and runtime qualification.
The candidate activates the existing futures evidence lane. The legacy score
is diagnostic/API compatibility only, not an admission criterion. Confirmed
Telegram entry has no score/grade; pre-entry warnings are disabled.
Requires persistent directional quote-derived pressure, actual cumulative
volume increment and expansion, observed OI positioning interval, causal
basis, spread quality, meaningful spot structure and risk, no option/cross
conflict. Missing OI interval is WAIT. OI context resets with lane boundaries
or missing OI; it is not required to change on each tick.
Proposed floors 10 NIFTY / 20 BANKNIFTY, median step multiplier, risk cap
and 1.5R projected target require calibration. No age cutoff or new socket.
Candidate lifecycle strengthens confirmation, rearm and opposite structure.
Read-only replay supports --compare-confirmation-only with an explicit pinned
--structure-context JSON. Frontend displays evidence gates. Daily/weekly levels
come from the existing local EOD prior-session cache and rolling archive once
per session in the auto supervisor, never on a tick. Previous-week levels
cover observed completed prior-calendar-week sessions, not a certified full
calendar. Missing/wrong-session levels or insufficient projected target room
block entry; no fabricated level or live fetch. Detached history/shadow setup
pins the same policy and EOD context. Version-separated lifecycle, store and
engine checkpoint contracts preserve the candidate pressure sequence and OI
anchor without falling back to legacy score mode. Legacy checkpoints keep
their original contract. Exact continuation tests are synthetic; real corpus
and exact-head CI remain mandatory before enabling production.
No real market accuracy or deployment claim from synthetic tests.

## Independent quality audit
Confirmation comparison requires an explicitly predeclared --audit-move-points
and optional --audit-horizon-seconds (default 180), on the same copied journal
for both paths. Reports first observed target/invalidation touch, unresolved and
censored outcomes, independent fixed-anchor directional excursions, covered and
missed moves, lead before threshold crossing, and individual/sole failed gates.
A same-direction alert must occur before crossing and within the first half of
the excursion; this is a proxy, not total market recall. No zero-signal success
or live P&L claim. Raw observations stay in history; forward-only feature views
exclude source regressions from directional confirmation, never by tick age.

## Score-free runtime
Confirmation-only runner no longer invokes legacy weighted evaluation or its
feature subprocess. It reuses the same option identity/quote corroboration
function, skips unused legacy impact and duplicate raw basis calculations, and
keeps a null score field only for historical API schema compatibility. Legacy
mode and legacy checkpoint contract are unchanged. End-to-end regression
forbids invoking either scoring entry point while confirming a valid signal.

## Policy boundary hardening
Runner, signal store, recovery store, in-memory Telegram sender and durable
sender use the same explicit opt-in policy. Missing metadata cannot silently
fall back to legacy admission. Confirmed entries require a supported index,
positive futures sequence, all gates and the instrument noise floor.
Changing durable policy cancels pending rows from the prior policy, retains
terminal dedup history and never retries ambiguous in-flight attempts.

## Multi-session paired qualification
The immutable manifest runner accepts compare_confirmation_only=true, explicit
positive audit_move_points for both indices, audit_horizon_seconds, and per
segment partition (development or holdout) plus pinned structure_context.
Both policies read identical journal ranges, with equal independent opportunity
accounting. Development and holdout trading dates cannot overlap, even across
indices, and holdout must follow development. Reports separate each partition
and underlying, missed moves, first-touch outcomes and sole gate blockers.
Zero-signal/zero-outcome or missing partitions cannot qualify for review.
Even recorded comparable evidence is not automatic approval or activation.

Detached checkpoint restore now also verifies the last evaluated confirmation
policy, null legacy score, complete boolean gate set, eligibility, pressure
watermark and publication-ready lifecycle consistency. Warmup-only states
remain valid; malformed evaluated decisions fail before fresh-engine creation.

## Offline performance qualification
The dedicated Early Impulse Confirmation Qualification workflow runs targeted
regressions with importlib collection and a paired 512-frame benchmark, three
fresh-process runs per policy. It records per-index callbacks and decisions,
CPU/wall time, p50/p95/p99/max callback latency and peak RSS. Decision digests
must be deterministic within each policy; callback counts must match across
policies. No arbitrary timing threshold is called a production certificate.
This is synthetic runner-only evidence, not actual VPS or broker latency.


## Sideways / range acceptance
The confirmation structure gate includes a bounded, consecutive-duplicate-collapsed
quote path (up to 24 distinct prices from 120 observations). Two distinct forward
prices must exceed the preceding range boundary, with first clearance of at
least 0.15 noise floor and final clearance of at least 0.25 noise floor and directional displacement of at least one noise floor.
The trend path uses whole-path efficiency >= 0.55 and recent six-price directional
efficiency >= 0.65; a compact prior range (<= two noise floors) can instead
qualify through recent directional expansion. Both paths still require the
existing pressure, OI, volume, basis, spread, risk and target-room gates and
lifecycle confirmation. These are provisional quote-observation heuristics,
not fixed-duration candle ADX/Bollinger indicators or proven trade accuracy.
No new schema gate, subscription, strict quote-age check, or daily alert cap.

Missing prior-session structure is retried by the supervisor at most once per 60 seconds until valid. A valid session snapshot stays pinned. No per-tick read, network fetch, or quote-age admission rule.


## Major-level reversal path
A sideways range can produce a confirmed reversal at validated previous-day
or previous-week support/resistance. A recent observed pivot must be within
half a noise floor of the level, followed by a directional reclaim of one to
two noise floors and two distinct release prices. Positive signed futures
flow EMA, microprice displacement and supportive refill or liquidity thinning
are required in addition to all existing OI positioning, volume, pressure,
basis, spread, option conflict and target-room gates. Opposing absorption or
same-side exhaustion blocks this reversal path. Local pre-pivot range room
is checked where its edge lies ahead. Thresholds are provisional. These are
quote-based proxies, not identified aggressor trades. Breakout remains a
separate path; no new subscriptions or OI polling.


## Directional flow quality and no-chase veto
Both structure paths retain the mandatory instantaneous futures gates, but
also reject explicitly adverse smoothed OFI, signed touch-volume bias,
microprice displacement, opposite absorption, directional exhaustion and
price/flow divergence. Missing optional proxy data is not affirmative evidence
and does not by itself veto a breakout; the reversal path still requires its
explicit positive book-flow support. Negative acceleration alone does not
veto a still-supportive flow. Breakout clearance above one noise floor is
rejected as extended. A major-level reversal requires positive observed local
range room sufficient for the projected target; an already passed range edge
cannot substitute for room. These are bounded provisional research rules;
they are not a guaranteed estimate of remaining market movement.


## Release timing and independent lead measurement
The confirmation lifecycle still requires new distinct spot and futures
observations. Candidate progress beyond one noise floor before publication
resets the candidate without issuing an immediate entry; the existing
minimum half-noise-floor progress and new futures sequence remain required.
This is an observation/price-geometry rule, not a waiting timer or age cutoff.
The new reset reason is recognized by checkpoint restoration. Replay reports
exclusive lead buckets under 10 seconds, 10–60 seconds, and over 60 seconds
relative to independent excursion threshold crossing. They measure coverage
timing, not true move onset, execution latency, or a guaranteed prediction.


## ATM option premium-release corroboration
The existing selected ATM CE/PE pair now carries a compact optional prior BBO
interval for identical canonical contracts and the same feed epoch, consumer
generation and source trading session. Regressing/equal source timestamps do
not create premium evidence, but no quote-age cutoff is applied. Both leg
intervals must overlap; complementary beyond-spread changes with positive
cumulative-volume increments on both legs produce a directional proxy. The
CE-minus-PE midpoint change is labelled a synthetic-forward change proxy,
not synchronized fair value or aggressor truth. Explicit opposite premium
release vetoes the futures entry; unavailable or neutral option evidence
does not claim positive confirmation. Checkpoint validation accepts legacy
rows without the optional interval and validates any present interval.
Full multi-strike IV/flow and strike migration remain unimplemented.


## Multi-strike premium breadth — detached research component
The bounded breadth evaluator accepts canonical, already-approved option
rows for the selected expiry and generation. NIFTY weekly uses 13 strikes
(ATM ±6, 50-point spacing); BANKNIFTY monthly uses 11 (ATM ±5, 100-point
spacing). Duplicate identities, overlapping-source-interval failure and
capacity overflow cannot become directional breadth. Complementary
beyond-spread premium changes and positive volume increments are required
per pair; at least three distinct same-direction strikes including ATM
are required for a directional research label. Opposing valid releases are
mixed; missing strikes are not affirmative evidence. The median synthetic
forward change is diagnostic only. These thresholds are provisional, and
the common interval test is conservative; sparse or asynchronous quote
streams may yield no breadth. This component has no live alert authority.
The current adapter selects only the ATM pair. Full-window admission,
bounded state serialization, replay parity, provider session fencing,
and measured CPU cost must be implemented and qualified before using
breadth in live decisions. IV skew and actual strike migration are not
implemented in this component.


## Full-window live research shadow (opt-in)
`EARLY_IMPULSE_OPTION_BREADTH_SHADOW=1` enables a bounded diagnostic
observer for confirmation-only adapters. Default is OFF. The existing hub
registration, physical subscriptions, ATM pair and live entry path remain
unchanged. Selection uses complete active canonical pairs from the ATM
expiry family and configured strike spacing. Peripheral records pass
identity, owner-epoch, active-membership and independent provider-session
fences. A peripheral session change clears only shadow rows and advances
its receive floor; it does not restart the core lane. Core generation
changes clear the shadow; plan retirement removes it. At most 26 NIFTY or
22 BANKNIFTY rows are held, and breadth aggregation runs on status
snapshot, not each peripheral tick. Status explicitly reports no live
alert authority. This is not a production decision gate and has no
persistent checkpoint or offline full-window replay parity yet. CPU and
coverage must be measured before default enablement or decision use.


## Native IV structural diagnostics (opt-in breadth shadow)
The existing Angel One IV cache exposes immutable values from the same
accepted REST response, restricted to active identities. No new REST
requests, model IV, polling thread or WebSocket is created. The adapter
reads these only when producing enabled breadth-shadow status. IV skew is
CE IV minus PE IV in percentage points; median and ATM changes are computed
only for paired values with matching reported intervals in the same session.
The cache clock is local REST response time, not exchange event time. Prior
interval metadata is rounded and not an exact prior-response receipt.
Capture age is informational. Mixed responses are rejected; missing or
failed cache data does not become positive evidence. No live alert authority
or causal futures/IV lead-lag claim. Recorded parity and performance
qualification remain necessary. Strike migration is not yet integrated.


## Event-sampled strike participation and options-to-futures response
The opt-in breadth shadow now samples at most once per receive-clock second
on option events; snapshot reads do not advance the tracker. Same-direction
participation centroid changes require identical observed strike coverage,
non-overlapping forward source intervals and the same trading session.
This measures migration of complementary premium/volume participation,
not position transfers or institutional identity. ATM/plan or provider
session resets clear the tracker. For a directional options release, the
last observed future price must have a source timestamp within the options
interval and have been received before the sample. A later received future
observation with source time after the options interval can resolve a
10-point NIFTY or 20-point BANKNIFTY response (matched/opposite); the
180-second research horizon classifies unresolved observations. This is a
sampled options-to-futures response proxy, not exact move onset, delivery
latency, proof of causality or a live time gate. No duplicate same-direction
episode rearm without an observed change. Counts reset at fences and are
not durable. Reverse futures-to-options lead and recorded replay parity
remain pending. No default activation, network request or order routing.


## Intraday structure shadow
`EARLY_IMPULSE_INTRADAY_SHADOW=1` (default OFF) enables a bounded
core observer on the existing confirmation-only hub adapter. It accumulates
observed futures volume increments weighted by the latest reported futures
price: this is an observed-segment VWAP proxy, not exchange execution VWAP
or guaranteed full-session VWAP. Missing volume or resets reseed the
baseline without counting the gap. The first observed minute and segment
count are exposed. The spot path stores 21 completed observed one-minute
bars, comparing consecutive 20-close population-standard-deviation
Bollinger bands (two deviations); incomplete/gapped bars are never filled.
The observed 09:15–09:30 opening range is exposed only after all 15
opening minutes and a subsequent minute have been seen. Recent swing
range uses five consecutive completed minute bars. These are quote
observations, not certified exchange candles. Calculation is bounded;
aggregation happens on status snapshot. Core generation/plan changes
clear the observer. No live gate, persistence, backfill or replay parity
is claimed. Benchmark and recorded-market qualification remain required.


## Unified research replay (no new decision authority)
Paired manifest segments may specify `research_option_roster`: a list of
objects with exact canonical `key`, `symbol`, `strike`, and `side` (CE/PE).
The existing `option_pair` supplies the ATM, expiry, and expiry family.
Only complete distinct pairs inside the selected index window are accepted;
the roster must include the exact selected ATM pair. Supply the actual
observed active roster, not inferred strikes or placeholder tokens.
The immutable replay reuses the option breadth shadow and intraday observer
in durable arrival order. Existing confirmation-only candidate/entry
admission is unchanged. Reports separately count eligible and admitted
observations with aligned/opposite/missing breadth, expanding/non-expanding
completed bands, futures VWAP-proxy alignment, and opening-range target room.
A missing native IV receipt is explicitly unavailable. This is an
observational overlap report, not a counterfactual outcome for a new gate.
A zero-signal report is not qualification. No session or roster state is
inferred across journal boundaries. Actual recorded journals, prior-session
context and explicit chronological development/holdout segments are still
required; native-IV receipt replay and unified gate calibration remain open.


## Off-market recorded qualification launcher
Run only from a candidate checkout, not by restarting the VPS application:

```bash
cd backend
PYTHONPATH=. nice -n 15 python -m app.backtesting.early_impulse_recorded_qualification \
  --manifest /path/to/verified-recorded-segments.json \
  --source-root /path/to/journal-directory \
  --work /path/to/separate-existing-work-directory
```

The launcher checks the local market-health CLOSED state. It requires an
explicit recorded paired manifest with 4–8 segments covering both indices
and chronological development/holdout partitions. For each segment supply
the actual source shard basename, exact start/end durable sequence, roles,
ATM pair, research roster, pinned prior-session structure and
`owner_boundary_verified: true` only after independent boundary review.
Predeclare the move thresholds and audit horizon as for paired replay.
No source digest is assumed; each bounded standalone range copy receives
its own SHA-256. Reuse identical ranges, preserve all rows and sequence gaps,
check free space before copying (4 GiB reserve plus copy allowance), limit
aggregate temporary copies to 512 MiB after each bounded extraction, clean
the temporary directory even on errors. The existing extraction limits
apply (200,000 rows, 300,000 sequence span, 150 MB payload budget, per-query
deadline). Source connections are read-only and released before replay.
No raw data is uploaded, and output is research metrics, not automatic
approval. Native-IV receipts remain unavailable in this replay. The operator
must obtain real journal ranges and verified boundaries; synthetic tests
exercise the contract only. No VPS runtime change or market-open run.
