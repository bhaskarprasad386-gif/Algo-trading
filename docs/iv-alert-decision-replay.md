# IV alert decision replay (offline)

This is an **alert-evaluator replay**, not raw broker tape or full runtime parity.
It uses the production IVEarlyEntryAlertEngine and AlertCooldownStore with a
private in-memory SQLite database. No Telegram delivery worker, production DB
session, broker request or new service is used. Run from a checked-out
repository, preferably on a copied data set outside market hours.

```bash
PYTHONPATH=backend python -m app.scanner.iv_skew_flip.alerts.replay \
  /path/to/recorded-evaluation-frames.jsonl > iv-replay-report.json
```

Each JSONL object must contain:
- underlying: NIFTY or BANKNIFTY; expiry: canonical YYYY-MM-DD.
- now_ns: original evaluation time (integer Unix nanoseconds).
- status: original sampler status; spot: {price, timestamp_ns} or null.
- live_samples: exact raw live OptionObservation field dictionaries supplied
  to the alert orchestrator (see alerts/models.py). IV is broker-native in
  percentage points; preserve its original independent capture timestamp and
  OI timestamp. Never use UI display samples or backfill a Greek.

Supply original evaluation order (including blocked/no-signal cycles), starting
with the session's available warm-up frames. No synthetic baseline is inserted.
One session per file, globally nondecreasing evaluation time, strictly
increasing evaluation time within each index, max 50,000 frames and 256 KiB per
frame. The tool does not reconstruct historical roster attachment, partial-chain
runtime gates or independently prove completeness of the supplied frames.
The existing journal/digest replay is not a substitute for this input.

Report: per-index decision and first-failure counts, accepted strategy/direction
counts, store rejections, private outbox count, recorded alert events, outcome
coverage and signed spot move/MFE/MAE after 5/15/30 distinct later observed spot
updates. These are observation horizons, not time horizons; elapsed seconds are
recorded, repeated/out-of-order spot events do not advance horizons, and missing
future observations remain incomplete. Outcome geometry is not option P&L or
an executable return. Wall-clock p50/p95/max evaluator latency includes the
private persistence; process CPU includes replay overhead, not live VPS load.

No claim of actual Dec 11 accuracy can be made until the real ordered
evaluation frames are obtained. The synthetic regression tests establish
behavior only. The input format is explicit; an authoritative frame export and
full runtime parity remain separate work.


## Historical saved-session evidence (not frame parity)

When original evaluation frames are unavailable, inspect a consistent offline
SQLite backup using only the standard-library tool:

```bash
python backend/scripts/audit_iv_saved_session.py \
  --sqlite-backup /path/to/consistent-backup.sqlite \
  --session 2026-12-11 > iv-saved-session-2026-12-11.json
```

Use SQLite's backup API or an existing consistent backup, not a raw copy of a
running WAL database. Prefer a separate research machine. The tool opens the
existing file in read-only mode with query_only; it does not import app config,
connect to the production database, or start a recorder. Ordinary 09:15–15:30
IST bounds are used, not a certification of holiday/special-session schedules.
Saved counts are observations, not simultaneous roster coverage. Option
provenance excludes REST display captures. Saved alert timestamps are
persistence/evaluation timestamps, not Telegram delivery times; lifecycle
states are the latest persisted states. Price outcomes are source-ordered
persisted spot observations, not a reconstructed arrival tape or option P&L.
A missing row or no saved BANKNIFTY alert cannot identify the original
first-failure gate without original diagnostics. This export is deliberately
not accepted as exact evaluator frames. An authoritative capture of every
evaluation boundary, including restore/roster state and blocked transitions,
is still required for complete runtime parity.


## Bounded evaluator input capture and synthetic benchmark

`EvaluationFrameCapture` is an explicit dependency-injection research hook for
`IVEarlyEntryAlertEngine(..., frame_capture=capture)`. It is not enabled by
normal runtime construction. It records the supplied sampler rows, spot,
evaluation timestamp and numeric policy to an immutable JSONL byte prefix.
Default bounds: 256 frames / 4 MiB; absolute bounds: 2,048 frames / 16 MiB.
No disk write, network access or recorder thread is performed by the hook.
Serialization cost exists only when opted in. `seal()` returns the captured
bytes to the controlled harness for explicit offline export; dropped frames
and capture errors invalidate completeness. It cannot capture a prior session
retroactively. It excludes pre-orchestrator gate failures and restored sampler
history and does not certify exact runtime parity. Do not treat a partial
capture as a complete input tape. Existing replay uses the fixed per-index
policy; compare the captured policy before using those frames.

A synthetic full-roster, steady/no-signal benchmark can be run off-market on
a research machine:

```bash
PYTHONPATH=backend python backend/benchmarks/iv_decision_replay.py --frames 1200
```

This includes 26 NIFTY and 22 BANKNIFTY observations per cycle and reports
actual measured evaluator latency and process CPU for that run only. It is
not a worst-case signal-publication benchmark or a production load guarantee.


## CI decision benchmark gate

Integration Tests now run the 1,200-cycle-per-index benchmark twice: steady
inputs and controlled bullish/bearish pressure bursts after warm-up. The
benchmark asserts exact per-index accepted direction counts and outbox totals,
and uploads measured latency/CPU evidence. It runs against a private in-memory
database under a 180-second process timeout. No arbitrary machine-dependent
latency threshold is claimed as production certification. Captured policies
must match the replay's fixed per-index rules exactly when supplied.


## Momentum reversal publication gate

An opposite qualified momentum candidate now requires a newer actual spot
beyond the previous same-session same-index/expiry momentum corridor:
bearish below the prior low, bullish above the prior high. An unchanged
or inside-range spot yields OPPOSITE_PRESSURE_PRIOR_SETUP_ACTIVE; missing
or out-of-order evidence yields REVERSAL_EVIDENCE_UNAVAILABLE. The prior
event is invalidated in the same transaction as the accepted new alert.
There is no new elapsed-time cooldown or tick-age filter. This first gate is
limited to IV_VOLUME_MOMENTUM production publication; OI-wall cross-strategy
arbitration and multi-writer directional serialization remain separate work.
Synthetic benchmark now tests three scenarios: steady, opposite pressure
without a break, and opposite pressure with a boundary break. This is a
conservative structural invalidation rule, not a calibrated reversal predictor.


## Cross-strategy direction serialization

Both momentum and OI-wall candidates emitted by the orchestrator carry an
explicit publication guard. The latest accepted lifecycle for that index and
expiry governs opposite entries across both strategies. A prior OI-wall uses
its actual stored wall strike, not a guessed consolidation range. The gate
uses source-order evidence and no fixed waiting period. Two stable per-index
lock keys in the existing cooldown table serialize guarded writers on SQLite
and PostgreSQL, including initial insert races. These keys are not contract
cooldowns and do not authorize a signal. Direct legacy store callers without
the production guard remain unchanged. Independent lifecycle maintenance and
in-flight notifications are not serialized by this publication lock; older
same-direction historical events are not bulk invalidated. The new concurrency
test exercises two SQLite writers, not a production PostgreSQL load test.


## Outstanding opposite setup lifecycle

A latest invalidated event must not hide an older still-active opposite
setup. Qualified publication checks all same-session/same-expiry opposite
active momentum/wall events (bounded at 256; overflow fails closed). Every
stored boundary must be crossed by a newer actual spot observation before
any prior event is invalidated. The new event, skipped unclaimed outbox
notifications and prior invalidations commit atomically. The accepted event
and its outbox include directional_reversal_evidence with the exact spot
source timestamp, prior event IDs and crossed boundaries. This conservative
policy may delay an early reversal when multiple outstanding setup
boundaries differ; it is not a validated prediction model.


## Source-order reversal evidence

Compare the incoming authoritative spot source timestamp with the previous
setup's stored spot source timestamp, not with its local evaluation clock.
Delayed but advancing source events remain eligible. Equal, regressing,
future and invalid provenance remain blocked; legacy events without a
stored source timestamp retain the conservative local-time fallback.
Accepted reversal evidence records the prior spot source timestamp.
The synthetic benchmark also asserts publication on the first eligible
pressure frame (zero synthetic frame delay). This is not an end-to-end
latency or real-market early-entry accuracy measurement.


## Futures positioning and basis shadow evidence

Read the nearest shared futures OI from the existing adapter (quote-source
timestamp only; independent OI change time is not known). Two bounded
per-index states compare distinct changed OI observations and their observed
prices/basis; contract/token/session changes reset the baseline. Duplicate
or regressing source identities are not treated as fresh OI changes. Missing
OI clears the baseline. Delayed observations are not rejected solely for age.
Asynchronous spot/futures pairing is explicitly diagnostic, not proof of
synchronous executable basis. Existing IV publication conditions remain
unchanged: shadow ALIGNED/OPPOSED/MIXED/UNAVAILABLE is not a gate.
Runtime exposes the evidence in spot_future_basis and on accepted alert
metadata, including warning and evaluation diagnostics. Offline replay
without futures context reports unavailable; historical outcome validation
and live OI provenance/coverage remain pending.


## AI research input contract (not a trained model)

Controlled frame capture now includes the point-in-time futures shadow
context. Offline replay checks source timestamps, underlying/expiry identity,
observed price and OI deltas, and derived positioning/basis consistency.
This verifies internal consistency, not external broker authenticity.
The replay event exposes a whitelisted research_features dictionary
separate from subsequent outcomes. Missing values remain null. The feature
population is accepted alerts only, so it supports meta-labeling research
on accepted signals, not measurement of missed moves or overall recall.
No training, scoring or strategy authorization is enabled. A later model
must use real captured sessions, purged chronological validation by session,
held-out calibration, and separately evaluated rejection/coverage/lead time.
Do not train on the synthetic CI benchmark or claim live accuracy from it.


## Opt-in qualified candidate outcome research

Run the same private evaluator replay with `--research-candidates`.
The additional `qualified_setup_research` section captures existing rule-qualified
setups before publication ranking, with ACCEPTED, STORE_REJECTED, RANKED_OUT,
CONFLICT and PUBLICATION_BLOCKED decisions. The default replay remains unchanged.
Normal runtime does not configure the observer. No production data collection,
DB write, AI inference or publication authority is added.

Separate whitelisted point-in-time features from decision metadata and observed
outcomes. For each verified in-session decision reference, count only later
distinct spot source observations strictly after evaluation time. Record signed
move, maximum adverse/favorable excursion in basis points, first nonflat direction,
and elapsed seconds after 1/3/5/15/30 observations. A short or unavailable tail
is censored, never assigned a negative label. These horizons are not live
freshness rules. The 20,000 candidate bound fails the research export rather than
silently truncating it. Repeated same-episode or same-frame candidates are
correlated; do not randomly split or treat them as independent training examples.
Do not use publication decisions, event IDs, or outcome fields as model features.

This is qualified-candidate coverage, not all rejected condition-level setups:
the wall engine still stops at its first qualified wall per side, and pre-engine
gates, unqualified conditions and independently defined missed moves remain
unmeasured. Real complete session captures, historical chart features,
episode grouping, directional risk barrier calibration and chronological
validation remain required. Synthetic tests establish mechanics only.


## Pre-session daily/weekly chart intelligence (offline)

Use `--research-candidates --chart-history /path/to/chart-manifest.json`.
The optional manifest contract `iv-eod-chart-history-v1` contains:
- source `NSE_AUTHORIZED_EOD` (declared; external authenticity not certified);
- for_session (same replay date), coverage_start (at most 120 calendar days before);
- as_of_ns (actual snapshot availability before market open and first frame);
- expected_sessions (explicit verified exchange trading dates, ascending,
  including holidays/special-session handling from the provider calendar);
- rows keyed by completed prior session, each with actual available_at_ns
  and indices containing NIFTY/BANKNIFTY open/high/low/close.

No inferred availability timestamps, current-day daily bar, guessed holidays
or synthesized missing observations. Availability must follow 15:30 IST on
the source date and not exceed the snapshot cutoff. This is a conservative
input schema for ordinary EOD research, not certification of special-session
closing times; sources must supply completed observations. The current rolling
30-day history has no per-row availability manifest and is not automatically
converted. Supply an independently verified archive instead.

Compute previous day and fully covered previous calendar-week OHLC, previous
five observed consecutive expected sessions' close change, weekly close change,
confirmed daily pivots with two completed neighbours each side in the latest
ten sessions, nearest support/resistance and normalized price distances.
Missing expected sessions leave the affected features null; absent pivots
remain null. Week completeness means complete relative to the supplied calendar
manifest, not an independent exchange-calendar verification. The context is
precomputed once per replay session; per-candidate projection has constant
size. Chart features are separate from future outcomes and decisions, use the
same verified observed spot reference as qualified outcome research, and do not
alter original evaluator results, notifications, or runtime. No production
model, collector, or chart-data download is enabled. Real coverage remains
unverified.


## Explicit directional-risk and strong-move target policy (offline)

Use `--research-candidates --label-policy /path/to/policy.json`.
The policy contract `iv-directional-risk-policy-v1` contains `indices` with
separate NIFTY and BANKNIFTY dictionaries. Each specifies early_horizon
(1/3/5/15), strong_horizon (5/15/30, greater than early), adverse_bps,
favorable_bps and strong_bps (positive finite values, strong > favorable).
No default thresholds are provided: select and freeze these using research
training periods only, not held-out sessions. These are price barriers and
distinct observed source-update horizons, not live freshness rules.

Each qualifying setup gets independent early_adverse_target and
strong_move_target labels. Observed early adverse barrier crossing remains a
risk failure even if favorable movement came first or price later rallies.
Small favorable and flat moves without an early adverse crossing are not
risk failures once the early horizon completes. Early and strong outcomes
can both be positive. Record first barrier order and exact observed hit
identities. Missing reference/short tails are censored (null), except an
already observed positive hit is conclusive. Labels are spot outcomes, not
option returns, and sampled spot evidence can miss between-observation moves.
For training, use complete-horizon cohorts or explicit censor-aware methods;
do not naively mix incomplete positives with complete negatives.
No target, hit timestamp, decision reason or event ID is a model feature.
Policy and labels are optional, offline only, and never authorize alerts.
Real data, episode grouping, leakage-safe validation, threshold calibration
and trained-model comparison remain pending.


## Multi-session chronological model dataset assembly

Export individual bounded replay reports with both chart and label policies,
then run (on copied files, not the market-data host during trading):

```bash
PYTHONPATH=backend python -m app.scanner.iv_skew_flip.alerts.research_training_data \
  /research/reports/*.json --train-end YYYY-MM-DD --calibration-end YYYY-MM-DD \
  --embargo-sessions 1 > /research/training-dataset.json
```

The assembler requires consistent feature/label contracts, one unique report
per session, a single frozen label policy and explicit chronological cutoffs.
It excludes the first configured supplied sessions in calibration and test as
an embargo (not proof of complete exchange calendar coverage). The minimum
two supplied sessions per partition is a structural test, not adequate
statistical sample size. Both targets must have complete horizons. Correlated
overlapping label intervals share a group and total sample weight one per
index/session, preserving rows rather than dropping accepted alerts. Do not
use group, sample weight, decision, source timestamp, outcome, or candidate ID
as prediction inputs. Evaluation of hypothetical suppression must preserve the
accepted-alert baseline; rejected candidates are not historical executed trades.
Strict numeric/categorical feature allowlists exclude free diagnostic text.
Reports include per-index class counts, censored counts and chart coverage.
The minimum-coverage gate is not production readiness, source authentication
or an accuracy test. Actual model fit, independent calibration, walk-forward
comparison and verified real session coverage are still pending.


## Standalone offline model training (research candidate only)

On a separate research environment with Python 3.11, not the backend venv:

```bash
python3 -m venv /research/iv-ai-venv
/research/iv-ai-venv/bin/pip install -r backend/research/iv_ai/requirements.txt
/research/iv-ai-venv/bin/python backend/research/iv_ai/train_iv_models.py \
  /research/training-dataset.json --output /research/iv-ai-candidate.json
```

The trainer fits Logistic Regression and deterministic single-thread LightGBM
for each index and each of the two targets (eight candidate estimators).
Fixed features, missing indicators, categorical encoding, train-only median
imputation and train-only weighted scaling prevent fitting from held-out data.
Correlated samples retain their normalized group weights. Minimum engineering
coverage: 30 training sessions, 100 groups per index, 20 distinct positive
and negative groups per target; these are provisional safety minima, not
statistical adequacy or accuracy certification. The trainer checks partition
dates, group weights and complete binary targets. It deliberately never reads
calibration or test rows and does not tune thresholds. The assembler still
requires independent real-source coverage checks before use.

Artifacts are JSON with logistic parameters and LightGBM native model text,
not pickle; exact dependency pins, training hash and model text hashes are
recorded. No live loader, production registry or automatic activation exists.
The dedicated CI job uses only synthetic fixtures to test fitting, serialization,
and held-out-row independence, not trading performance. A calibration/selection
and untouched-test evaluation command remains separate work.


## Offline probability calibration and frozen holdout comparison

In the same isolated research venv, run two separate commands:
```bash
python backend/research/iv_ai/validate_iv_models.py calibrate dataset.json candidate.json --output frozen.json
python backend/research/iv_ai/validate_iv_models.py evaluate dataset.json candidate.json --frozen frozen.json --output heldout.json
```
The calibration period is split chronologically into sigmoid fit and model/
threshold selection, with one supplied-session embargo and at least five
sessions per subpartition. The untouched test needs at least ten sessions
per index/target. Both use minimum class/group coverage checks. Nonmonotonic
calibrators are rejected; raw and calibrated Brier/log-loss are reported.
The risk threshold is selected only on the calibration selection period from
a fixed grid, minimizing adverse rate subject to retaining >=85% of safe
and safe-strong baseline alerts and >=50% of all baseline alerts. Require
>=2 percentage points lower adverse rate, >=30 baseline alerts, and observed
safe/adverse/safe-strong examples. These are provisional research gates, not
calibrated live defaults. Strong-move model selection uses Brier/log-loss.
The test command uses the frozen model/threshold without retuning; hashes
bind model and calibration data. Do not repeatedly tune from test outcomes.
Suppression is evaluated only on originally accepted alerts with complete
horizons. This does not reconstruct downstream lifecycle state, quantify
true missed market moves, or guarantee statistical significance. Session-block
confidence intervals, sequential walk-forward evaluation, actual data and
live shadow validation remain required. All artifacts deny activation.


## Paired session-block uncertainty and development walk-forward

Held-out evaluation now also reports paired moving-block bootstrap intervals
(2,000 deterministic resamples, blocks of three supplied sessions, minimum
20 sessions with baseline alerts). Baseline and filtered counts are resampled
together, preserving within-session correlation and zero-alert days. Undefined
replicates fail the statistical gate. Four per-index metrics have nominal
Bonferroni-adjusted 95% family coverage; this is not simultaneous certification
across indices/folds, nor a guarantee under nonstationary market conditions.
The lower bounds must meet the same provisional adverse-reduction and
retention criteria as the point estimates. Direction and strategy subgroup
point estimates and daily counts help inspect concentrated effects.
No live authority is granted, even if the research gate passes.

```bash
python backend/research/iv_ai/walk_forward_iv_models.py dataset.json --output walk-forward.json
```

The walk-forward command uses development sessions only, never outer test rows.
Fixed expanding training windows (at least 30 supplied sessions), 11-session
calibration, one supplied-session embargo on each boundary, and disjoint
20-session evaluation blocks. Require at least two folds, maximum eight.
A blocked fold is reported, not replaced. The output keeps fold-level
statistics and hashes and never activates models. These provisional design
choices require actual coverage and independent validation. This is not full
counterfactual lifecycle replay, false reversal causality, or a missed-move
audit. Do not use synthetic CI or repeatedly inspected holdout outcomes as
evidence of market accuracy.


## Dedicated shadow inference service foundation

The standalone `shadow_iv_worker.py` loads root-owned, non-writable,
operator-pinned model/frozen JSON artifacts once per child lifetime. It
verifies model binding, feature contract, native model hashes and calibrated
probabilities, and echoes exact setup, expiry, source/decision identity and
feature digest. Only shadow hypothetical veto and probabilities are returned;
signals_allowed and activation_allowed are always false. No age rejection.

`shadow_service.py` reuses the existing authenticated Unix IPC and supervised
spawned worker, but runs as its own service and uses a different socket,
identity, cgroup and virtualenv. The supplied
`deploy/systemd/algo-iv-ai.service.example` is NOT installed automatically.
Explicit IV_AI_SHADOW_ENABLED=1, distinct client UID/cgroup, worker cgroup,
and pinned IV_AI_MODELS_PATH/IV_AI_MODELS_SHA256/IV_AI_FROZEN_PATH/
IV_AI_FROZEN_SHA256 are required. Pins are hashes of exact file bytes; use
trusted locally produced artifacts only. Model hashes are integrity checks,
not signatures or proof of market accuracy. The worker admits one outstanding
job using the existing supervisor watchdog, bounded messages/results, two
child restart attempts, 25% core quota and provisional 512 MiB cgroup and
address-space budgets. The service itself has bounded restart limits.
The 512 MiB limit is a conservative initial engineering cap; native-library
virtual memory and cold-start latency must be measured on the actual VPS
before any enablement. Failure leaves this service unavailable, not the feed.

No live caller, deployment hook, Telegram integration, order authorization
or automatic model selection is added. Existing IV runtime and Model IV
analytics service remain unchanged. Synthetic parity and invalid-identity
tests run in the research CI environment. Real cgroup/IPC startup, cold/warm
latency, crash recovery, overload, resource measurements and end-to-end
client identity matching remain required before live shadow wiring.


## Opt-in IV runtime shadow bridge

`IVAIShadowLane` is an explicitly injected runtime collaborator. Default
construction passes None: there is no automatic environment activation,
new broker subscription, training, file read or prediction on the refresh
path. Offer only already durably accepted candidates, after store admission.
The optional bridge uses a nonblocking lock and four-item bounded queue;
all feature projection, chart lookup from a prevalidated in-memory session
manifest, hashing, submission and result polling run on its own thread.
A single outstanding job is polled without resubmission. Failure, overflow,
missing chart coverage, mismatched setup/source/model/digest, or unavailable
service cannot change any native alert or notification. Stop is bounded and
a still-alive old thread prevents overlapping restart. The bounded 32-result
ring is a research snapshot, not persistent evidence or an authorization
cache. No new time-age eligibility gate is introduced.

The bridge requires explicit construction with a ChartHistory for the target
session, a dedicated UnixAnalyticsClient for the IV AI socket and exact frozen
model digest. It does not load or rotate manifests automatically. Snapshot
is available to the explicit owner; there is no UI/API publisher or durable
outcome join yet. Only accepted alerts are sampled, not all rejected setups.
Real model artifacts, off-market resource/IPC tests, verified daily/weekly
coverage, producer identity setup, and durable live shadow outcome collection
remain required before an actual live pilot. Existing default runtime remains
unwired.


## Controlled policy review (no live veto)

`shadow_policy_review.py` joins bounded shadow snapshots to the complete
accepted baseline of a matching replay report with chart features and labels.
It verifies original event/setup/source/expiry/decision identity, feature
digest, frozen model and risk threshold, exact feature parity and duplicate
consistency. Missing predictions retain the original native alert; strong
move probability cannot override the primary risk target. Record queue and
bridge elapsed time on shadow results, not tick age. Only complete outcome
cohorts enter comparisons; censored and missing predictions remain visible
in coverage accounting. Ring snapshots can be incomplete; no presumed
successful prediction for missing events.

```bash
python backend/research/iv_ai/shadow_policy_review.py replay.json candidate.json frozen.json snapshot.json --output policy-review.json
```

Only post-admission hypothetical decisions are produced. Neither this review
nor the bridge can veto or delay a live alert, issue orders, or use a previous
setup's prediction for a new one. A snapshot from a production database is
not interchangeable with replay merely because event IDs match. Durable
prospective outcome capture, authentic session evidence, complete coverage,
counterfactual lifecycle evaluation and measured pre-publication feasibility
are still blockers. Do not enable live suppression from this report.


## Production readiness inventory (not a certificate)

```bash
python backend/research/iv_ai/production_readiness.py --output readiness.json
# Optional evidence: --dataset dataset.json --models candidate.json
# --frozen frozen.json --heldout heldout.json --walk walk-forward.json
```

The read-only report distinguishes missing, failed and passing supplied
offline checks. It binds the train, calibration, test and development
artifacts to the same dataset via hashes, validates exact fixed fold plans,
and requires both index risk gates and strong-model evaluation. Older
heldout/walk reports without the new partition hashes must be regenerated.
Even all offline checks passing is not proof of source authenticity, live
accuracy or deployment readiness. Production authorization is always false.
The remaining real-data, prospective durable shadow, prepublication,
counterfactual lifecycle, VPS resource, market-hours, recovery and exact-HEAD
CI/operator gates are explicit blockers. This command does not access the
VPS, install a service or modify native alert decisions.

The current shadow lane remains accepted-alert-only and post-admission.
The rolling result ring is not durable live outcome collection. It cannot
establish pre-publication safety. No live AI veto is implemented. Normal
backend dependencies, existing shared feed and order controls are unchanged.


## First real-data step: historical saved-evidence inventory

Run only against a closed, consistent offline SQLite backup (not the live
DB, and not a raw copy of an active WAL database). For example:
```bash
python backend/scripts/audit_iv_history_inventory.py \
  --sqlite-backup /research/iv-consistent-backup.sqlite \
  --start 2026-09-01 --end 2026-12-11 > /research/iv-history-inventory.json
```
The dates and path are examples, not claims about available production data.
The inventory has no application imports or broker/network access. It uses
one read-only immutable transaction on the closed copy, rejects SQLite
sidecars or detected file changes, and limits the date range to 400 calendar
days. It counts per-index explicit WS provenance, valid native-IV/OI/volume
joint rows, regular-session minute coverage, expiries and saved entry/conflict
counts. Legacy unknown rows and REST captures remain distinct. Dates with no
evidence do not establish holidays. No exchange calendar, authentic source,
complete chain/ATM roster, exact evaluator frames, futures or pre-session
chart provenance is inferred. A day with some spot and joint option evidence
is not a training-ready session. This is a first-pass coverage inventory;
follow with verified complete evaluator tapes and chart manifests before
training. No changes to the live runtime or deployment.


## Controlled durable evaluator-prefix capture

DurableEvaluationCapture is an optional single-producer collaborator for
the existing engine frame_capture injection. Explicit off-feed owner starts
it for one session and closes after all offers quiesce. Only bounded frozen
sample references are offered with a nonblocking lock. JSON conversion,
exclusive file creation, writes and fsync run in a dedicated writer thread.
Queue capacity eight, max 50,000 frames, default 64 MiB, hard 256 MiB tape
bound. No production retry on overflow or contention. The seal records
written bytes, SHA256 digest, offered/dropped/written counts and lossless
prefix status. Missing or invalid seals and failed writes are not usable
coverage evidence. No automatic runtime attachment, activation, rotation
or retention policy. Thread CPU and storage are not independent cgroups;
production performance testing, seal verification, crash recovery, full
roster history and complete-session coverage remain required. No claim of
full runtime parity or training readiness. Owner must provide immutable
per-evaluation inputs and a trusted offline output directory.


## Independent research tape receiver (disabled pilot)

An optional IsolatedResearchCapture collaborator uses a bounded eight-frame
queue and dedicated producer thread to send sequence-numbered evidence over
the existing authenticated Unix seqpacket transport to a SEPARATE
algo-iv-research service. No filesystem IO or serialization on offer.
One-way submission is kernel admission only, not a durable ACK. The receiver
writes exclusive per-session/generation files, tracks sequence gaps and
requires a matching explicit finish with total offered count for a seal.
Later session dates rotate an unfinished prior tape without falsely sealing
it. Crash prefixes are never appended or promoted on restart. No automatic
deletion. Defaults: 64 MiB per tape, 1 GiB application directory budget,
512 MiB free-space reserve, 256 files maximum. These are application bounds,
not filesystem quotas; external writes, disk allocation overhead and
filesystem quota enforcement require deployment verification.

The example systemd service has a distinct identity, socket and state
directory, CPUQuota 15%, MemoryMax 128M and low IOWeight. It is not installed,
started or wired by ordinary runtime startup. Explicit owner must provide
trusted immutable frames, a UnixAnalyticsClient with 64 KiB packet bound,
a new capture for each session, and quiesce offers before explicit close.
The receiver requires enabled=1, exact authorized client UID/cgroup and
a dedicated non-root identity. No broker/API/DB access in this code.
Producer-thread CPU/IPC overhead, actual cgroup/disk behavior, socket
authentication, restart/rollover, loss accounting, seal verification and
complete runtime coverage still need real acceptance. A lossless offered
prefix is not a complete session, nor a training-ready dataset.


## Verified isolated tape admission

Use the strict replay option on a closed copy of the recorder tape and its
matching seal:

```bash
PYTHONPATH=backend python -m app.scanner.iv_skew_flip.alerts.replay /research/DATE-GENERATION.jsonl \
  --verify-isolated-tape --research-candidates --chart-history /research/chart.json \
  --label-policy /research/labels.json > /research/replay.json
```

This validates exclusive tape identity, bounded seal accounting, zero missing
or gap counts, strict JSON keys, the original captured evaluation policy,
frame order and same-session scope. Digest/size/count are checked in a first
streaming pass and again on the same descriptor during replay. A changed
file or incomplete iteration invalidates the report. Per-index regular
minute coverage, live minute coverage, expiry and distinct source-spot
counts are descriptive only. The verified seal authenticates neither the
exchange source nor session completeness or historical runtime roster.
Unsealed crash prefixes and lossy tapes are rejected in strict mode.
Ordinary unverified replay remains available for controlled research; it
does not certify training readiness. Producer frame-limit exhaustion no
longer permits an explicit finish to promote the truncated capture.
Actual source completeness, external calendar, chart coverage, rotation
ownership, persistent live activation and performance remain unverified.


## Automatic research-session lifecycle (explicit opt-in)

ResearchSessionLifecycle is an optional owner for IsolatedResearchCapture.
It receives an explicit bounded chronological list of regular trading-session
dates from the operator (no guessed holiday calendar or special-session
support), and opens a new producer generation inside 09:15–15:30 IST.
It closes and fences the prior generation before rotating. One attempt per
session within an owner lifetime; same-day failure is not retried against
an uncertain tape. A stuck retiring producer cannot be replaced. The
lifecycle thread owns startup and close; the evaluator only offers to the
current generation with a nonblocking lock. Off-session and contention
skips are counted, not native tick rejections. No durable ACK is inferred
from a submitted finish. The separate recorder retains unsealed crash
prefixes; independent tape verification still required.

IV runtime accepts an optional research_capture collaborator and starts/stops
it independently of native feed resources. Default None, no automatic
environment wiring, no systemd install or deployment. Explicit owner must
supply a trusted calendar, a dedicated Unix IPC client factory and ensure
recorder identity, socket availability and storage budgets. The lifecycle
does not certify full session coverage (startup gaps and skipped offers may
exist), restart across process lifetimes, disk quota, real performance or
training readiness. No ML or network dependency added to native feed.


## Consolidated readiness: strict dataset admission

For the real-evidence research cohort, add --require-verified-tapes to the
research_training_data command. It requires lossless verified tape evidence
from replay, matching per-index frame totals, distinct tape digests and
375 observed regular-session minute buckets on BOTH indices. Live frame
and spot-update presence are reported, not proof of continuous coverage.
This is a conservative ordinary-session coverage gate, not a live tick
freshness rule; special sessions are not supported by this option. It
checks supplied reports for internal consistency only and cannot authenticate
their source or prove exact evaluator/roster parity. Synthetic fixtures do
not establish market accuracy. The default research-only mode is unchanged.
The dataset still explicitly denies training readiness and source
authenticity certification. Real artifacts and independent acceptance
remain necessary.

Fixed missing spot identity in valid WARMING market structure before the
first completed bar. This preserves outcome-reference evidence without
inventing support/resistance or altering native decision policy.


## Elapsed-time accepted-alert outcome audit

The replay additionally emits `elapsed_outcome_audit` for 10, 30 and 60
elapsed seconds from the actual evaluator decision time, using that frame's
observed spot as reference (not a candidate's earlier source price or
Telegram delivery time). Only strictly later distinct regular-session spot
source observations enter the outcome. The endpoint is the first observed
spot at or after the requested horizon, within a fixed two-second offline
coverage allowance. Missing or wider endpoint gaps are censored, not losses
or successes. Signed movement, observed MFE/MAE through the actual endpoint,
endpoint delay and number of observed updates are reported separately from
the existing update-count horizons. Sparse frames cannot prove the true
intrahorizon extremes or real buying aggressor identity. This measures
accepted replay alerts only, not all missed moves, false-alert rates,
execution P&L, or production accuracy. No live freshness gate, signal
threshold, runtime worker or broker request is changed.


## Independent observed-move inventory (opt-in)

Add `--move-audit-bps 10` to the existing replay command to inspect a
research-only displacement barrier (10 bps is an example, not a calibrated
default). Each index is evaluated in nonoverlapping 60-second windows
anchored at the first observed spot. A window is censored if the supplied
spot tape does not bracket its end or an observed interval exceeds five
seconds. Within covered windows the first sampled crossing in each
direction is identified independently of the scanner. The first accepted
same-direction replay decision inside that window is matched as before,
at, after the crossing, or no matched alert. Both directions can cross
in a whipsaw window. Boundary selection is an explicit research choice;
these are not all market moves, true move onset, aggressor identity,
Telegram delivery timing or certified false-negative rates. No live
calculation, score, freshness restriction or alert decision is changed.


## Sampled liquidity refill diagnostics

The early Futures evidence reports per-direction same-price displayed opposing
depth changes across the existing three/four source observations. Increasing
or unchanged opposing depth with traded cumulative-volume growth, a reached
touch and stalled directional price is a possible refill/persistence pattern.
A subsequent same-level depletion is a possible release, not proof of
absorption, execution, or future direction. Changed touch prices are not
compared as same-level depth; book-only changes without volume are separate.
No new gate, score, history window, broker request or alert authority is
introduced. Existing joint-entry depletion and other conditions remain
mandatory, and native fallback is unchanged.


## Joint-entry opposite-option counterflow guard

A qualifying joint early IV/Futures momentum candidate now inspects the
opposite same-strike option's actual sampled premium and source-interval
volume rate. A conflict needs overlapping observed change intervals,
at least 2.5x the opposite leg's own prior rate, rising LTP at/through the
previous ask and above current bid, supportive quotes, existing 2x spread
quality and relative premium progress at least as strong as the target.
This provisional conservative guard applies only to otherwise qualified
joint candidates; explicit conflict is WATCH, including the short joint
lane. Missing/ambiguous opposite participation is not a veto. Standalone
native IV and OI-wall rules are unchanged. Interval overlap is evidence
attribution, not a maximum tick age or arrival-time limit. Sampled trade
direction is inference, not execution-side proof; forward replay is
required to establish effects on false alerts and missed moves.


## Adjacent-strike trade corroboration

Already-qualified joint momentum candidates carry diagnostic evidence for
one exchange strike on either side of their qualified strike. Each active
neighbor leg is evaluated against its own two prior observations: identity,
source ordering, native IV provenance, source-interval volume expansion,
traded premium progression, quote support and spread quality. Aligned and
opposing participation are reported separately, not scored. Missing or
nonoverlapping evidence does not delay or veto an otherwise qualified
entry. This uses only existing in-memory observations, not a new feed,
history lookup, or independent trade authorization. It does not establish
institutional flow, strike migration across time, or calibrated accuracy.


## Adjacent strike participation migration

Qualified joint entries now carry a separate migration diagnostic using four
distinct existing source observations (three prior and current) per active
same-side leg. Both adjacent legs must have same-session and same-expiry
identity-valid histories, and both comparison intervals must overlap.
A sampled shift is reported when one previously confirmed leg loses actual
volume/premium confirmation and the other gains it. Missing history, retired
legs and quote spread deterioration alone cannot establish a transfer.
Moneyness uses the same evaluation spot reference for both absolute strikes;
ATM rotation alone does not establish migration. No persisted tracker,
additional history query, live gate, score or new broker request. These
observations do not prove a trader transferred positions, or measure all
pre-entry/reversal transitions; only qualified joint candidates are enriched.


## Pre-move directional pressure transition

The validated four-source Futures window now reports the preceding
three-source pressure direction against the current three-source direction.
The preceding calculation uses its own last spot, not a later observation.
This is a reconstructed evidence transition, not proof that the previous
live evaluator actually ran or that a reversal will follow. Three source
points remain sufficient for joint entry; the transition is diagnostic only.
The existing 4 bps no-chase cap now also applies to the latest interval:
a large latest directional move must not pass merely because an earlier
opposite move cancels it in the net displacement. This is a provisional
joint-early-lane guard, not a minimum price move or tick freshness gate.
Standalone native fallback and strong-opposition consensus remain unchanged.
No new feed, worker, data fetch, score or persisted state.


## Native IV and evaluator input latency attribution

Native IV chain diagnostics now report the last monotonic scheduler
reservation lateness relative to the previous request's cadence deadline.
The initial reservation has no finite deadline. This is a local scheduling
measurement, not exchange publication latency; request duration and capture
interval remain separate. The reservation count is scoped to the current
status/roster generation and may reset on roster replacement.

The native evaluator reports paired capture-to-sample, option-source-to-sample
and sample-to-evaluation intervals with known/unknown counts and extrema.
Only ordered source/local sample/evaluation clocks enter a measurement.
A missing or future timestamp is unknown, never fabricated as zero delay.
These are observed input intervals, not necessarily causal queue durations;
the native IV clock is a local REST capture clock. Existing evaluation and
Telegram attempt metrics remain separate. No change to REST cadence, signal
conditions, tick acceptance, order authorization or transport ownership.


## ATM rotation preflight reservation recovery

A roster generation can change after the serial native-IV worker reserves a
cadence slot but before it starts its REST request. If preflight rejects that
exact unused reservation, restore the previous deadline for the still-active
index/expiry (or remove the initial reservation). This does not refund issued
requests, overwrite a later reservation, or resurrect an expired roster's
cadence. Existing strict generation fencing of in-flight responses and
exact-identity retained IV values remain unchanged. The next due request
uses the current roster through the normal serial scheduler; no parallel
request or forced retry is added. A genuinely delayed in-flight response
still consumes its original cadence slot. No age-based eligibility change.


## Pair-local native IV continuity

Native IV pair coverage is reported separately from quote coverage: complete
native pairs, incomplete native pairs, and strikes missing a quote leg.
Replay counts frames with partial native coverage separately from frames
with no complete pair. The actual existing pair-local evaluator remains
responsible for all entry conditions; a missing IV on another strike is
not a chain-wide gate. A duplicate token or strike/side in a live sample
is ambiguous: isolate its affected strike(s) rather than silently choosing
one leg by dictionary insertion order. Other unambiguous strikes remain
eligible. Full-chain model/readiness and the runtime's partial-quote ATM
requirement are unchanged. Missing IV is not filled from display samples,
and no new age-based rejection, request or worker is added.
