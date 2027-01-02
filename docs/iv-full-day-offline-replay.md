# Manual IV full-day historical replay (research only)

This adds a detached source adapter and manual CLI around the existing
`IVEarlyEntryAlertEngine` and `AlertCooldownStore` via `alerts.replay.replay_frames`.
It does not change any live scanner, recorder, signal threshold, broker socket,
subscription, API, Telegram, service or deployment workflow.

## Input modes

* **Recorded IV SQLite + Shared Runner futures journal**: closed copies of
  `iv_option_observations`, `iv_spot_observations` and `data_catalog`. Each
  observed sampler cycle is reconstructed using its recorded sample timestamp;
  latest recorded quote per token within that cycle, actual spot received at
  or before the cycle, and actual futures with recorded receive clocks and
  payload hashes. REST-display and unknown-provenance rows never become native
  IV. No current contract lookup, no model IV substitution, no forward-filled
  option rows, no synthetic cycles. Source conflicts and ambiguous expiries/
  futures identities fail closed. Recorded IV units are percentage points.
  Independent native receipt verification remains necessary for provenance.
  Native pair coverage, causal spot/futures, and regular minute buckets are
  explicit. Even if all 375 buckets are observed, this is **PARTIAL_REPLAY**:
  original evaluated roster, pre-evaluator blocked cycles, exact scheduling,
  restored warm-up and complete native receipt lineage are not reconstructable
  merely from saved rows. Per-minute presence is not tick completeness.
* **Original evaluator tape + seal**: reuse existing strict verifier, pinned
  tape and seal and current evaluation policy. This proves integrity of the
  offered prefix only, not original full runtime parity. Results are labelled
  `VERIFIED_EVALUATOR_INPUT_REPLAY` (or partial for incomplete coverage).

Both modes execute real A/B rules together and preserve shared evaluator state,
cooldown and directional arbitration for the observed sequence. No manual signal
injection. Independent outcome audit uses actual later spot samples at 1/3/5/10/15
minutes and censors missing endpoints/path gaps (>5s). This offline observation
coverage rule is not a live freshness rule. Existing optional move audit accepts
an explicitly supplied research barrier with `--move-bps`; it is a sampled
60-second crossing inventory, not full-market recall or proven move onset.
Results are not option P&L or proof of Telegram delivery.

## Isolation and operator workflow

Prefer a separate physical research host. On a shared VPS, never run in the
market window or an exchange special session; check recorder/backup/idleness
before launching. No automatic backup, replay, recovery, deployment or timer is
added. The operator must provision an independent non-root `algo-iv-replay`
user/group, clean **separate checkout** at `/srv/iv-replay/code`, separate venv
at `/srv/iv-replay/venv`, detached copies at `/srv/iv-replay/input` and private
output at `/var/lib/algo-iv-offline-replay`. Files must be closed, single-link,
without SQLite sidecars, and independently SHA256 pinned. Use an authorized
consistent snapshot rather than copying an active WAL database. Do not supply
live credentials or active databases. Code/input/output must be on the verified
throttled block device and code/venv/input must be non-writable to the worker.
The root operator runs only the manual launcher, which clears inherited env,
uses an in-memory application DB, network namespace, restricted socket families,
read-only code/input, private scratch, fixed unit identity, CPUQuota=25% of one
core, MemoryMax=768M, no swap, TasksMax=16, idle I/O priority, 4 MiB/s read and
1 MiB/s write caps (systemd acceptance and actual block-device enforcement
required), time limit and market-open cutoff. The worker gets no access to
production /run or /opt; it does not import/start the backend application.
Cgroup/IO controls reduce contention; they cannot guarantee zero shared-host
interference. Verify isolation on the real host before use. Fail rather than
relax bounds; SQLite temporary sorts may hit scratch/memory limits on large
archives. Research host is preferred for large datasets.

Preflight only (replace placeholders after explicit date request):

```sh
sudo IV_REPLAY_EXPECTED_SHA=EXACT_REVIEWED_SHA IV_REPLAY_BLOCK_DEVICE=/dev/VERIFIED_DEVICE bash /srv/iv-replay/code/backend/scripts/run_iv_full_day_isolated.sh \
  --qualification-report QUALIFICATION_JSON --qualification-sha256 QUALIFICATION_SHA256 \
  --session YYYY-MM-DD --iv-db IV_COPY.sqlite --iv-sha256 IV_SHA256 \
  --futures-db FUTURES_COPY.sqlite3 --futures-sha256 FUTURES_SHA256 --index BOTH
```

After reviewing an eligible preflight, copy its exact report.json to a new
detached input filename and pin those bytes. Add `--execute --preflight-proof
PREFLIGHT_COPY.json --preflight-proof-sha256 PREFLIGHT_SHA256` only on explicit
operator instruction; without both proof arguments the worker refuses execution.
`--allow-partial` is a separate explicit decision for incomplete data and never
certifies parity. Set it during preflight as well as execution. For original
tapes replace SQLite arguments with `--tape DATE-GENERATION.jsonl --tape-sha256
TAPE_SHA256 --seal-sha256 SEAL_SHA256`. The matching .seal.json is mandatory.
No date defaults, and startup never automatically executes replay. The CLI
writes a unique staged JSON report and CSV signal timeline with signal source
and actual replay decision clocks, strategy, direction, IV change and volume
ratio, futures alignment, coverage, outcomes, code SHA and run ID. Existing
research replay reports include qualified candidate decisions and first-failure
counts. Incomplete inputs remain explicit. An interrupted job can be manually recovered as described in Batch 3 below.
The evaluator's internal mid-run scanner state is not serialized; an incomplete
evaluation is rebuilt chronologically from pinned immutable input.

## Acceptance remaining

Synthetic reader tests and production-evaluator integration test are included.
Real archive session completeness, native receipts, production-equivalent
runtime roster/restore lineage, exact-head CI, target systemd/cgroup isolation,
resource benchmarks and live-feed continuity are separate gates. No historical
trading-date replay is included in implementation acceptance. Existing live
500ms scanner gate and durable recorder FIFO/ACK/zero loss are unchanged; no
500ms historical materialization gate. No merge/deployment until review and
required checks pass.

## Batch 2 — enforced offline worker and independent session research

All CLI modes, **including preflight**, now require the actual dedicated
cgroup-v2 service and unprivileged user, rather than trusting environment
markers alone. The worker verifies kernel CPU/memory/swap/task/I/O caps,
no-new-privileges, active seccomp filter, loopback-only network visibility,
fixed independent roots and worker read-only access to inputs/code. It refuses
application dotenv files and checks output retention (2 GiB, with 512 MiB
per-run headroom), entry bounds, and free disk reserve (3 GiB plus report
headroom). No old reports are automatically deleted. These measured controls
are recorded in report metadata, but do not certify real VPS continuity or
rule out all co-host interference. Do not bypass a failed check.

For accepted signals, the report now includes per-index, per-strategy,
per-direction observed outcome summaries at 1/3/5/10/15 minutes, with observed
and censored denominators, directional spot points, MFE and MAE. Positive
fractions exclude censored outcomes; they are not option P&L or win rates.

With explicit research `--move-bps`, a separate post-evaluation audit forms
fixed 5-minute and 10-minute regular-session windows from independent recorded
spot observations (or the offered tape's spot observations). It inventories
first observed positive/negative displacement crossings independently of
notification generation, matches the latest same-direction accepted decision
up to 600 seconds before a crossing (also records the earliest matching
decision), or a decision at/after within the window. Missing anchor, endpoint,
internal gaps over five seconds, and partial session windows are censored.
Crossings in the two grids may overlap. This is observed crossing lead time,
not true market move onset or certified recall; no future information is fed
to the evaluator. No default threshold is inferred for research. These offline
coverage policies never change live freshness/eligibility.

Synthetic tests include complete regular-session minute coverage for both
index roster sizes (18,000 option rows, 750 futures rows) with bounded Python
reader allocations; that is not a measurement of production archive size,
actual evaluator peak memory or live latency. Production holdout data and
target cgroup/continuity tests remain separate gates.

## Batch 3 — durable job identity, manual crash recovery and reproducibility

Executed runs now have an exclusive job directory, a checksummed atomic
job ledger, a deterministic plan ID, and one final report directory. The plan
pins the exact code revision, session, ordered source names and SHA256 values,
selected indices, partial-data policy, explicit research barrier, optional
run label, Python version, and digest of installed package names/versions.
Version metadata is not a cryptographic verification of every dependency file;
the independent venv must remain immutable to the worker.

- Saved-row preflight may be reused after an explicit resume **only** with the
  identical plan and freshly verified detached input hashes. Original tape
  verification is repeated. Actual replay coverage must still equal preflight.
- Every 500 successfully consumed evaluator frames, the job writes a durable
  prefix count and SHA256 of canonical ordered frame inputs. If interrupted
  during evaluation, resume rebuilds the production evaluator from frame one
  and checks the prior prefix, preserving chronological warmup and cooldown.
  It does not deserialize private strategy-engine internals, skip prefix
  evaluation, or promise faster mid-evaluation continuation.
- After the evaluator and independent analysis finish, full input hashes are
  rechecked. Report and CSV are written to an attempt-specific stage, fsynced,
  and sealed with file hashes/lengths, plan identity, frame prefix, and a
  semantic result digest. Publication is one same-filesystem directory rename,
  followed by a durable job state update. A completed sealed stage or final
  result is reverified and recovered without repeating evaluation. An
  incomplete stage is retained for operator review; a new attempt uses a new
  directory. Nothing is automatically deleted.
- A semantic signature covers the accepted timeline, decision aggregates,
  coverage and observed outcome research, not random IDs or host performance
  timings. It is not proof of live runtime parity or byte-identical reports.

Use the same explicit operator command and the same arguments including
`--execute`, matching preflight proof and pins, adding `--resume` to recover
an existing job. A
different input, selected index, code revision, environment signature, barrier,
partial policy, or job label is a different job; resume refuses it. To run an
independent repeat for reproducibility (only on explicit request), use a
distinct `--job-label` value of lowercase letters, digits and hyphens, included
in both the new preflight and execution plan.
No service restart, timer, automatic recovery, live notification or replay
is enabled. Checkpoints are limited to the dedicated replay output directory;
the resource and off-market controls are unchanged.

Synthetic tests cover abrupt subprocess exit, durable prefix reconstruction,
prefix mismatch, shorter input, exclusive lock, corrupted ledger/artifacts,
sealed stage recovery, crash between publication and final ledger update,
incomplete stage retention, CLI resume semantics and semantic digest stability.
A production-evaluator synthetic integration test compares uninterrupted versus
interrupted-and-rebuilt accepted signal semantics. Target VPS filesystem,
power-loss behavior under real I/O, production archive resource usage and
live continuity still require separate acceptance. This is phase/prefix
recovery, not arbitrary scanner-state snapshot restoration.

## Batch 4 — source-aware minute evidence and measured worker resources

The original coverage counters could count the same causal but carried spot
or futures quote in successive sample minutes. They remain diagnostic
availability counters; new independent 375-bucket evidence distinguishes
the actual recorded source minute/receive minute from carried observations,
one-sided/native paired IV, same-minute native IV capture **and** option source
quote, roster size, and joint same-minute option/spot/futures evidence.
Reports include missing ranges as half-open minute offsets from 09:15 IST,
compact frame counts, observed source extrema, forward-source and frame gap
diagnostics, invalid/source-regression counts, OI/volume/premium/book
availability and native receipt reference coverage. Receipt reference format
or presence is **not** proof of native receipt content verification; the
actual content-addressed receipt files are not supplied by the SQLite row
itself. OI is not required to update every minute.

The full-session coverage gate now detects missing actual source minutes or
missing joint same-minute evidence instead of certifying a session from repeated
old quotes. Explicit `--allow-partial` continues to permit research with
incomplete coverage. The original evaluator frames are not rewritten or
filtered on the basis of these minute-level diagnostics. There is no new
live or offline per-alert freshness threshold. For original tapes the
independent detailed preflight is completed before evaluation, and verified
again during execution; the tape cannot establish raw receipt/arrival times.
The report clearly labels this as offered evaluator frame evidence only.

The isolated CLI now records its actual cgroup resource counters before
input checks and at the end of the attempt (before publication): elapsed
wall time, CPU and device I/O deltas, memory current/peak and process peak RSS,
memory events and throttle counters. Resource caps are rechecked; changed
limits, regressed counters or an OOM event refuse publication. These are
measurements of the offline worker, not production scanner latency or
live-feed continuity certification. A recovered already-published report
retains its original attempt measurement.

### Explicit synthetic reader stress benchmark (development host only)

`backend/scripts/benchmark_iv_replay_reader.py` creates a temporary fixed
synthetic date fixture, never reads a real archive or evaluates trading
signals, and accepts no trading date. It is not a production service or
timer; do not run the standalone benchmark on the VPS hosting the live feed.
Example on a development/research host with an existing scratch directory:

```sh
PYTHONPATH=backend python backend/scripts/benchmark_iv_replay_reader.py \
  --synthetic-research-host-only --cadence-seconds 1 --scratch /tmp/iv-test
```

Measured in the implementation development environment:

| Cadence | Frames | Option rows | Spot rows | Futures rows | SQLite bytes | Reader wall seconds | Process peak RSS including fixture |
|---|---:|---:|---:|---:|---:|---:|---:|
| 5s | 9,000 | 216,000 | 9,000 | 9,000 | 51,425,280 | 3.573 | 37,515,264 bytes |
| 1s | 45,000 | 1,080,000 | 45,000 | 45,000 | 257,380,352 | 22.744 | 40,140,800 bytes |

Both cases covered all 375 buckets for each underlying and produced no
trade alerts. These stress results cover the reader, not the production
evaluator, real 3–10 GiB archives, target systemd throttling or live feed.
No historical latency threshold was introduced. The 50,000 frame, row,
cgroup and storage limits remain explicit and fail closed. Historical
archive indexing and on-disk sort capacity must be validated on the target
research environment; this synthetic benchmark did not enforce the VPS
cgroup or temporary filesystem bounds.

## Batch 5 — actual native receipt contents and no-date worker qualification

### Optional detached receipt bundle

For a saved-row archive, the persisted `native_iv_capture_digest` references
actual content-addressed v1 receipt files emitted by the existing Angel One
Option Greeks capture history. If these files were retained, provide detached
copies, not the production capture directory. A manual independent
research/development-host tool packages exact bytes into a keyed read-only
SQLite bundle with no reconstruction, network call, source mutation, or
automatic archive/backup:

```sh
PYTHONPATH=backend python backend/scripts/build_iv_replay_receipt_bundle.py \
  --detached-research-host-only --source /research/copied-receipts \
  --output /research/bundles/native-receipts.sqlite
```

The output directory must already exist and be disjoint from source. The
operator explicitly provides the resulting closed bundle to the dedicated
replay input directory with its SHA256. No real receipt files or archive have
been accessed by implementation tests. Add `--native-receipts-db FILE`
and `--native-receipts-sha256 HEX` to the existing saved-row command.
`--require-native-receipts` additionally refuses execution if any eligible
native row lacks exact verified receipt evidence, irrespective of
`--allow-partial`. Older archives or intentionally incomplete receipt bundles
are explicitly labeled unverified or partial. For a provided bundle, missing
references/entries require explicit partial research; hash, canonical JSON,
scope, roster identity, duplicate sequence, exact contract/value/clock
conflicts fail closed even in partial mode.

Verification checks raw content-addressed SHA256, canonical production v1
encoding, capture clock and units, response/roster identity, NIFTY Weekly or
BANKNIFTY Monthly stream, exact token/expiry/strike/CE-PE and broker-native IV
decimal-to-percentage-point equality at the recorded response capture time.
There is **no new IV age cutoff**. The keyed receipt reader uses a 32-entry
bounded cache and maximum 10,000 referenced digests/512 MiB bundle. Report
counts are for eligible persisted native rows (before frame deduplication);
accepted-signal JSON/CSV separately labels the present native rows of its
decision frame, not all prior history used in the decision. This establishes
matching recorded receipt contents, not independently authenticated broker
responses, WS arrival lineage, full live roster or live runtime parity.
Existing original evaluator tape format does not carry these digest references
and cannot claim receipt verification. The offline code does not inject any
receipt fields into the production evaluator or modify live capture.

### Required no-date target worker qualification

Before **any** real archive preflight/execution, the exact dedicated worker must
be manually qualified through the same off-market isolated launcher:

```sh
sudo IV_REPLAY_EXPECTED_SHA=EXACT_REVIEWED_SHA IV_REPLAY_BLOCK_DEVICE=/dev/VERIFIED_DEVICE bash /srv/iv-replay/code/backend/scripts/run_iv_full_day_isolated.sh \
  --qualify-isolation --synthetic-load
```

This command accepts no trading date or market-file arguments. The current
qualification contract v2 requires the explicit synthetic load for real archive
preflight or execution; the earlier tiny probe alone is insufficient. It tests
actual kernel limits, non-root readonly paths, inaccessible predefined live
paths, and actual denial of IPv4 and IPv6 socket *creation* (no connect,
packet, DNS or broker call); it verifies a small private output round trip
and records its own cgroup resource measurements. The fixed five-second
synthetic sampling workload exercises both full 375-minute streams (216,000
option rows, 9,000 spot rows, 9,000 futures rows and 9,000 frames) through
the same reconstructed reader. This uses a new private staging directory and
removes only the generated fixture; no actual archive is opened. Counts and
minute evidence, measured CPU/I/O, memory and zero OOM events must reconcile
under the actual worker limits. This is not an evaluator benchmark or live
latency test. The operator must review
and explicitly copy the resulting `qualification.json` into the detached input
root and use `--qualification-report FILE --qualification-sha256 HEX` with
every archive command. The record is checked against current code SHA, Python
and installed package signature, hashed host and boot identity, kernel version,
dedicated UID, device and kernel resource limits. Qualification is an
operator-provided checksummed evidence record, not a signed remote
attestation. A reboot or changed code/runtime/device/limits requires new
qualification; the qualification SHA is host admission metadata, not part of
market input identity, so a manually resumed job can be newly qualified
without losing its input-prefix identity.

The standalone qualification never reads actual spot/options/futures archives,
loads the trading evaluator, alters a production service, tests production
writes or sends traffic. It is mandatory in the CLI, but **has not yet been
run on the VPS**. Live-feed continuity and recorder durable FIFO/ACK/zero-loss
under controlled co-host load are separately unverified; the qualification
does not claim these or a production latency result. A separate research
host remains the strongest isolation option.


### Detached same-host release evidence review (no concurrent live replay)

For an optional same-VPS release review, keep the existing market-hours
collector unchanged. Collect one **baseline** observation while the deployed
live system is open, run the no-date qualification only in a permitted
off-market window, and collect one **recovery** observation in a later open
session. Never use the replay as a market-hours pressure generator. Use the
existing collector's scanner observation feature for all three separate scanner
views; no extra collector, timer, polling endpoint, subscription or service
is added. A separate research machine is preferred; the following
same-host review is not applicable across different hosts.

Copy the four closed JSON files to a detached research directory. Supply the
actual SHA256 of each file and candidate/deployed revisions. The benchmark
JSON must be the existing isolated primary-live production-paced benchmark
output (strict per-event maximum, not the legacy durable-state p99); verify
its originating CI run and head SHA independently. The CLI checks the
provided benchmark head label, not GitHub provenance.

```sh
PYTHONPATH=backend python backend/scripts/audit_iv_replay_release_evidence.py \
  --detached-research-host-only --evidence-root /research/replay-evidence \
  --qualification qualification.json --qualification-sha256 QUALIFICATION_SHA256 \
  --before baseline.json --before-sha256 BASELINE_SHA256 \
  --after recovery.json --after-sha256 RECOVERY_SHA256 \
  --benchmark benchmark.json --benchmark-sha256 BENCHMARK_SHA256 \
  --replay-sha CANDIDATE_SHA --deployed-sha LIVE_SHA --benchmark-head-sha CANDIDATE_SHA
```

The command has no connection to a live API or database. It recomputes the
existing collector summaries from pinned samples, verifies their age/window
consistency and stable deployed service identity, binds the host/boot/kernel
to qualification, and requires nonoverlapping before/after windows. Each
independent scanner must show per-index evaluation progress, active status,
orders off and no owned broker websocket; IV progress and recorder ingress/
ACK/materialization counters are checked by the existing probe. Missing
independent scanner evidence blocks the review. The supplied benchmark must
reconcile every accepted, live delivered, fsync-ACKed and materialized
observation, including exact per-key live and durable FIFO, zero uncertainty
and strict primary live callback maximum at most 500ms. Historical
materialization delay is informational and not subject to that latency gate.

Even an internally consistent result is **not** automatic permission to
execute a historical session or deploy; it does not establish signed
provenance, real strategy-computation or broker latency, continuous live-feed
health between samples, or concurrent co-host noninterference. Missing
evidence fails closed. No target host qualification or real market session
has been run by this implementation. Do not create or schedule one without
the operator's instruction.


### Advanced signal intelligence (execution reports only)

The offline evaluator now accepts an injected **post-decision** diagnostic
observer. It runs only beneath the manual full-day replay and never in the
live alert engine. Preflight does not import or execute it. Both detached
input modes produce `signal_intelligence` in the existing sealed
`report.json` and link accepted signal rows in `signals.csv`.

* `frame_timeline`: every offered evaluation clock, index, expiry and
  available evaluation spot/source clock, referencing a deduplicated exact
  diagnostic pattern. The pattern preserves state, sampler status, engine
  reason/labels, per-strategy reason counts, publication block, private
  store rejections, qualified/selected/accepted counts and pressure warning
  identity. No raw secret, whole alert snapshot or live runtime history is
  copied. Up to 50,000 offered frames, 8 MiB of encoded unique diagnostic
  patterns, and the existing 20,000 qualified-candidate limit; an overflow
  or reconciliation mismatch aborts rather than truncates the report.
* The existing `evaluation.qualified_setup_research.rows` contains the
  individual candidate ID, exact contract, decision time, features, and
  ACCEPTED / STORE_REJECTED / CONFLICT / PUBLICATION_BLOCKED / RANKED_OUT
  disposition and actual reason. The intelligence report reconciles those
  rows with frame counts, selected counts, per-frame private store
  rejections, accepted events and the independent evaluator totals.
  Strategy condition failure counts are **occurrences**; they do not
  enumerate directional rejected candidates or prove an actual missing
  live alert. Frames blocked before the recorded evaluator are unavailable.
* `qualified_candidate_outcomes`: independent **5/10-minute** directional
  spot change in bps, observed MFE/MAE, endpoint and censor reason for every
  qualified candidate, including rejected ones. A block-extrema index and
  prefix gap accounting avoid repeatedly scanning dense overlapping paths.
  Outcomes start strictly after the decision and require an observed
  endpoint and no observation gap over 5 seconds; missing paths are
  censored, not losses. The rule is research coverage only, never an
  additional real-time age gate. `disposition_groups` summarizes counts,
  observed-only positive fractions, medians and optional barrier outcomes
  by index, strategy, direction and disposition. Repeated candidates are
  not independent trades.
* When the operator explicitly provides `--move-bps`, the independent
  5/10-minute fixed crossing inventory also gets `crossing_attribution`:
  prior same-direction accepted / at or late accepted / unmatched with
  prior qualified candidate(s) / unmatched with offered frames but no
  same-direction qualified candidate / no offered prior frame. Preserve
  source-clock crossing time, latest and earliest accepted lead, earliest
  and latest qualified candidate lead, 5–10 minute lead bands, candidate
  dispositions and top actual prior reason occurrences. Non-directional
  condition reasons cannot be claimed as causal explanations for a missed
  directional signal. Crossings across the two horizons are not independent.
* With the same explicit barrier, a **retracement proxy** is an observed
  favorable barrier hit followed by a nonpositive directional endpoint
  at the horizon. This is not proof of a false breakout or a tradable
  pattern. Without an explicit barrier the crossing attribution and barrier
  labels are null, not zero; candidate directional reports remain available.
* `accepted_signal_context` and the CSV link the actual accepted replay
  event to its deterministic candidate ID, 5/10-minute outcomes, and latest
  earlier same-specification qualified candidate within ten minutes (if
  observed). This is a measured interval between candidates, not proven
  episode onset or execution/Telegram latency. CSV crossing counts are
  window counts; the same movement can appear in two horizons.

The semantic signature now includes the deterministic decision timeline,
candidate identities/features/dispositions and observed intelligence outcomes,
excluding ephemeral accepted-event IDs and replay latency. Recovery still
rebuilds all evaluator history after an incomplete attempt and publishes
the same two checksummed output artifacts; no live-state import or
automatic replay is added. Nothing in this report calibrates or modifies
the live strategy, certifies its accuracy, or computes option-trade P&L.
No actual market date is selected by this implementation.


### Detached revision comparison (separate research host only)

The comparison tool does **not** run the evaluator, retrieve historical
data, open a database, query a live service, or install any service/timer.
Run it only on a separate development/research host, never on the live
trading VPS. After two *manually authorized and completed* isolated jobs,
copy each exact result directory (only `report.json`, `signals.csv`,
`manifest.json`) and the corresponding completed job's
`iv-job-JOB_ID/state.json` into a detached directory on that host.
Independently record the SHA256 of each copied manifest and state record.
Do not substitute a preflight report, incomplete stage or an active ledger.

```sh
PYTHONPATH=backend python backend/scripts/compare_iv_replay_results.py \
  --detached-research-host-only --evidence-root /research/comparison \
  --baseline-result baseline --baseline-manifest-sha256 BASELINE_MANIFEST_SHA256 \
  --baseline-state baseline-state.json --baseline-state-sha256 BASELINE_STATE_SHA256 \
  --candidate-result candidate --candidate-manifest-sha256 CANDIDATE_MANIFEST_SHA256 \
  --candidate-state candidate-state.json --candidate-state-sha256 CANDIDATE_STATE_SHA256 \
  --match-tolerance-seconds EXPLICIT_INTEGER_0_TO_600
```

The command prints JSON; redirect it to an independently chosen research
output file if desired. It verifies both record checksums, manifest/artifact
SHA256 and lengths, COMPLETE ledger, plan hash/job ID, exact completed
frame-prefix hash/count, report identity, semantic digest and no-send/no-order
flags. A report is bounded by the existing 256 MiB artifact limit; the
tool reads one full JSON document at a time and retains compact comparison
projections. A separate research machine must have sufficient memory to
parse a large report; this is not a live-VPS resource qualification.

The plan must be identical except for code SHA and manual job label:
session, runtime/package signature, input mode, exact pinned filenames,
bytes and order, index scope, explicit barrier, partial-data policy and
receipt requirement. The full offered evaluator frame-prefix digest and
historical coverage/receipt evidence must also be equal. If an adapter or
context change alters that sequence, comparison is blocked with
`EVALUATOR_FRAME_DIVERGENCE`; this is not a valid isolated strategy-change
comparison. Same-code, distinct manual jobs may be compared to test
reproducibility. Version 2 semantic digests are supported for accepted
alerts; qualified candidate transitions require intelligence v3 in both jobs.

* Signals: exact index, strategy, direction, expiry and strike are never
  relaxed. For each contract the chronological one-to-one matcher maximizes
  pair count, then exact-clock pair count, then minimizes total absolute
  decision-time shift within the explicitly selected tolerance (0 matches
  exact clocks only). Deterministic ties prefer the earliest constructed
  chain. Sparse matching has a 250,000 eligible-edge budget; it aborts
  rather than choosing an approximation above the bound. Baseline-only and
  candidate-only alerts are shown separately; they are not proof of missed
  or newly captured market moves. Different strikes are deliberately not
  treated as the same alert.
* Outcomes: 1/3/5/10/15-minute directional delta, MFE and MAE in bps,
  compared only on paired, observed endpoints; censoring is separated.
  Median deltas are shown overall and for each index/strategy/direction,
  so a poor subgroup is not hidden by a strong one. Identical decision
  clocks with differing independent spot outcome evidence block comparison.
  No trade P&L or probability of future returns is inferred.
* Qualified setups: exact offered frame and exact candidate identity
  (including CE/PE) transitions, changed reasons, and gained/lost qualified
  setups, separate from the accepted signal match. No fabricated
  direction for condition-failed reason occurrences.
* When both jobs chose the same explicit move barrier: exact independent
  observed crossing population and coverage must reconcile. Show prior/
  at/late/unmatched transitions and gained/lost latest and earliest
  5–10 minute lead windows for each index and window duration. Same moves
  can occur in both window durations, so counts are not independent.
* Offline evaluation timing is displayed descriptively, not certified
  comparable host-resource performance or live 500 ms latency.

An optional operator-authored JSON policy can be pinned with
`--policy-file FILE --policy-sha256 HEX`. Required keys (all eight
checks; use explicit JSON null to disable a check):

```json
{
  "contract": "iv-comparison-review-policy-v1",
  "max_baseline_only_alerts": null,
  "max_later_matched_alerts": null,
  "max_later_shift_seconds": null,
  "max_lost_prior_crossing_windows": null,
  "max_lost_latest_5_to_10m_crossing_windows": null,
  "max_lost_earliest_5_to_10m_crossing_windows": null,
  "min_common_observed_pairs_per_5m_10m": null,
  "max_paired_median_directional_drop_bps": null
}
```

The example is a template, **not a valid enabled policy** or recommended
thresholds: at least one numeric limit must be chosen explicitly.
Missing evidence for an enabled check is insufficient, never zero.
Common observed-pair minimum and worst 5/10-minute median directional drop
are evaluated across each observed index/strategy/direction group, not
just the aggregate. Exit 0 means comparable for manual review (or within
explicit research limits), exit 2 means incompatible/unverified inputs,
and exit 3 means policy violation or insufficient evidence. Hashes prove
internal consistency of operator-provided files, not signed provenance.
No policy result authorizes live deployment, replay, Telegram, orders or
automatic strategy modifications.

### Batch 9: Date-free historical archive readiness inventory

**Research host only.** This standalone CLI has no startup hook, timer, live
scanner imports, socket owner, Telegram transport, order path, automatic
archive/restore, or evaluator entrypoint. Run only against independently copied,
closed files on a separate research machine (not the VPS's active data
directory). The explicit host flag acknowledges this operational requirement;
it is not proof of machine identity or a replacement for the qualified
worker's OS-level isolation. No archive transfer or actual replay is started.

Create a small JSON manifest with exact file names and independently obtained
SHA-256 pins. Example skeleton (replace the placeholder hashes and file names
with the detached copies):

```json
{
  "contract": "iv-archive-readiness-manifest-v1",
  "files": [
    {"name": "copy-iv.sqlite3", "sha256": "<64 lowercase hex characters>", "kind": "SQLITE"},
    {"name": "copy-journal.sqlite3", "sha256": "<64 lowercase hex characters>", "kind": "SQLITE"}
  ],
  "sets": [
    {"id": "explicit-copy-set", "iv_db": "copy-iv.sqlite3", "futures_db": "copy-journal.sqlite3", "native_receipts_db": null}
  ]
}
```

Use an absolute, canonical detached research directory. Each optional receipt
bundle must be pinned separately as `SQLITE`. Tape and seal files may also be
listed as `SEALED_TAPE` and `TAPE_SEAL`, but they receive **byte integrity
metadata only without `--deep-coverage`**, not a validated tape session or
native IV receipt claim. Batch 10 extends deep coverage to explicitly pinned
tape/seal pairs as described below.

```sh
cd backend
PYTHONPATH=. python scripts/catalog_iv_replay_archives.py \
  --detached-research-host-only \
  --evidence-root /research/iv-archive-copies \
  --manifest manifest.json \
  --manifest-sha256 "$MANIFEST_SHA256"
```

Add `--deep-coverage` to validate all discovered regular-session dates of
explicit sets, without invoking the strategy evaluator. There is intentionally
no date selector or execution flag. Without it, schema and raw timestamp
coverage are discovery only. The dates are derived from recorded option sample,
spot receive and futures source timestamps (09:15–15:30 IST, end exclusive),
not filenames or the current instrument master. Raw rows may be incomplete,
duplicate, invalid, or recorded on a nontrading calendar date; exchange holiday
and expiry-type/roster provenance are not established by this inventory.
The existing replay reader validates historical identities, causal timing and
native source; missing broker-native IV is never estimated from price or raw
journal ticks. Explicit sets are not auto-associated by matching date.

Deep audit reports per index:
- Existing 375-minute coverage, raw/sanitized counters, missing ranges, causal
  spot and futures evidence, and native CE/PE pairs.
- Option native IV, OI, premium, volume and valid book availability by sample
  minute; paired IV/OI/premium/volume availability within the same deduplicated
  CE/PE strike frame. OI fields can reflect recorded 5-minute cadence.
- Validated futures price, OI, volume, book and depth by source minute, plus
  separate causal frame coverage (source data may arrive too late to be
  available to a frame).
- Exact native receipt verification when a pinned bundle is provided; otherwise
  unverified. Full regular-minute coverage is not exact runtime parity, true
  tick completeness, complete decision roster, signal accuracy, or release
  authorization. This adds no signal freshness or strategy threshold.

Bounds: max 16 files/sets, 32 GiB per file, 64 GiB total, 20 million discovery
rows, 31 discovered dates per role/set, 12 deep sessions total, one-hour
cooperative deadline including hashing and SQLite progress checks, and 375
fixed minute buckets per index/role. Existing reader row and frame limits
remain in force. Split oversized inventories into explicit smaller manifests.
SHA mismatch, file replacement, sidecars, malformed schemas/content encountered
during deep validation, and resource bounds fail closed (no partial successful
deep report). The CLI writes JSON to stdout only; SQLite uses immutable
read-only connections and may use temporary sort storage on the research host.
No live archive is read. No signal or alert is generated. A separate explicit
date instruction, pinned inputs, qualified worker and normal preflight remain
required for actual replay.

The Batch 8 comparison also accepts production positive integer event IDs
without coercing them into strings; opaque historical string identifiers remain
supported. Booleans, nonpositive integers and out-of-range values are rejected.
This preserves identity type and the exact one-to-one matching contract.


### Batch 10: Deep sealed offered-input tape readiness

The same date-free archive inventory command now validates a `SEALED_TAPE`
when `--deep-coverage` is present and the corresponding exact
`<tape-name>.seal.json` is independently pinned as `TAPE_SEAL` in the
manifest. The catalog will not read an unlisted seal. A missing pinned seal
is reported as blocked; digest, loss accounting, policy, frame sequence,
session, or causal validation failure blocks the report. Tape scans count
toward the existing 12-session deep coverage limit and retain the tape
contract's 64 MiB/50,000-frame/64 KiB line bounds and catalog deadline.

The decoder and captured futures-context validator are shared with the
actual replay adapter, relocated solely into offline standard-library code.
Legacy module imports remain available. Even the isolated worker's tape
preflight now avoids loading the production evaluator and its persistence
dependencies before explicit execution. The deep verifier checks both
passes of the existing sealed reader and verifies captured observed flow
point order, source/observation clocks, bounded point history and causal spot
timestamps. No missing flow, OI or IV is synthesized. The catalog distinguishes
full-minute offered coverage from partial/inconsistent coverage and reports
source/carry gaps, option pair coverage, observed flow availability, spot
regressions and expiry anomalies. Canonical offered-frame SHA-256 is an
input fingerprint, not an alert or output fingerprint. Native values in tape
are source-labeled observations, not independent native receipt proof.

The deep report deliberately says `VERIFIED_OFFERED_PREFIX_ONLY`, with
`runtime_parity=false`, including on synthetic full-minute coverage.
Neither the seal nor the catalog proves completeness of pre-evaluator
admission, initial runtime history, restored state, raw receive order, real
broker authenticity, expiry-roster history, output equivalence or live-feed
continuity. Raw option field counts describe offered rows, not independent
proof of OI/volume quality. Exact production runtime parity would require
additional production provenance and recorded decision/output evidence on
the same pinned input. No replay date selected, evaluator invocation,
Telegram, live order, automatic job, or deploy is authorized by this audit.

### Batch 11: Original publication evidence vs sealed replay result

Manual, detached research-host review only. No evaluator invocation, date
selection, network, live SQLite connection, automatic archive, or order/
notification delivery. The session and index scope come from the already
completed, independently pinned replay job, not a requested current date.

The production event row is mutable: its state and reason can change after
invalidation/expiry/conflict. The existing Telegram outbox persists the
original accepted EARLY_ENTRY payload. The reviewer reads only the copied
`iv_early_entry_alert_events` and `iv_early_entry_notification_outbox` tables
from one closed SQLite file. It verifies event/outbox identity, stable
candidate fields, original state, and unique channel association; later
lifecycle updates do not rewrite the historical decision. Missing outbox
links (including ambiguous conflicts), orphan notifications and inconsistent
payloads cannot be silently promoted to accepted historical publications.
Raw notification metadata, leases, destination information and error text
are not exported. The persisted delivery status is not proof that Telegram
delivered anything.

New offline replay results include a bounded publication projection sourced
from the **private transient** replay outbox: contract, side, observed clock,
spot, premium, IV change, volume ratio, reason and original state. The
projection is included in the deterministic semantic digest, excluding
ephemeral event IDs. Existing v2/v3 report digests remain compatible for
reports without the projection; those reports support limited identity
matching only, never full publication-field comparison.

Run only on a separate research machine with independently copied/pinned
files and a completed replay result:

```sh
cd backend
PYTHONPATH=. python scripts/review_iv_original_publications.py \
  --detached-research-host-only \
  --evidence-root /research/iv-publication-review \
  --alert-db copied-alerts.sqlite --alert-db-sha256 "$ALERT_DB_SHA256" \
  --replay-result "$RESULT_DIR" --replay-state state.json \
  --manifest-sha256 "$MANIFEST_SHA256" --state-sha256 "$STATE_SHA256" \
  --match-tolerance-seconds 0
```

All file and result names are single components below the separate evidence
root. For tape-mode reports, also copy the exact tape and its seal using the
names in the completed job's plan; both are independently hashed against the
plan pins. The reviewer revalidates the sealed tape, recomputes the selected
canonical evaluator-frame prefix in recorded order and checks every replay
alert's exact evaluator frame key. A reconstructed-row report is explicitly
not original evaluator-input evidence.

The original production model stores **candidate observed_at_ns**, not actual
evaluation or Telegram delivery time. Match that recorded clock against the
replay candidate's observed clock, with an explicitly chosen tolerance
(0–600 seconds). Never substitute the replay decision clock for an
unrecorded production clock. Matching is bounded, one-to-one and exact by
index/strategy/direction/expiry/strike and (new results) CE/PE side, maximizing
paired rows, then exact clocks, then minimizing shifts. Report matched,
shifted, original-only, replay-only, and changed publication fields, separately
by index/strategy/direction. Rows outside the original regular observed-clock
window are flagged. An original-only row is not proof of a missed market
opportunity, and a replay-only row is not proof of a false signal.

The status `SUPPLIED_PUBLICATIONS_AGREE` describes the supplied, nonempty,
outbox-backed publication projections only; it is never a proof of a complete
snapshot, original code revision, original evaluator-frame association,
initial strategy/cooldown state, all candidate dispositions, market accuracy,
delivery receipt or production parity. Zero alerts and legacy/missing
publication evidence cannot earn equality status. The result always retains
`full_runtime_parity=false` and no release authorization. All review I/O
uses detached SHA-pinned inputs, immutable SQLite and existing bounded
result/tape validation (20,000 alert rows, 250,000 matching edges,
256 KiB outbox payload, 32 GiB snapshot and one-hour cooperative review
deadline). No live engine or recording policy is modified.

Regression note: the Batch 10 shared futures-context compatibility import
is now lazy in the old feature-whitelist module, preserving the standalone
compact exporter runpy path's strict no-application-import invariant.

### Batch 12 — explicit-date manual readiness plan (no execution)

On a separate research machine only, after the operator chooses a date and
input source, generate a deterministic readiness report using the pinned
archive-readiness manifest. This tool does not initiate the worker, import
the strategy evaluator, trigger Telegram or write to the archive.

```sh
cd backend
PYTHONPATH=. python scripts/prepare_iv_manual_session.py \
  --detached-research-host-only \
  --evidence-root /research/iv-session-planning \
  --manifest archive-manifest.json --manifest-sha256 "$ARCHIVE_MANIFEST_SHA256" \
  --session "$OPERATOR_CHOSEN_DATE" --index BOTH --set-id "$CHOSEN_ARCHIVE_SET" \
  --expected-code-sha "$EXACT_REPLAY_REVISION" \
  --qualification qualification.json --qualification-sha256 "$QUALIFICATION_SHA256"
```

No date is inferred. Choose NIFTY, BANKNIFTY or BOTH explicitly. Choose a
single named reconstructed archive set, or replace the set selector with
`--tape NAME` for a sealed evaluator tape and its matching pinned seal.
Only selected files are opened, hashed and checked; no search across
unselected snapshots. The planner rechecks immutable SQLite schemas and
causal market-session coverage or deep-verifies the sealed tape, including
causal spot and native CE/PE pairs in offered LIVE frames. No complete
original market capture or decision parity is inferred from tape coverage.

Missing or incomplete coverage blocks the plan by default.
`--allow-partial` is a deliberate research-only acknowledgement, never an
automatic fallback, and cannot waive the absence of usable causal spot/native
pair evidence for any selected index, inconsistent tape chronology, or
explicit `--require-native-receipts` requirements. Native receipt verification
is not established by the sealed-tape contract. Omitting the qualification
pair produces a coverage report with a missing-qualification blocker. A
supplied qualification must match the intended revision and the existing
worker identity, isolation controls and no-date synthetic load contract.

Exit 0 means READY_FOR_MANUAL_WORKER_PREFLIGHT; exit 3 means valid evidence
was reviewed but readiness is blocked; exit 2 means invalid input or
evidence. Only a ready result contains `preflight_only_arguments` (an
argument array with neither execute nor resume), and a conditional job plan
and digest corresponding to the asserted qualification runtime and code.
These are not a launcher, not execution approval and not proof of the
actual target runtime. The operator must still use the existing isolated
worker's independent preflight and compare its `preflight_execution_plan`
and `preflight_job_id` with the conditional values, verify target boot,
runtime, resource controls, exact-head CI and production safety gates.
Never run the planner against active production databases or during market
hours on a shared production machine. No real session is replayed by this
tool; automatic replay/backtesting, backup and order controls are unchanged.

### Batch 13 — enforced manual preflight admission

The worker's `report.json` now contains `execution_readiness`, with policy,
fatal input blockers, a deterministic coverage SHA256, and either BLOCKED
or ELIGIBLE_FOR_EXPLICIT_MANUAL_EXECUTION. Eligibility is not authorization
and never certifies actual live performance or production parity.

Both the detached planner and the worker share the non-waivable evidence
checks. Explicit partial research cannot waive a selected index with no
causal spot/native CE/PE pair, a sealed tape with inconsistent regular-session
spot chronology or expired option frames, or required-but-unverified native
receipts. No new live signal freshness gate is introduced. The worker
independently verifies all the input evidence before importing the evaluator.

Only after the operator selects the historical date and reviews an eligible
actual worker preflight, copy its exact `report.json` as a distinct file under
the read-only detached worker input root. Verify and record its SHA256. For
an explicit later execution, pass the same arguments used for preflight plus
`--execute --preflight-proof PREFLIGHT_COPY.json --preflight-proof-sha256
PREFLIGHT_SHA256`. There is no automatic copy, approval or execution.

The worker requires this matching bounded (2 MiB) preflight evidence in
addition to all existing host, boot, runtime, cgroup, input and qualification
checks. The preflight must match the exact canonical plan, code, runtime,
session, selected index, input digests, qualification digest, job label and
partial/receipt/research policy, and contain zero signals and no live
authority. Blocked, mutated, oversized or mismatched reports fail closed
before evaluation. The worker recomputes its coverage admission SHA256 during
its normal preflight and compares it against the supplied proof before
evaluation; a recovered saved-rows checkpoint must match that same digest.
The specific coverage digest is durably bound in the private job ledger
before execution or resume. An exact completed-job recovery still verifies
the same approval coverage and sealed output integrity, without re-running
the evaluator. The result records the supplied proof, coverage and
qualification pins; none are authenticated host attestations.

A different independent repeat label requires a new matching preflight;
a blocked preflight is not reusable as approval. The operator must provision
and qualify the actual target worker and verify exact-head CI before any
historical-date execution. No production runtime, recorder, sockets,
resource limits, automatic scheduling or live publication policy is changed.

### Batch 14 — date-free acceptance and host prerequisite check

The PR-scoped **IV Offline Engine Acceptance** workflow checks out the exact
candidate SHA, runs the isolated standard-library regression suite and
then runs the fixed five-second synthetic reader fixture in a separate
pristine candidate worktree. It verifies precisely 216,000 option rows,
9,000 spot rows, 9,000 futures rows, 9,000 frames and 375 joint minutes per
index, zero signals and an eligible (not authorizing) full-coverage preflight.
It rejects live app imports, network socket operations and external process
creation during the synthetic workload with process-local test guards.
The measured peak RSS must not exceed the existing worker memory cap; this
is an observed development/CI measurement, not kernel cap enforcement or
a live-performance SLA. The workflow uploads the exact-SHA JSON evidence
artifact. No actual market date, archive, evaluator, broker or production
credentials are used.

Both PR and main-push path filters of the existing **Shared Index Admission
Benchmark** now include the offline IV engine, launcher and tests. Its
existing jobs, strict 500ms live gate, FIFO/durable ACK/zero-loss checks,
rates and thresholds are untouched. This is an additional CI trigger, not
an automatically scheduled market backtest or change to production services.

On the chosen research host, provision a separate immutable checkout, venv,
input and private output directory using the existing operator instructions.
Before starting any worker, manually run this date-free, metadata-only
host check in the allowed off-market window:

```sh
sudo IV_REPLAY_EXPECTED_SHA=EXACT_REVIEWED_SHA \
  IV_REPLAY_BLOCK_DEVICE=/dev/VERIFIED_DEVICE \
  bash /srv/iv-replay/code/backend/scripts/run_iv_full_day_isolated.sh --check-host-only
```

The explicit full candidate SHA is now required for every launcher mode.
The host check verifies systemd and cgroup-v2 controllers, canonical
non-symlink dedicated roots, pristine checkout (including ignored files),
worker UID/GID and effective read-only research/writeable private output
permissions, actual common block device, preprovisioned output ownership
and mode 0700, free-space reserve and absence of dotenv files. It reads only
system/research metadata; no service start, data scan, market-file open,
archive write, chown, package installation or automatic repair. It accepts
no extra workload arguments. All normal launcher modes repeat the same
prerequisite checks and the actual worker still rechecks kernel-enforced
limits, isolation and qualification. Passing these preliminary checks does
not prove the real worker's cgroup, namespace, socket-denial or I/O behavior.

**Only after the exact-head CI gates pass and the operator has independently
confirmed the intended host and off-market window**, the existing explicit
`--qualify-isolation --synthetic-load` command (same SHA/device) can qualify
the actual dedicated worker, without a historical date. It must run on
the chosen systemd host; the CI/development fixture never substitutes for
it. A real archive preflight/evaluation still needs the operator's later
date and pinned evidence. No live services, automatic replay/backtest,
production feed ownership, recording or order settings are changed.

### Batch 15 — actual evaluator initialization without a replay date

Qualification v3 additionally checks the real evaluator's dependencies and
private alert, cooldown and outbox schema initialization in the **same**
dedicated worker, after the synthetic reader workload has cleaned up its two
synthetic databases. It calls the existing replay entry point with zero
frames and requires its explicit `empty replay` rejection. A frame evaluation
is actively forbidden for this smoke. It reads no market date or archive,
generates no signals and does not start a notification worker.

The transient launcher explicitly disables notification, automatic historical
work, live observation recording, Shoonya and VMI integration flags in its
clean environment. The bootstrap checks the resolved settings, empty broker/
notification credentials and the private in-memory global database URL.
A scoped Python audit fence rejects attempted file SQLite connections, socket
operations, external process creation, background thread starts and selected
live startup imports during initialization; the kernel cgroup, filesystem
and network restrictions remain independently required. These guards are
not a general Python sandbox or evidence of live-feed continuity.

Full qualification now requires pinned v3 evidence of the successful
no-frame bootstrap, at least one actual in-memory SQLite connection, zero
prohibited attempts and startup time included in the worker measurement.
Older v2 reports, missing bootstrap results and incomplete/contradictory
evidence cannot authorize preflight or replay. The small diagnostic probe
remains insufficient for full admission. Backend CI runs the real
dependency/bootstrap smoke in a fresh credential-free subprocess; the
standalone stdlib acceptance remains synthetic reader-only.

No historical date is selected; no production service configuration, feed,
recorder, scanner thresholds or execution policy is edited. Actual host
qualification remains an explicit off-market operator step using the same
`--qualify-isolation --synthetic-load` command with the new exact SHA.

### Batch 16 — isolated recorder mixed-load release gate

The failed Batch 15 admission run (53217032707, job 164798724163)
accepted, delivered and durably committed all 60,000 records, with exact
live/durable per-key FIFO and 60,000 IPC ACKs, zero rejections, uncertain
receipts or ACK timeouts. Its options P99 was 509.749 ms (maximum 774.179 ms).
That profile measured enqueue-to-durable-state publication, including
synchronous admission, not the independent primary scanner callback.
The timing evidence does not establish the cause of host scheduling or
storage stalls, nor does it prove a primary live latency violation.

Every isolated recorder-process paced benchmark now exercises the existing
primary live projection and hub callback from normalized ingress, including
synchronous backlog batching and concurrent external replay/API workloads.
A missing or late primary sample fails the strict 500 ms maximum gate;
all original recorder data, IPC ACK, exact FIFO, materialization accounting,
external reader reconciliation, queue failure and drain checks remain.
Historical/durable publication timings remain reported separately as
diagnostics; embedded legacy profiles retain their existing gates.
No production code, workload rate, duration, parallelism, budget, or
automatic backtest/replay policy changes. This requires a new exact-head
CI qualification, not a retry of the failed run or a production deployment.

### Batch 17 — VPS device identity normalization

The target Ubuntu host reported all four research roots on ext4
`/dev/vda1` (253:1) with matching filesystem st_dev, but both util-linux
commands printed padded MAJ:MIN columns. The host-only launcher previously
stripped spaces from lsblk but compared the padded findmnt string verbatim.
The launcher now accepts exactly one numeric MAJ:MIN token with optional
horizontal padding, rejects ambiguous/malformed identities, and independently
requires each path's filesystem st_dev to match the selected device.
This is a formatting correction, not a bypass: actual worker cgroup I/O
limits remain mandatory and still require host qualification. The launcher
helpers are sourceable only for read-only regression tests; sourcing does
not run the launcher. Production files/services and replay policy unchanged.

### Batch 18 — systemd runtime namespace compatibility

Target Ubuntu 24.04/systemd 255 probes isolated exit 226/NAMESPACE to
`InaccessiblePaths=-/run`. The replacement, a private read-only 16 MiB
tmpfs at `/run`, successfully started a diagnostic unit on that host.
Its systemd-private and D-Bus sockets were not visible; an internal
`/run/systemd` directory was present, so absolute directory emptiness is
not a valid acceptance criterion. The launcher now uses this private
mount while retaining all other sandbox, resource and production-path
restrictions. No global mount, permissions, systemd or AppArmor changes.

Every actual worker (including preflight) checks its own mountinfo,
mount device, read-only flags, size, and the `/var/run` alias. Nested
runtime mounts are rejected. Bounded directory inspection uses numeric
metadata only, rejects accessible non-directory entries (including sockets
and symlinks), and permits root-owned internal directories with no worker
traversal access. Production paths remain inaccessible. No IPC connection
is attempted. Qualification v4 additionally requires explicit
`private_run_ipc_isolated: true`; v3 and incomplete evidence are rejected
by the existing manual admission/release gates. Unverifiable isolation
fails closed, not by retrying with weaker sandbox settings.

The target diagnostic was not the actual Python worker. A fresh exact-head
CI run and manual date-free worker qualification remain necessary, including
actual cgroup CPU, memory, swap, PID and block-device I/O enforcement.
No production deployment, market data replay, live-continuity certification
or permission to execute a historical session follows from this correction.

### Batch 20 — filesystem partition versus effective kernel I/O disk

The actual isolated Python worker reached kernel validation but rejected the
missing partition row. The target host probe now confirms `/dev/vda1`
(253:1) is a partition of `/dev/vda` (253:0), and systemd's existing
4M/1M bandwidth properties produce the following actual cgroup records:

```text
io.max: 253:0 rbps=4000000 wbps=1000000 riops=max wiops=max
io.stat: 253:0 rbytes=4096 wbytes=0 rios=1 wios=0 dbytes=0 dios=0
```

The launcher still verifies all four filesystem roots against the actual
partition (findmnt plus st_dev). It resolves that identity through kernel
sysfs using a metadata-only helper as the dedicated user, not an arbitrary
matching io.max row. The actual worker checks all four roots' st_dev and
independently resolves the same disk through sysfs; direct unstacked disks
and their partitions are supported. Unknown, virtual/stacked, mismatched
or ambiguous topologies fail closed. Systemd bandwidth properties are
unchanged; validation and resource accounting now use the proven parent
disk, rechecking topology and caps at each measurement. The observed SI
byte rates are below the existing maximums of 4 MiB/s and 1 MiB/s.
Qualification v5 pins both filesystem and effective I/O device identity
and the mandatory topology check; older evidence is invalid.

No historical input was read by the host probe. The actual worker still
needs fresh exact-head CI and manual synthetic qualification; current
probe evidence establishes mapping and configured limits, not successful
full worker qualification or live production latency/continuity.

### Batch 21 — fail-closed systemd runtime access and propagation fence

The real Ubuntu 24.04/systemd 255 diagnostic showed an automatically inserted
`/run/systemd/incoming` bind sourced from the host's per-unit propagation
directory. The old tmpfs configuration also left the runtime root shared
and traversable. The operator's subsequent probe succeeded using
`MountFlags=private`, `RestrictNamespaces=yes`, an empty capability bounding
set and a 16 MiB `/run:ro,nosuid,nodev,noexec,mode=000` tmpfs. Its actual
mountinfo confirmed the two runtime mount records had no propagation peers,
and the unprivileged process could not read, write or traverse /run.

The launcher uses the observed configuration without changing any CPU,
memory, I/O, PID, market-window, network or offline execution restriction.
The worker independently checks mountinfo (including ancestor propagation),
the exact per-unit incoming bind source and parent, no nested or alternate
runtime aliases, mode 000/root ownership, effective access denial, read-only
flags and size, /var/run identity, and permission-denied child lookups.
Systemd's exact inaccessible-node masks on the same host tmpfs are allowed
only if their targets independently deny access. Any unexpected mount,
propagation, capability, reachable child or unverifiable access fails closed.
The worker also requires all five kernel capability sets to be empty and
rechecks the privilege and runtime fences at each resource measurement.
No socket connection, directory enumeration, host mount change or elevated
worker privileges are required. Private propagation is scoped to this
bounded transient unit; it may pin host mounts until that unit exits.
The offline acceptance workflow also runs the actual validator inside a
metadata-only transient unit on its disposable Ubuntu 24.04 CI VM. This
checks real kernel semantics rather than relying solely on fixture mountinfo;
it neither qualifies the VPS nor starts the replay engine.
Qualification v6 invalidates older evidence. Fresh actual worker qualification
and exact-head CI are mandatory; the successful diagnostic by itself is
not worker qualification, live-feed continuity certification or permission
to run a historical replay. No automatic replay or production deployment.


## Batch 24 — compact per-session input preparation (separate research host)

This explicitly manual tool prepares compact, reader-compatible SQLite copies
from two independently copied, closed, SHA-pinned source databases. **Never
point it at the live VPS or an active database.** Acquire consistent, detached
copies separately; a production main SQLite file with WAL/SHM is not eligible.
Do not copy live DB files piecemeal, checkpoint production or start an automatic
backup/restore. The host flag is an operator acknowledgment, not host identity
attestation. Keep the existing qualified worker revision unchanged until a new
worker revision is deliberately requalified.

```sh
cd backend
PYTHONPATH=. python -B scripts/prepare_iv_replay_compact_input.py \
  --detached-research-host-only \
  --source-root /research/closed-copies \
  --output-root /research/compact-output \
  --session "$OPERATOR_CHOSEN_DATE" --index BOTH \
  --iv-db "$IV_COPY_NAME" --iv-sha256 "$IV_COPY_SHA256" \
  --futures-db "$JOURNAL_COPY_NAME" --futures-sha256 "$JOURNAL_COPY_SHA256"
```

Both roots must already exist and be canonical and non-overlapping. The
output root must be private mode 0700, owned by the exporter. Only the
selected date's regular-session reader predicates (option sampled clock, spot
receive clock and futures source clock) and selected NIFTY/BANKNIFTY scope are
projected. No downsampling or source-row deduplication is done; NULLs, original
timestamps, native receipt references, non-native/REST rows, duplicates, and
raw futures payload bytes/hash are preserved for the existing reader to
validate. A raw journal cannot replace the sampled option and spot tables.
No missing native IV is inferred and no current contract master is consulted.

The builder compares ordered, length-delimited SHA256 projections of every
selected source row and the completed destination rows, checks source
identity, runs the existing causal archive reader (not evaluator), records
coverage including gaps, and publishes a new session directory atomically with:
read-only IV/futures SQLite files, compatible pinned archive manifest, and
preparation report with source pins, row counts, digests and coverage. It
does not fabricate a native receipt bundle. A separately supplied genuine
receipt bundle or original sealed tape remains necessary for stronger
provenance. Partial data is reported rather than certified; successful
preparation does not authorize worker execution. Use existing exact-pin
worker preflight independently.

The tool refuses existing destination, sidecars, unsupported source schemas,
pin mismatches, corrupt futures digests, copy verification mismatch and
resource exhaustion. Limits: 1 GiB per compact database, at least 4 GiB free
reserve (6 GiB at admission), existing 10M rows/table and 20M discovery rows,
one-hour cooperative deadline, standalone 768 MiB address-space limit.
The separate research host should provide sufficient additional scratch for
SQLite ordering and source copies; no production archive I/O or live feed
latency is certified by these limits. No automatic execution, orders,
Telegram, source mutation, merge or deployment follows.
