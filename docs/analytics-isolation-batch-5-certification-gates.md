# Supporting Certification Gates — End-to-End VPS Artifact Validation

## What Batch 5 changes

The offline VPS artifact validator now evaluates all three phases rather than
treating recovery as metadata only:

- Pressure callback p99 is compared with baseline against the explicitly
  approved callback regression tolerance.
- Recovery callback p99 must also return within that same approved tolerance.
- Feed delivery ratio is independently checked during pressure and recovery.
  A zero-emitted sample or delivered count greater than emitted is invalid,
  not a perfect delivery ratio.
- Scanner readiness, NIFTY spot freshness, BANKNIFTY spot freshness, and
  non-zero bounded option quote coverage are checked during both pressure and
  recovery.
- Analytics accepted/success/failed/unknown/outstanding job accounting is
  checked in pressure and recovery; both phases must drain to zero outstanding.
- Tolerance values are range-checked before comparison. Negative regression
  tolerances, feed ratios outside (0, 1], and non-positive memory limits are
  rejected as invalid evidence.

## New regression tests

`backend/tests/market_data/test_analytics_vps_certification.py` now covers:

- Recovery feed delivery degradation.
- Recovery scanner readiness regression.
- Recovery outstanding-job accounting.
- Recovery callback p99 failing to return within the approved tolerance.
- Invalid approved tolerance ranges.
- Zero-emitted feed counters being rejected instead of interpreted as 100%
  delivery.

## What this does not certify

The validator remains offline-only and always reports
`production_latency_certified=false`. Synthetic tests cannot prove that
analytics pressure does not affect the live Shared Runner callback path.

Production certification still requires operator-captured evidence from the
same VPS, exact deployed commit, same kernel/Python runtime, and market session.
Baseline, pressure, and recovery must each contain at least 15 minutes of
observations. A reviewer must inspect the evidence and owner-approved
tolerances before any production integration decision.

No Shared Runner callback, journal admission, IV Scanner strategy, quote
eligibility, expiry/strike selection, or evaluation cadence is modified by
Batch 5. No merge, deployment, service restart, or live activation is performed.

## Supporting reliability gate — benchmark accounting

The standalone supervisor benchmark now reports disjoint terminal job classes:
successful, failed, and unknown, plus outstanding jobs. It enforces the
accounting identity:

`accepted = successful + failed + unknown + outstanding`

Results for job IDs that were never accepted are ignored. Unknown outcomes
remain explicit and are never counted as successful. The benchmark acceptance
gate requires complete accounting and zero outstanding accepted jobs before
it can report all work terminal. This remains a synthetic process benchmark,
not Shared Runner or IV Scanner latency certification.

Regression coverage is added in
`backend/tests/market_data/test_analytics_isolation_benchmark_accounting.py`.


## PR #872 consolidated implementation update — Batches 5, 6 and 7

### Batch 5 — Advanced Greeks and volatility surface
- Retained the analytics-only European Black-Scholes contract and explicit unit conventions; no scanner or broker wiring was added.
- Added cross-option parity invariants: call-minus-put delta equals the discounted dividend factor, while gamma, vega, vanna and vomma agree for matching inputs.
- Invalid per-contract Greek results now retain a validated contract ID and source timestamp. This preserves provenance for duplicate-identity and numerical-input failures instead of returning anonymous row errors.
- Added row-accounting assertions (accepted = succeeded + failed) and exercised mixed valid/invalid batches through the spawned analytics supervisor.
- Remaining: independent market-convention review, broader replay parity and target-VPS CPU/memory/isolation evidence. The point surface still performs no interpolation or arbitrage repair.

### Batch 6 — Early Move / Gamma Blast integrity
- Added a duplicate-source-timestamp regression: a duplicate option tick with an inflated cumulative volume cannot replace the accepted baseline or manufacture a volume delta.
- Existing regression coverage also verifies out-of-order option ticks cannot regress cumulative volume and stale spot packets cannot invalidate a valid PRE_MOVE state.
- Existing replay coverage continues to assert Gamma Blast and confluence output, the fixed 60-second strategy evaluation cadence, and scanner continuity under isolated analytics CPU/memory pressure and worker recovery.
- Strategy formulas, thresholds, cadence, quote eligibility and live scanner wiring remain unchanged.
- Remaining: full signal-source audit/replay acceptance across all edge classes and independent review of the frozen strategy contract.

### Batch 7 — Reusable options analytics framework
- Extended the reusable spawned-worker result contract to preserve per-contract identity/provenance on both success and row-level failure.
- Added a spawned-worker mixed-batch test proving valid sibling results survive an invalid row and that accepted/succeeded/failed accounting reconciles exactly.
- Existing supervisor tests cover bounded admission, result-size limits, foreign/malformed result envelopes, unknown outcomes, restart fencing, no silent replay, and process cleanup.
- Remaining: full reusable contract acceptance across Model IV and Greeks, exact-head CI/benchmark completion, and target-host resource/isolation certification.

### Verification boundary
- These commits are implementation and regression-test additions only. They do not activate the analytics service, wire producers into Shared Runner or IV Scanner, alter the broker socket allocation, merge the PR, or deploy to the VPS.
- CI must be judged against the final PR head after all three batches' changes. Earlier green runs on older SHAs do not certify the final head.
- Batches 5–7 are not marked complete or production-certified until final-head CI, required replay/benchmark review, and outstanding domain/target-host acceptance evidence are complete.


## Follow-up implementation pass — exact provenance and ingress fault containment

- Batch 6: Early Move now indexes IV metrics by `(token, source_timestamp_ns)` instead of token alone. A delayed metric for the same token cannot shadow the quote's exact metric; conflicting duplicate metrics for the same source identity are suppressed as ambiguous. Added both regression cases.
- Batch 7: Unix analytics ingress now contains unexpected supervisor admission/queue exceptions, counts them separately as `admission_errors`, and rejects that best-effort item without terminating the service loop. Added a regression proving the service thread remains alive after an injected admission transport failure.
- Batch 5: CI from an intermediate SHA exposed a stale assertion expecting a missing optional source timestamp to be present as `None`. The assertion was corrected to require the field to be absent. The final-head run must still confirm this correction.
- Verification remains pending on the final head. Older intermediate runs are not accepted as certification. No Shared Runner/IV scanner producer wiring, service activation, broker socket change, merge or VPS deployment was performed.


### Batch 6 follow-up — one-shot quote iterable safety
- `IVEarlyMoveDetector.update` now materializes the quote iterable once before processing. This preserves the same observations for the later held-alert availability check when callers supply a generator rather than a reusable list/tuple.
- Added a replay regression proving a valid `PRE_MOVE` state remains held when two fresh quotes arrive through a one-shot generator and no newer matched IV metric is available.
- No strategy formula, threshold, cadence, quote eligibility, or scanner wiring changed.


### Batch 7 follow-up — foreign result protocol accounting
- Supervisor result polling now explicitly labels envelopes whose job IDs were never accepted (`accepted_job=false`). These protocol faults do not retire or alter the accepted-job ledger.
- Analytics service tracks `result_protocol_errors` separately and excludes foreign envelopes from successful/failed/unknown accepted-job terminal counters. This prevents a malformed or foreign worker response from inflating completed-job totals.
- Added a service regression for a foreign unknown envelope; existing supervisor accounting keeps the accepted job outstanding when a foreign ID is returned.
- This is accounting integrity only; it does not change admission capacity, worker scheduling, producer behavior, or live feed integration.


### Batch 7 follow-up — result-channel failure containment
- `AnalyticsUnixService._drain_results()` now contains unexpected result-poll/IPC exceptions, increments `result_poll_errors`, logs the exception class, and keeps the analytics ingress loop alive. Supervisor recovery remains responsible for fencing uncertain accepted jobs.
- Added a service regression that injects a result-poll transport failure, verifies ingress remains alive and can still receive a best-effort submission, and checks that no false success/failure result counters are recorded.
- Foreign result envelopes remain separately counted by `result_protocol_errors`; they do not inflate accepted-job terminal counters. Existing known-job envelope shape is preserved.


### Consolidated follow-up — malformed input boundary hardening
- Batch 5: volatility-surface assembly now requires `option_type` to be an actual string before normalization. Non-string values are rejected instead of being coerced through `str()`; regression cases cover null, numeric, boolean, list and object values.
- Batch 6: Early Move validates quote token/timestamp/volume types before constructing the `(token, timestamp_ns)` metric lookup key. An unhashable malformed timestamp is skipped as an invalid observation rather than raising and aborting the refresh. A regression includes both malformed and valid sibling quotes to prove valid observations continue processing.
- These are input-integrity guards only. No Greek formula, surface interpolation, signal formula, threshold, cadence, quote eligibility rule, broker subscription or producer wiring was changed.

- Batch 6 follow-up: the detector now also requires `now_ns` to be a positive integer before any timestamp arithmetic. Regression coverage exercises boolean, string, list, zero and negative evaluation timestamps; malformed evaluation clocks return the existing WATCH/fail-closed response.


### Batch 7 — CI-driven result-channel hardening
- Exact-head Backend Tests exposed two protocol/shutdown defects: a malformed non-mapping result envelope could crash service accounting, and a persistent result-IPC polling failure could escape supervisor shutdown.
- Service result accounting now classifies non-sequence or non-mapping result payloads as protocol errors without incrementing accepted-job terminal counters.
- Supervisor shutdown now catches result-drain failures and routes still-outstanding accepted jobs through the existing explicit unknown-outcome fence. It does not silently replay or mark uncertain work successful.
- Regression coverage now checks malformed result envelopes and verifies a persistent poll failure does not prevent bounded shutdown or leave accepted jobs outstanding. The foreign-result test now supplies the supervisor's documented list-of-envelopes return shape.
- Exact-head CI must rerun after these fixes; this entry records the diagnosed regression and code-level remedy, not a passing verification claim.
