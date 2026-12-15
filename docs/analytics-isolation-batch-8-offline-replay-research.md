# PR #872 — Batch 8 Offline Replay Research Baseline

**Scope:** Offline-only validation of the frozen IV Skew Flip / Early Move / Gamma Blast behaviour.
**Safety:** This report uses the checked-in deterministic synthetic fixture and replay tests only. It does not claim historical-market accuracy and does not change formulas, thresholds, sampling, expiry/strike selection, quote eligibility, freshness policy, scanner cadence, sockets, or live wiring.

## Evidence inspected

- Fixture: `backend/tests/fixtures/iv_skew_flip/golden_replay_v1.json`
- Runtime replay coverage: `backend/tests/test_iv_skew_flip_runtime_replay.py`
- Early Move source-event replay contract: `backend/tests/test_iv_skew_flip_early_move_replay_contract.py`
- Existing fixture provenance explicitly says: “Deterministic synthetic contract-level baseline; not represented as captured market data.”

## Fixture coverage

| Scenario | Underlying | Expiry class | Strike rows | Expected signal families |
|---|---|---:|---:|---|
| 1 | NIFTY | Weekly | 13 | IV Skew, IV Flip, Gamma Blast, Confluence |
| 2 | BANKNIFTY | Monthly | 11 | IV Skew, IV Flip, Gamma Blast, Confluence |

The fixture encodes expected outputs for both scenarios. NIFTY's expected confluence is bullish; BANKNIFTY's expected confluence is neutral because only one independent family agrees. The BANKNIFTY gamma example is bearish. These are fixture expectations, not measured market outcomes.

## Replay and integrity coverage present in the branch

- Real sampler/runtime/page-push replay exercises signal generation and publication.
- One-second sampler cadence is exercised under isolated analytics CPU pressure.
- The 60-second evaluation gate is explicitly regression-tested.
- Source-event replay cases cover malformed timestamps, future quote/spot provenance, quote eligibility boundaries, cumulative-volume counter resets, and short bucket-boundary crossing.
- Counter-reset tests verify old per-token volume buckets are discarded without contaminating the new counter epoch; other tokens remain unaffected and delayed pre-reset events cannot rewrite the new baseline.
- Strategy formulas, thresholds, sampling cadence, and scanner wiring remain frozen.

## Findings and limitations

1. The branch contains deterministic synthetic replay coverage, not a supplied historical NIFTY Weekly / BANKNIFTY Monthly market-data corpus.
2. No empirical signal precision, recall, false-positive rate, missed-signal rate, post-signal return, or regime-conditioned performance can be calculated from this fixture. The expected signal labels are test oracles, not independent ground truth.
3. No independent external Indian index-option IV/Greeks convention dataset is included in this evidence.
4. Therefore this completes the **offline replay contract / synthetic regression baseline** portion of Batch 8, but not empirical strategy validation. Historical-data acceptance remains pending until a provenance-documented, read-only dataset and independent evaluation labels are supplied.

## Safe next acceptance step

Run a separate, resource-capped offline research process against a read-only historical dataset, with bounded batches and no access to broker sockets, Shared Runner, IV runtime locks, production write pools, order routing, or live scanner callbacks. Store derived research artifacts outside the live runtime. Compare only against independently sourced labels and report sample counts, coverage gaps, false positives, missed signals, and post-signal outcomes. Any proposed strategy change is a recommendation only and requires separate explicit approval.

## Batch 8 disposition

**Offline synthetic replay baseline: IMPLEMENTED / SOURCE-VERIFIED.**
**Historical empirical strategy validation: PENDING DATASET + INDEPENDENT LABELS.**
**Strategy changes: NONE.**
