# Analytics Isolation Batch 5 — End-to-End Certification Gates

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

## Batch 6 follow-up — benchmark accounting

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
