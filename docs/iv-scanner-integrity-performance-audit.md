# IV scanner integrity and performance audit

Base: `1d000e21d834a1ea4cecabcd0e8abf320cd869c1` (PR #917), including the previous IV roster handover fix `2e4ffb785be67f99be502e0e24a921e5b3062135`.

## Findings and fixes

1. **Broker-native IV alert compatibility:** production sampler sets `BROKER_NATIVE` / `ANGEL_ONE`; the early-entry and early-move validators previously required the legacy `BID_ASK_MIDPOINT` input. Pass native capture provenance through the alert domain and validate the provider and non-future positive capture timestamp. Explicit legacy midpoint replay fixtures remain supported; local IV solving remains disabled. Existing premium, depth, OI, volume, spot, source-order and strategy thresholds are unchanged.
2. **Roster handover:** revoke prior live signal/early-entry authorization immediately before attachment changes, including intermediate cache/start failures. Do not wait for the 60-second surface evaluator to overwrite an obsolete signal. Retain exact overlapping early-move contract baselines; preserve the existing retired sampler history transfer and durable ACK fencing. Only the affected stream is blocked; historical alerts remain accessible.
3. **Expiry boundary:** reject an already expired authoritative roster at 15:30 IST on its listed expiry date even if calendar date has not changed. Cache immutable master expiry diagnostics by row identity, date and session-close phase; authoritative Shared Runner selection remains unchanged. No new tick-age rejection.
4. **Broker REST rotation:** fence in-flight Greeks responses using a roster generation, not equality alone (A → B → A). Identical rosters avoid cache rebuilds; the one REST worker and its cadence remain intact.
5. **Alert history cost:** keep ordered source keys for all retained observations; prune only expired prefixes, restore spot events without repeatedly traversing every option history, and consult the exact latest four prior observations for Strategy A and latest three qualifying OI wall rows for Strategy B. Do not let retired same-expiry tokens win current wall selection. Delayed/duplicate events retain the original source-order semantics. Strategy formulas and existing retention duration are unchanged.
6. **Refresh overhead:** the early-entry and early-move paths use one compact immutable raw sampler snapshot and share the already-read quote set instead of constructing a second full UI snapshot or fetching the same quote set again. Display-carried IV cannot leak into the signal view.
7. **UI:** display the authoritative backend skew/flip/gamma result instead of inventing a second complete-fresh-chain eligibility rule in the browser. Active entry and sound require the exact backend-accepted event ID, underlying, current expiry and complete available roster; historical rows, stale publication/recovery responses, closed market and failed attachment cannot impersonate a live entry. Quote and IV age remain visible diagnostics.

## Offline benchmark

26 NIFTY contracts × 1,000 option observations; 1,000 spot ticks. Three history restores, 90 history refresh/tail cycles each implementation, using actual previous aggregation source loaded from the base SHA and identical fixture/adapter. Tail equality is asserted. No broker or DB I/O.

| Path | Baseline median | Updated median |
|---|---:|---:|
| Alert option + spot history restore | 2,336.367 ms | 153.013 ms |
| Ingest + prior-event history lookup | 9.347 ms | 0.338 ms |

Reproduce: `PYTHONPATH=backend python backend/benchmarks/iv_alert_history_audit.py` (requires base commit in local checkout). These measurements are not a production feed latency benchmark or certification.

## Frozen scope

- Angel One only, one shared WebSocket owner, no broker subscriptions or socket lifecycle changed.
- NIFTY weekly ATM ±6 (26 options), BANKNIFTY monthly ATM ±5 (22 options); NIFTY monthly disabled.
- Existing sampler, 60-second surface evaluation, broker Greeks cadence, durable replay/persistence rules and five-minute OI reference preserved.
- No live orders, no Telegram delivery side effects in tests, no VPS deployment, restart, or production stress test.
- Market-hours behavior (including broker availability, alert delivery, ATM turnover, all three socket groups, queue pressure and worker timing) requires separate production evidence after authorized deployment.

## Verification

- Full local IV regression selection (`tests/test_iv*.py`, local-IV-disabled and analytics Model IV metadata): **693 passed, 1 skipped**. The skip is the PostgreSQL-only basket guard because `IV_TEST_POSTGRES_URL` is not configured locally.
- Frontend recovery/dashboard/scanner/positioning unit tests: **38 passed**; TypeScript check and Next.js production build passed.
- New tests cover actual native Greeks source validation including delayed captures, malformed/future timestamps, ABA roster response fencing, retirement/expiry-close authorization, exact source-tail equivalence including delayed/duplicate observations, bulk restore and browser current-alert validation.
- Full GitHub CI and live production acceptance are not implied by these local test results.

## Follow-up audit: source clocks, rotation and Model IV

This follow-up preserves the native-only signal policy and exact shared-runner
rosters from the preceding audit. The isolated Black–Scholes/model-IV worker
and analytics producer are implemented separately, not wired into the IV
Scanner runtime. The runtime's `iv_source_policy` and IV page disclose that
Model IV is not used for live signals, and local fallback is disabled. This
is a code-level capability statement, not evidence of broker connectivity.

- Restart restore no longer treats `sampled_at_ns` as a missing Greeks
  capture timestamp; non-native, invalid, missing or future capture IV remains
  unavailable while real quote/OI/spot observations remain available.
  Both historical endpoints use real independent clocks; IV deltas use distinct
  valid native captures, and OI time is never inferred from quote time.
- A nullable `observation_kind` column explicitly differentiates WS quotes
  and REST display captures (manual and scheduled). Startup migration adds only
  the column, not a rewrite/backfill. Legacy rows without provenance whose
  Angel One quote and sample times coincide and whose OI clock is absent are
  conservatively display-only. The restore query excludes these rows from
  source history and watermarks while retaining display observations.
- Early-entry restore is per complete contract identity and attached sampler,
  retaining overlap and rehydrating new or returning strikes even when the
  original snapshot was partial. A reused token cannot supply the prior
  expiry's data to Strategy A or B. Spot history restoration is independent
  of whether option rows exist, and is not repeated on every rotation.
- Sparse ordered OI indexes make wall lookups independent of the length of
  missing-OI history, including duplicate-key updates and expiry pruning.
- Both native Greeks paths share exact expiry/strike/side validation, optional
  broker-echoed underlying/token checks, numeric range checks, and rejection
  of contradictory duplicates (identical duplicates do not multiply data).
- The scheduled near-close task had a missing datetime.time import and a
  hardcoded 22-contract NIFTY completion threshold. It now checks valid
  real capture times for the entire exact selected expiry/active roster
  (26 NIFTY, 22 BANKNIFTY). Readiness checks avoid full runtime snapshots.

No new feed/socket/strategy/order or broker REST cadence was added; historic
legacy rows are not deleted. Test coverage includes SQLite migration
idempotence, REST vs WS restore, expired/reused identity, real capture clocks,
partial snapshots, sparse OI and EOD coverage. Production PostgreSQL migration
and broker availability must still be verified through CI/deployment.
