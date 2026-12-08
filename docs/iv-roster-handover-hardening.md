# IV roster handover and sampler performance hardening

## Production evidence motivating this change

The read-only v1 baseline (GitHub Actions run 47988541855) captured 61 samples
over 15 minutes on deployed SHA d353c56f708c93c73c37099ada833abca3bb12c1,
MainPID 516033, 8 Dec 2026 10:12–10:27 IST. Each observed ATM roster change
reset local sampler and durable consumer counters; the phase was FAIL. The
v2 follow-up (47989478169, 10:27–10:42 IST) was also FAIL on the same runtime:
81,042 ticks, nine socket recovery attempts, three additional delivery
errors, no durable admission or journal recorder errors, callback queue
sampled maxima 1992/1981 for groups 3:0/3:1, and BANKNIFTY lifetime max
sampler duration 36.83s. The exact cause of all socket recoveries is not
established by sampled status. Do not claim loss-free feed or production
certification. Evidence/collector hardening is separately tracked in PR 912.

## Changes

- Quiesce the old sampler before changing the feed, then stage it outside
  active readers. Cache/start failures cannot accidentally restart the old
  sampler on a new roster. The old reference remains available for retry and
  inheritance. A fresh sampler start failure retries the new owner.
- Serialize refresh cycles and keep dependency ownership on incomplete OFF
  while any sampler or refresh still executes. No forced drain or ACK.
- Production history restore seeks exact token, underlying, expiry, strike
  and side on the existing contract-time index. It uses the retained tail
  to avoid reloading already inherited rows, bounds each token by existing
  history retention count and still restores an older latest display row
  when necessary. Legacy expiry-only adapters retain their query path.
- Carry same-stream cumulative sampler counters, explicitly increment the
  sampler generation, retain the prune schedule, and carry pending historical
  writes across rotation without using retired identities as live inputs.
  A conflicting pending projection source identity fails closed; page
  acknowledgement remains conditional on real persistence.
- Read the latest eligible OI reference from source-ordered history without
  copying the entire deque; same 5-minute reference and 60-second reference
  tolerance, not a live quote age rejection. Background sampling no longer
  constructs an unused UI response; the manual API still returns the snapshot.
- Lightweight authoritative option-roster read preserves the runner then
  lifecycle lock order and does no spot-state or full-registry walk. Per-
  attachment projection filters use a token map and skip unrelated frames
  before allocating full rows. All generation and contract checks remain.

No changes to Angel-only three sockets, 52 instruments, NIFTY weekly ATM
±6, BANKNIFTY monthly ATM ±5, strategy formulas, cadence, live order state,
callback queue capacity or broker connections. No runtime or VPS changes
performed by this PR.

## Verification

Selected actual non-DB sampler test functions: 12/12 pass in a local source
harness (SQLAlchemy/pytest unavailable in local executor; DB use forbidden
by that harness). All modified Python compiles. A synthetic isolated
26-token/23,400 rows per token microbenchmark, median of 11 runs,
measured OI-reference lookup 51.570ms before and 0.150ms after. This is not
end-to-end latency or production proof. Real SQL and ownership integration
regressions are in the CI suite; exact-head CI and separately authorized
rollout/market-hours observation remain required. The callback backlog
incident remains a production certification blocker until re-observed with
the actual deployed runtime; pressure/recovery workload requires approval.
