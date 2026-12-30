# Market intelligence blueprint v1 — implementation and remaining release gates

Scope: NIFTY and BANKNIFTY, advisory-only until production integration and
verification. No orders, automatic replay/recovery, archive, backup, or backtest.
No existing CI gates changed.

## Implemented foundation

- Strict causal bounded observations, explicit gap fence, configurable
  broker OI cadence, unique timestamp/value changes and acceleration when known.
- Previous-session OI uses the trusted accepted baseline, not stale raw quotes.
- Closed/developing candles, 5/15/30/60m pressure context with explicit
  partial/unavailable status, volume delta and last-price weighted VWAP proxy,
  closed-candle simple RSI and Bollinger bands. No claim of trade-side aggression.
- Exact resolver-supplied option roster separate from futures expiry. No
  cross-expiry or retired-token match. Missing native IV remains unavailable.
- Durable immutable session reference store with atomic no-clobber publication,
  strict expected session load, explicit unavailable/corrupt response and
  restart read. Calendar resolver reuses approved NFO session calendar.
- Same-expiry executable synthetic-forward interval and secondary native
  IV/premium change context with explicit expiry-sensitive confirmation required.
- Pure independent trigger lifecycle with quote-book proxy, causal persistence,
  no-chase, invalidation, cooldown, bounded session dedup and stable event ID.
- Single-owner coordination for exact roster/session/generation and explicit
  queue-gap fence; does not own sockets or register on a recorder-dependent lane.

## Remaining blockers before declaring full blueprint implemented

1. Live data path: `SharedIndexMarketDataRunner._process_market_data_event` calls
   `state.begin_record`; `DeferredAdmission` resumes
   `_finish_market_data_event` only after its admission ticket resolves.
   `_finish_market_data_event` then publishes to `_consumer_hub`. Independent
   consumer queues do not on their own establish independence from that durable
   admission. Design and test the live-only delivery/recorder boundary before
   attaching the coordinator. Do not bypass durability or silently drop data.
2. OI source: canonical record exposes exchange quote timestamp and OI but no
   dedicated OI timestamp. Missing provider provenance remains unknown; don't
   relabel locally received quote time as real OI update time. Establish verified
   Angel One provenance and source cadence through the existing adapter.
3. Coordinator needs active live roster/epoch lifecycle, spot/options/native IV,
   shared snapshot distribution across scanner processes, freshness/generation
   barriers and production diagnostics. It is not installed in runtime.
4. Session close worker needs event-driven EOD finalization, actual active
   roster identity including symbol/lot size, session-wide prices and zone
   lifecycle. Store alone does not schedule or automatically finalize sessions.
5. Real scanner-specific confirmation (VPT-X, Early Impulse and Volatility Pulse)
   and existing Telegram outbox integration, persistent dedup/restart and
   calibrated expiry-day decay safeguards remain to be tested and wired.
6. Zone state needs directional structural acceptance, flow/volume validation
   and prior-day zone reinforcement; current zone classification is advisory.
7. Full end-to-end scanner/recorder isolation, process restart and live
   operational monitoring must be proved; no automatic replay may be enabled.
   Run full required CI, then obtain release approval. No historical backtest
   unless explicitly requested.

The foundation is **not** a deployed strategy and must not be advertised as one.
