# IV Skew / IV Flip live data path

## Market-data ownership

- NIFTY Weekly and BANKNIFTY Monthly spot and option quote records are consumed from the existing `SharedIndexMarketDataRunner`.
- The optional spot/future basis panel reads the two nearest futures already owned by that same runner, follows its expiry rollover, and never creates a second subscription owner.
- The IV scanner does not create a broker WebSocket, subscribe directly to instruments, or connect Shoonya.
- The dedicated `AngelOneBrokerIVCache` worker reuses the existing `MarketDataClient.option_greeks()` REST client. It refreshes the two selected expiry contexts sequentially on a bounded 30-second cadence.
- Angel One Greeks timestamps are local response-capture timestamps, not exchange tick timestamps. Broker IV is usable for live display/signals for at most 90 seconds.

## Display versus signal policy

- `enrich_available()` attaches fresh broker IV values to the contracts currently available from the shared option feed. Missing contracts remain explicitly missing; this path is for sampler/display only.
- Signal evaluation uses `enrich_available()` to attach fresh broker-native IV to the current fresh quote set. The full selected strike ladder remains present for stable ATM resolution, while stale/missing ticks are represented as non-fresh observations. The engine requires a fresh ATM CE/PE pair and at least two fresh matched CE/PE pairs for skew; illiquid outer strikes do not block evaluation merely because they did not tick inside the quote-age window. Missing, stale, wrong-expiry, or future-dated IV for any contract actually used by a signal still fails closed.
- The 1-second sampler stores IV as percentage points and persists `iv_source=ANGEL_ONE` plus `iv_timestamp_ns`. The option quote `source_timestamp_ns` remains unchanged.
- `iv_timestamp_ns` is added with a backward-compatible schema migration. Legacy Angel One snapshot rows without that column use their original `sampled_at_ns` capture time.
- Broker IV deltas and intervals are computed only between distinct Greeks capture timestamps; repeated 1-second option ticks that reuse one Greeks response do not create artificial IV deltas.
- The time-series API reports `LIVE` only when all 22 contracts have fresh broker Greeks, `PARTIAL` for non-zero incomplete coverage, and `LAST` when no current capture is fresh. The frontend plots IV at the Greeks capture timestamp and spot at its own source timestamp.

## Safety

- `orders_enabled` remains false. This scanner is alert/analytics only.
- NIFTY and BANKNIFTY keep independent spot freshness, expiry, cache, sampler, and alert state.
- Historical alert rows never become active entries unless the current underlying runtime also reports `EARLY_ENTRY` and `signals_allowed=true`.
- Shared WebSocket callbacks never perform Angel One REST work; the Greeks worker is separate.

## VPS deployment timing

- Backend runtime changes are deployed by the VPS backend workflow after the NSE session; its scheduled run is 15:35 IST.
- Frontend changes are deployed by the separate frontend workflow; its scheduled run is 15:45 IST, after the backend rollout.
- Both push-triggered paths defer during 09:15–15:30 IST on weekdays. Production restart is not forced during the live market window.
