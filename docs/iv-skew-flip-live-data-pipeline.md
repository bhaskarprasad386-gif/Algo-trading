# IV Skew / IV Flip live data path

## Market-data ownership

- NIFTY Weekly and BANKNIFTY Monthly spot and option quote records are consumed from the existing `SharedIndexMarketDataRunner`.
- The optional spot/future basis panel reads the two nearest futures already owned by that same runner, follows its expiry rollover, and never creates a second subscription owner.
- The IV scanner does not create a broker WebSocket, subscribe directly to instruments, or connect Shoonya.
- The dedicated `AngelOneBrokerIVCache` worker reuses the existing `MarketDataClient.option_greeks()` REST client. It refreshes the two selected expiry contexts sequentially on a bounded 30-second cadence.
- Angel One Greeks timestamps are local response-capture timestamps, not exchange tick timestamps. The latest valid captured Greeks value remains usable until replaced or its contract identity is retired; capture age is diagnostic only.

## Display versus signal policy

- `enrich_available()` attaches the latest valid broker IV capture to matching contracts currently available from the shared option feed, regardless of capture age. Missing contracts remain explicitly missing; capture age remains diagnostic.
- Signal evaluation uses `enrich_available()` to attach the latest valid broker-native IV to the latest identity-validated option observations. The full selected strike ladder remains present for stable ATM resolution. Quote age and Greeks capture age are diagnostics, not eligibility cutoffs. Missing, identity-mismatched, invalid, or future-dated observations still fail closed; missing ATM CE/PE or insufficient matched CE/PE pairs cannot be replaced with neighboring strikes.
- The 1-second sampler stores IV as percentage points and persists `iv_source=ANGEL_ONE` plus `iv_timestamp_ns`. The option quote `source_timestamp_ns` remains unchanged.
- `iv_timestamp_ns` is added with a backward-compatible schema migration. Missing legacy capture timestamps remain unknown; neither the sampler nor the API substitutes the sampling clock. The nullable `observation_kind` distinguishes WS quote source events from display-only REST captures. Ambiguous pre-migration REST-shaped records are retained for display but excluded from WS history/watermarks.
- Broker IV deltas and intervals are computed only between distinct Greeks capture timestamps; repeated 1-second option ticks that reuse one Greeks response do not create artificial IV deltas.
- The time-series API reports `LIVE` only when all 26 NIFTY weekly or 22 BANKNIFTY monthly contracts in the exact active roster have fresh broker Greeks, `PARTIAL` for non-zero incomplete coverage, and `LAST` when no current capture is fresh. The frontend plots IV at the Greeks capture timestamp and spot at its own source timestamp.

- Model IV has an independent live analytical lane, wired from the existing runtime refresh through bounded, authenticated Unix IPC to the isolated Model IV worker. It calculates its own Skew/Flip using valid two-sided quote midpoints. Broker-native primary signals and Telegram authorization remain unchanged; no local calculation fallback or source substitution is enabled. See [Model IV live wiring audit](iv-model-live-wiring-audit.md) for service configuration and certification requirements.

## Safety

- `orders_enabled` remains false. This scanner is alert/analytics only.
- NIFTY and BANKNIFTY keep independent spot freshness, expiry, cache, sampler, and alert state.
- Historical alert rows never become active entries unless the current underlying runtime also reports `EARLY_ENTRY` and `signals_allowed=true`.
- Shared WebSocket callbacks never perform Angel One REST work; the Greeks worker is separate.

## VPS deployment timing

- Backend runtime changes are deployed by the VPS backend workflow after the NSE session; its scheduled run is 15:35 IST.
- Frontend changes are deployed by the separate frontend workflow; its scheduled run is 15:45 IST, after the backend rollout.
- Both push-triggered paths defer during 09:15–15:30 IST on weekdays. Production restart is not forced during the live market window.
