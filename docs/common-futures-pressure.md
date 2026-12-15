# Futures pressure evidence (research foundation)

This module composes the common futures lane; it is not a second feed consumer.
The per-contract single writer retains constant-size EMA and streak state.
Current directional persistence requires two distinct forward trade-backed
observations, directional touch-volume proxy, price response, OFI and book
agreement, without abnormal spread expansion. Quote-only observations
cannot confirm direction. OI is not a mandatory pressure gate.

Diagnostics include flow acceleration, volume expansion, spread regime,
quote-level refill, volume-weighted touch bias, price/flow divergence,
absorption, exhaustion, and liquidity-thinning proxies. All are estimates
from sampled quotes and cumulative volume; no claim of actual aggressor
classification, institutional order flow, or depth beyond the best quote.
A control shift is a change between confirmed directions, not a trade signal.
Thresholds are research defaults, not empirically validated. No wall-clock
freshness rejection. Partial data and counter resets clear pressure state;
historical revisions are left to the caller's journal recovery.

No runtime wiring, alert policy, IV scanner or order-routing change.
Next: parity/replay validation and isolated feed integration before
strategy-specific decisions. Measure CPU, IPC, and lead time before activation.
