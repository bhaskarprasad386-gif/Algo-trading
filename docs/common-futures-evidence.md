# Common futures evidence — foundation (not live-wired)

Pure single-writer lane for NIFTY/BANKNIFTY. Consume canonical Shared Runner
observations, not REST or a second broker websocket. Lane identity includes
contract, expiry, provider session, owner generation and trading session.
Create a new lane only on a verified lifecycle transition. The caller must
provide the causal as-of spot and canonical sequence. Older source-time
observations are returned as historical/non-forward: retain them in the
canonical journal and handle historical corrections separately. No wall-clock
freshness cutoff exists. Equal source timestamps may contain distinct
observations. Missing/reset counters never synthesize changes.

Evidence includes best-level OFI, same-level depletion/refill, microprice
displacement, spread, volume rate/acceleration proxy, price impact, OI quadrant
over distinct OI observations, and basis. These are measured or inferred
quote features, not verified aggressor-side executions or institutional flow.
OI timestamp is the observation timestamp, not a separate exchange OI print.
Rate EMA alpha .2 is an initial descriptive parameter, not calibrated alpha
or a trading threshold.

Future integration: adapt canonical journal/IPC feed in an isolated worker,
verify parity with each scanner's current calculations, then add independent
Impulse (pressure expansion), VPT-X (control reversal) and positioning
(OI classification) decisions. Do not share a single trade score. Do not
activate alerts, change IV calculations or enable order routing in this batch.
