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

## Next integration increment (opt-in; not a production release)

- The existing shared runner offers already normalized/transport-accepted
  observations to a bounded intelligence queue before recorder durable
  admission. Queue overflow fences **only** intelligence and is visible in
  runner health. The original journal and durable consumer paths are intact.
  This proves the new path is structurally independent; the existing scanners'
  primary tapes/consumer callbacks still use their legacy durable admission,
  so full end-to-end scanner independence is not yet demonstrated.
- Live owner maintains a generation/contract/session-bound state, 5–60m
  continuous context, independently published bounded history, current futures
  quote-book persistence, spot/basis and observed packet OI deltas. ATM option
  rotation retains unchanged futures history. Snapshot clients receive
  independent copies; future-dated, stale, wrong-contract and wrong-generation
  evidence cannot confirm entries. Quote-book imbalance is an inferred proxy,
  not aggressor-side trade data. Thresholds are provisional.
- Closing reference finalization is initiated by the existing live worker,
  not a cron job. A separate I/O worker persists the complete near-close
  observations for both futures and all 48 selected options, with symbol and
  lot-size metadata when supplied. Missing/incomplete references stay
  unavailable. Observed packet OI is explicitly NOT official exchange EOD or
  a dedicated OI-update timestamp; its velocity/acceleration remain unknown.
  Session-wide high/low and last-price weighted VWAP proxy are optional and
  excluded if full-session continuity is unverified. Full prior-day zone
  lifecycle/reinforcement remains outstanding.
- VPT-X (local IPC), Early Impulse Pro (production hub adapter) and IV
  Volatility Pulse Pro (alert orchestrator) each read the same generation-
  tagged context at their existing independent publication boundaries.
  IV additionally validates a native CE/PE pair at the candidate strike and
  exact option expiry. Existing rule authority, invalidation, no-chase and
  conflict arbitration stay in place. This wiring is a causal confirmation
  gate, not a replacement of all scanner-specific directional calculations.
- Existing Telegram paths carry observation coverage, quote-book persistence
  and verified observed OI evidence; existing identity/cooldown/dedup remain
  the authority. Enforce mode blocks new pre-entry warning delivery in the
  VPT-X and Early Impulse adapters. No new Telegram sender, socket, automated
  backup, backtest, historical recovery, replay or order execution is added.
- Configuration: `ALGO_MARKET_INTELLIGENCE_MODE=off|observe|enforce`, default
  `off` (unchanged production authority); observe preserves existing entry
  decisions and adds evidence; enforce rejects unconfirmed shared context.
  Do not activate enforce before live forward validation, calibrated expiry-day
  decay guards and operational qualification. IPC default
  `/run/algo-vptx-feed/market-intelligence.json`, reference directory default
  `/var/lib/algo-trading/market-intelligence`; both are configurable with
  `ALGO_MARKET_INTELLIGENCE_MAILBOX` and
  `ALGO_MARKET_INTELLIGENCE_REFERENCE_DIR`. Provision permissions explicitly
  before enabling observe. IPC writing and EOD reference I/O are separate.
- Regression coverage adds all three independent gate identities, causal and
  stale rejection, insufficient warmup, ATM rotation, retired generation,
  bounded overflow, immutable consumer copies, complete/incomplete close,
  exact-date durable read after restart and mailbox progress while reference
  I/O is blocked. Local targeted tests: 63 passed; full repository CI and
  actual runner/scanner/Telegram end-to-end integration remain to be verified.
  The local historical checkout was not the exact PR tree; its broader test
  collection exposed dependency-version mismatch. Do not treat it as a
  production acceptance result. Existing mandatory CI gates were not changed.

Remaining before full blueprint acceptance: full recorder-independent primary
scanner feeds, validated broker OI timestamp provenance and native IV alignment
within the central snapshot; complete directional/zone lifecycle and
expiry-sensitive decay calibration; full live-process acceptance including
durable outbox restart/cooldown and verified CI. No merge or deployment solely
on the strength of these targeted tests.

## Primary live projection and causal qualification increment

- Explicit qualification switch: `ALGO_PRIMARY_LIVE_ISOLATION=1` together
  with `ALGO_MARKET_INTELLIGENCE_MODE=enforce`. Both remain OFF by default.
  The accepted ingress event (including provider sequence disposition) offers
  to bounded non-durable primary and intelligence queues in admission order,
  before an ACK or SQLite commit. The original event transport, journal
  admission, FIFO, durable receipts and historical recorder remain unchanged.
  The existing state class is reused with global cache publication disabled;
  it cannot acknowledge, overwrite or retire shared recorder cache records.
- VPT-X tape reads the primary projection and removes the journal recovery
  path in isolated mode; Early Impulse explicitly selects the live-only hub
  consumer, not the durable publication; IV spot/futures/options use the
  same primary memory and do not register a durable replay projection.
  The spot control plane uses the live projection in isolated mode.
  No silent fallback to the ACK-dependent state. A queue overflow, verified
  provider sequence gap or worker error fails closed until a fresh owner
  epoch; stale/retired provider sessions cannot repopulate the projection.
  This deliberately conserves recorder correctness even if an ingress queue
  is saturated: it does not promise scanner availability through a bounded
  recorder/transport overload. Whole-projection failure fencing is conservative;
  independent instrument recovery and live qualification remain necessary.
- IV candidates require Angel One native CE/PE provenance, actual resolved
  strike/token and executable quote values matching the same shared frame
  and exact futures source. The capture clock is distinct from quote time.
  For 0–1 DTE an aligned prior native pair, positive executable directional
  premium change, non-compressing straddle mid and non-negative target IV
  change are conservative extra evidence. No invented theta/gamma or
  dedicated OI update time; these provisional filters require calibration.
- Persist bounded futures contract-OI packet-delta price associations,
  explicitly NOT exact price-level OI. Previous-session references include
  exact-contract PDH/PDL/VWAP proxy, strike concentration and comparison,
  plus bounded price-reaction lifecycle: tested/held/invalidated using
  closed candles, elapsed acceptance and observed volume. Missing
  full-session coverage or different contract does not produce a false
  baseline. Same-day lifecycle is rebuilt on a fresh owner epoch, not by
  automatic replay. Cross-contract rollover adjustment remains unavailable
  rather than inventing a subtraction.
- Local targeted tests: 71 passed. Coverage includes actual transport
  admission while a simulated recorder handler awaits release, bounded
  projection overflow, reconnect/retired epoch, native quote/expiry
  alignment, expiry decay exclusion, previous-session zone persistence,
  and VPT-X/Early Impulse SQLite outbox ambiguous-send restart dedup.
  No real Telegram messages, broker connections, historical replay or orders
  were executed for these checks.
- Full exact-repository CI and runtime opt-in qualification remain required;
  this is not a production activation or a guarantee of signal profitability.
  Positioning and other existing consumers are not migrated. No change
  to mandatory CI gates, existing recorder durability, backup or order
  configuration. No merge/deployment before approval and verification.

## Consolidated directional and native-IV integration increment

This section supersedes the earlier statements about missing runtime wiring.
The new authority remains opt-in; no production configuration is changed.

- Each shared frame now includes causal closed swing comparisons, recent
  volume and range expansion, simple RSI/divergence candidates and Bollinger
  expansion when enough closed 1m candles exist, first five-minute opening
  range while it is inside the rolling window, and 5/15/30/60m quote/volume
  context. Missing longer indicators do not impose a 60-minute warm-up.
- The reversal, impulse and volatility adapters have separate provisional
  structural qualification rules. Existing validated scanner setup, no-chase,
  invalidation, conflict arbitration, cooldown, outbox and durable event
  identity remain the authority. In enforce mode all three now require the
  shared scanner-specific directional state, followed by a continuous 1–2s
  executable futures quote-pressure suffix **after** directional confirmation.
  A historical quote cannot retroactively satisfy confirmation. A shared
  qualified stage alone never originates or commits an entry.
- The existing native-IV sampler supplies a bounded per-contract, owner-
  generation-tagged latest-capture mailbox. The intelligence worker publishes
  actual Angel One capture timestamps/values, not model IV, aligned to exact
  retained option quote identities. Conflicting capture values, retired
  generations, unknown provenance, pre-epoch capture and stale quotes fail
  closed. IV qualification requires an exact shared frame with native CE/PE
  captures, the candidate option quotes, futures source and a real previous
  native-capture comparison. Near expiry retains the stricter executable
  premium/straddle/IV decay guard; elapsed premium-rate evidence is explicitly
  not a theta/gamma estimate. PRE-entry IV warnings are suppressed in enforce.
- The active option roster publishes observed OI concentration and bounded
  strike-peak migration only when all 13 NIFTY/11 BANKNIFTY matched pairs
  are present and the compared roster is identical. Same-expiry executable
  synthetic-forward bounds are secondary evidence and never originate a
  signal. A weekly option expiry with only a different-expiry actual future
  reports MATCHING_ACTUAL_EXPIRY_UNAVAILABLE rather than inventing carry.
- Packet-based futures positioning is a probabilistic candidate, not price-
  level OI, participant positions or a verified update rate. Intraday price
  zones are bounded to 60 minutes and require closed-candle reaction, volume
  and aligned contemporaneous quote-book proxy to validate/hold/invalidate.
  EOD retains the strongest 12 individual packet-delta associations per
  futures contract, not a fictitious aggregate; different-contract rollover
  stays explicitly unavailable unless genuine comparable reference exists.
- Provider reconnect and generation change now clear stale primary projection,
  packet OI, native-IV, price/flow and directional states; retired provider
  IDs cannot re-enter. Exact roster revision fences external VPT-X reads.
  Restart re-reads only durable previous-session memory, then accumulates
  fresh 5-minute observations; no automatic historical replay/recovery.
- Synthetic local tests: 79 passed in backend importlib mode, including
  strict post-confirmation entry for all three scanners, same-expiry quote
  context, IV capture-conflict/epoch rejection, bounded full two-symbol
  mailbox, real transport pre-ACK, and actual VPT-X, Early Impulse and IV
  SQLite outbox restart/ambiguous-delivery dedup without sending Telegram.

Release blockers remain explicit: actual Angel One dedicated OI-update
timestamp and reliable Greeks are not supplied by the current canonical
inputs; no rate or gamma is invented. Cross-expiry adjusted rollover/synthetic
pricing needs genuine comparable broker data. The new thresholds need
forward/live calibration. Targeted synthetic validation is not proof of
profitability or uninterrupted zero-loss operation through arbitrary
overload. Existing default-off qualification and every mandatory CI gate are
preserved. On parent 73e7e38d the prior import failure was fixed and seven
workflows passed; the isolated-recorder paced job failed historical
materialization (2882/60000 observations over 500 ms, maximum 974.584 ms,
exact live/durable FIFO). The trace identifies elapsed storage/queue pressure
but does not prove a new deterministic recorder-code root cause. Do not
weaken durability, relax the gate, or claim this scanner patch fixed that
independent performance failure. Full new-head CI and production acceptance
remain required before merge/deploy. No automatic backup/archive/backtest/
historical recovery/replay or orders are enabled.
