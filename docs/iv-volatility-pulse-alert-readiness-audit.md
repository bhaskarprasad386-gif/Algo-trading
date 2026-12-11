# Volatility Pulse Pro — Telegram integrity and session readiness

## Branding and scope

Volatility Pulse Pro is the display/Telegram name for IV Skew / IV Flip,
Gamma Blast and the existing IV Volume Momentum / OI Wall Rejection
early-entry rules. Keep stable route `/strategies/iv-skew-flip`, WebSocket
channel, API contracts, strategy IDs, exact NIFTY weekly (26) and BANKNIFTY
monthly (22) rosters, and the existing configured Telegram destination.
No new broker calls/subscriptions, no new order authority, no strategy
threshold change. Model IV remains a separate analytical signal lane; it
does not authorize the existing Telegram trade alerts.

## Findings and repairs

- A queued prior-session alert could be claimed by the Telegram thread
  before the refresh worker's lifecycle expiry sweep. Production dispatch
  now checks actual alert date, contract expiry and available current-leg
  exchange source timestamps before both claim authorization and POST.
  Same-session age is still diagnostic; delayed OI and historical baselines
  are not subjected to these session source checks.
- Missing credentials previously consumed the real send-attempt budget.
  WAITING_CONFIG defers the row without consuming attempts. Invalid JSON
  or mismatched event identity fails terminally instead of leaving a poison
  IN_FLIGHT row waiting for lease expiry.
- Delivery finalization now uses a DB-side conditional update guarded by
  both IN_FLIGHT status and the exact lease token. A retired owner cannot
  overwrite another worker's terminal outcome. Expired ownership before
  actual dispatch is rejected.
- Provider 429 (HTTP status or Bot API error body) respects Retry-After.
  Within the runtime a shared sender pause protects both indices and
  operational notices from repeatedly burning retries. The row-specific
  retry deadline is durable; the shared provider pause is runtime-local.
  Ambiguous network results remain UNCERTAIN and are never blindly retried.
  A provider rejection is FAILED. No credentials or provider URLs are
  emitted in status. Trade notifications retain their FIFO priority.
- HTML message reasons/history are bounded and escaped, and all new
  outgoing notices/trade alerts use the same scanner name.

## Session LIVE notification

The ordinary NSE regular-session gate uses the repository's versioned
equity/F&O calendar (09:15–15:30 IST, weekends/known holidays excluded).
It is not a timer that blindly sends at 09:15. On a successful existing
runtime refresh, each index independently must have:

1. Spot and all exact active option quote identities from this exchange
   session, with valid timestamps and correct centered strike grid.
   Earlier same-session data is valid regardless of tick age.
2. Actual ATM CE and PE broker-native IV, actual same-session capture
   timestamps, at least two matched skew pairs, and a successful alert
   evaluation of that roster. The message shows native IV coverage, not
   an assertion of full Greeks coverage if some valid pairs are missing.
3. Before dispatch, a running refresh worker and heartbeat, non-retired
   exact roster/ATM/expiry and a connected relevant Shared Runner socket
   (3:0 for NIFTY; 3:1 for BANKNIFTY). Recovery/close-timeout states fail
   closed. The unrelated index or futures socket does not gate this notice.
4. Actual Model IV lane status is included separately (e.g. CONFIG_REQUIRED,
   WAITING, PARTIAL, LIVE). Baseline/strategy state can remain WATCH.
   No operational message claims a qualified trade or places an order.

The existing Telegram worker consumes bounded in-memory evidence only after
higher-priority trade alerts. All new health-notice SQL and Telegram I/O
occur off the refresh/feed callbacks. There is no additional worker or socket.
The new `iv_session_notices` table is created idempotently during startup
migration under the existing advisory lock; composite primary key
(session_date, stream), so each underlying can be acknowledged once per day
across restarts. No insertion into trade-alert history/cooldown/event tables.
PENDING/WAITING_CONFIG/RETRY can recover during that session; SENT, FAILED
and UNCERTAIN are terminal. Expired in-flight claims are never replayed.
If market closes first, no old LIVE notice is sent in the next session.
Only normal scheduled sessions are handled; special/changed exchange hours
require the maintained calendar. A notice can be delayed/missing if real
readiness, credentials, DB, provider or connection is not available.

The IV page reports per-index notice delivery/readiness, Telegram runtime
status and provider pause. A record not yet loaded is NOT CONFIRMED, not
a fake SENT or a false negative claim after restart.

## Evidence and verification boundaries

Deterministic tests exercise both complete rosters, one-hour-old same-session
inputs, holiday/pre-market/close, partial and duplicate roster, future clocks,
missing ATM IV, independent connected groups, exact rollover, heartbeat,
readiness revocation between claim/send, restart deduplication, concurrent
claim and expired lease, missing credentials, rate limit, ambiguous provider
outcome, stale session trade messages, damaged outbox and final token CAS.
Runtime-to-durable-notice integration and branded transport use synthetic
market evidence and mocked network; no actual Telegram message is sent.

Linux CI, PostgreSQL migration, production host readiness, real Angel One
records and real Telegram delivery are separate acceptance gates. The prior
Model IV lane still requires its isolated service configuration/certification.
