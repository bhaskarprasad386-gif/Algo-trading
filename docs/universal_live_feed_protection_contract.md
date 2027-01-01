# Universal Live Feed Protection Contract (mandatory release gate)

## Scope
Applies to every change in VPT-X, Early Impulse Pro, Volatility Pulse Pro (IV), positioning, Telegram, dashboard, database, historical recorder, recovery controller, configuration, deployment and future modules. NIFTY/BANKNIFTY only; Angel One Shared Index Runner is the sole WebSocket owner.

## Non-negotiable invariants
1. Scanner and non-feed module exceptions, stalls, overload, queue overflow, disk lock, API timeout, or process death MUST NOT stop/restart/resubscribe the broker socket. Feed ownership changes only for independently confirmed broker/feed-owner faults or explicitly requested controlled lifecycle actions.
2. Feed tick reception and dispatch MUST NOT synchronously wait for SQLite writes, recorder materialization, scanner computation, Telegram/network calls, dashboards, or secondary consumers.
3. Each consumer has independent bounded queues and health/failure state. A degraded consumer is fenced locally; never reclassify it as a feed-owner fault.
4. Acknowledged durable observations MUST retain zero-loss, FIFO, durable ACK semantics. An unavailable durable recorder MUST NOT fabricate ACKs. If durability cannot be satisfied, surface explicit admission failure/degraded status. Never claim scanner continuity unless its input path actually remains available and independently verified.
5. No new WebSocket owner, implicit socket reconnect, hidden auto-replay/backtest/archive/backup/recovery, or live orders. Automatic historical recovery remains disabled.
6. Live scanner processing/delivery gate <=500 ms; this does not apply to historical materialization. Do not relax thresholds to pass tests.
7. All implementations require code review for blocking I/O in feed callbacks, queue backpressure, lock sharing, thread/process lifecycles, and cross-module restart cascades.

## Required CI / production qualification
- Fault injection: each scanner crash and 60s stall; recorder 60s SQLite lock and child crash; Telegram timeout; dashboard and positioning worker crash; consumer queue saturation.
- Assert no broker socket close/reconnect/resubscribe and no change to socket generation due solely to consumer faults.
- Assert live feed ingress continues with monotonic accepted callback sequence and unchanged sole-owner identity; check live delivery <=500 ms under load.
- Assert degraded consumer is observable and isolated; no false durable ACK, no duplicate or lost acknowledged record, FIFO preserved.
- Assert controlled shutdown/restart and broker-originated reconnect still work; no orphan child, stale callback reattachment or extra owner.
- Test both market-open and market-closed states; verify live market behavior on a controlled non-trading production observation window before enabling deployment.
- CI PASS, measured production evidence, and explicit deployment authorization required before merge/deploy.

## Current limitation
This contract is a release requirement, not proof that existing runtime meets it. In particular, current feed publication still has durable-admission dependencies. PR #1069 remains draft until those paths are separated safely and qualified.
