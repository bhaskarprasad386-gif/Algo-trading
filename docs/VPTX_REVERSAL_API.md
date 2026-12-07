# VPT-X live reversal scanner

## Isolation and ownership

VPT-X reads **only** accepted spot and current active futures observations from SharedIndexMarketDataRunner for NIFTY and BANKNIFTY. It opens no broker socket, makes no broker REST request, changes no subscription, and does not read the journal or trigger any order. Existing IV, Early Impulse, Bi-Directional and other strategies retain their existing runtimes.

- The Shared Runner already owns a bounded per-instrument observation history. A 500 ms best-effort daemon publisher takes a best-effort snapshot (at most 180 immutable record references per active spot/futures contract, maximum four contracts). Unchanged tapes publish a heartbeat at most once per second. Its state and runner lock acquisitions are non-blocking; it skips a cycle rather than waiting. Conversion to compact normalized fields and atomic file replacement occur outside feed locks, off the callback/event-loop path. No full feed health or options calculation is requested.
- Latest-only input mailbox in `/run/algo-vptx-feed/tape.json` (tmpfs); no unbounded FIFO, SQL, or acknowledgement. Consumer crashes, slow processing and restarts cannot feed back into Shared Runner recovery. Each input carries producer/runner generation, source timestamps and provider socket session IDs.
- `algo-vptx.service` is a separate unprivileged systemd worker: 20% CPU quota, 128 MiB memory limit, 8 tasks, low scheduling priority, no broker credentials or network, independently restarted and watched by systemd (12s watchdog). The service reads the mailbox and atomically publishes bounded results to `/run/algo-vptx/result.json`. The backend never waits for it; its failure is displayed, not treated as a feed failure.
- The page uses a dedicated read-only WebSocket, not repeated browser HTTP requests. One on-demand mailbox sampler per backend process (500 ms target, separate single-thread executor) shares the latest encoded snapshot across at most 16 browsers, with one replaceable queue slot per browser and one-second send timeout. No readers while no VPT-X browsers are subscribed; hidden tabs disconnect, reconnect backs off with jitter, and a missing push heartbeat for 2.5 seconds clears the page. API checks heartbeat, producer generation and quote age; the page drops candidates on connection loss and age expiry. Market-close returns NO LIVE TICKS. A restart/rotation/gap clears warmup and signal state.

## API

`WS /api/v1/scanner/vpt-x/live/ws` pushes initial and subsequent snapshots to the page, with no client control commands or journal writes. `GET /api/v1/scanner/vpt-x/live` remains the read-only diagnostic/recovery endpoint (not regularly polled by the page). It returns both indices, worker status, last tick age, current contract and monitored features, up to six candidates per index, source and safety flags. No route changes strategy state.

The old `/status`, `/evaluate` and `/signals` snapshot-test endpoints remain for the existing Bi-Directional page. Their manual/synthetic history cannot enter live results.

## Signal semantics and limitations

Three mirrored entry families (swing/exhaustion, compression, V-reversal), six candidates per index. The production path uses a separate causal early-entry evaluator; the manual snapshot engine remains unchanged.

- Stage 1 **ARMED / PRE-ARM ALERT** requires a real adverse impulse, pattern-specific geometry, weakening adverse price impact and proximity to its extreme. A normal WATCH is not an alert. The micro-pivot, structural invalidation and no-chase boundary freeze at the observed source timestamp.
- Stage 2 **TRIGGERED / EARLY ENTRY** requires a strictly later fresh source observation (maximum two seconds old), first local pivot break and short 1.5-second opposing inferred trade flow with impact decay. No full swing reclaim or completed reversal is required. The maximum entry distance is the lesser of four adaptive price units and 35% of the observed adverse impulse.
- An arm expires after 12 seconds. Crossing the boundary before a valid trigger is MISSED, never a retrospective alert. A previously observed entry is no longer active once beyond the boundary or four seconds old; it becomes EXPANSION. Invalidation is sticky, the original entry price/time remains unchanged. Reconnect, data gap, volume reset and source timestamp regression clear the setup and must not manufacture earlier alerts.
- The worker evaluates the newest published tape every 500 ms, not an unbounded tick backlog. Browser push is bounded and only active in a visible page. Both indices' PRE-ARM and current EARLY ENTRY alerts appear at the top with timestamps and prices. Active alerts group the same index and direction, preserving each pattern and its stage. Up to 24 actual alert transitions per index are kept in memory for the current continuous tape (latest 12 shown across both indices); repeated snapshots do not produce new events. History is separately labeled, never actionable, and clears on tape/session/generation reset. Expired events are not listed as actionable. This is page alerting only, not order execution or external messaging.

Replay of synthetic incremental prefixes demonstrates causality, not real-world profitability or prediction of a reversal. The first opposite price/flow observation is necessarily required for an entry; the PRE-ARM warning can precede it. Fast moves occurring between samples may be deliberately missed rather than chased.

Current Shared Runner quotes carry futures cumulative day volume, price, top-of-book sizes, OI and spot context. Signed traded-volume **proxy** uses cumulative volume differences and price versus previous quote; book sizes are not buy/sell trade volume. Missing/zero/crossed/abnormally wide quotes, low classified-flow coverage (60% minimum), gaps beyond 2.5s, missing session/source identity, stale spot/futures beyond 5s or fewer than 24 clean intervals keep the scanner in warmup/no-live-ticks. Input is capped at 180 observations per contract and 90 seconds. The seven evidence panels explicitly identify quote/flow proxies, futures positioning and spot/futures context. Cancel versus execution, queue replenishment event identity, true aggressor flags, order-level toxicity, dealer IV and market breadth are **not** claimed or synthesized. No additional subscriptions are requested to obtain them. Replay calibration and live-market shadow validation are required before asserting signal quality or production performance.

## Deployment and verification

Backend deployment installs and starts the optional worker without coupling its readiness to the feed health gate. Frontend deploy is also required for the existing `/strategies/vpt-x` route. Rollback removes or restarts only the optional worker as appropriate. Verify during a live session:

- `systemctl show algo-vptx.service -p ActiveState -p MainPID -p CPUQuotaPerSecUSec -p MemoryMax -p TasksMax -p NRestarts`
- `curl -fsS http://127.0.0.1:8000/api/v1/scanner/vpt-x/live`
- On the frontend, verify WebSocket upgrade and initial snapshot on `/api/v1/scanner/vpt-x/live/ws` with the deployed same-origin address (or explicitly allowed frontend origin); verify no periodic REST requests, bounded reconnect and stale-entry clearing.
- Compare shared feed and IV before/after worker stop/restart and load; confirm the same socket/subscription counts and no latency/backlog regression. Worker should become unavailable on heartbeat expiry, recover automatically, and never publish old generation signals.
- Check both indices' tape coverage and candidate reasons during actual market; market close and holidays must not produce live signals. Orders remain OFF.
