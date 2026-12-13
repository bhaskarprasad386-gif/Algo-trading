# Synthetic session-span compact recovery qualification

New dedicated CI workflow uses a real SQLite source journal/spool, receipt
proof reader, private FULL-sync compact checkpoint and actual exec workers.
Synthetic timestamps span 09:15 to 15:29:59 IST, one fixed synthetic trading
day. 10 observations per cycle: both spots and futures, both exact CE/PE
pairs, and unselected option traffic. Each lane consumes five selected
observations per cycle (own spot/future/CE/PE plus cross spot). NIFTY weekly,
BANKNIFTY monthly; stable roster, one provider transition per selected key.
One 32769-position genuine reservation hole tests continuation beyond the
previous reconstruction numeric cap without fabricating observations.

PR run: 360 cycles = 3600 source observations, 1800 selected per lane.
Manual workflow default 3600 cycles = 36000 source observations; configurable
120..6000 cycles. Each index independently compares one-page checkpointing
against four-page grouping with an actual worker kill at mid-run,
confirmed retirement, compact restore and exact final worker-byte digest
equality. Source admission is batched before replay; lanes run serially.
This is session-duration clock coverage and offline synthetic stress,
NOT real-market-rate, concurrent live-feed, actual full-session tick
capture or VPS certification. No new production runtime path.

Report captures group p50/p95/p99/max, commit p95/max, restore time, parent
process CPU, reaped child CPU, sampled parent RSS and child VmHWM, sampled
SQLite/WAL lengths, final DB/WAL lengths, max worker blob size, logical
blob bytes and export/commit counts. Child VmHWM is sampled before kill
and retirement, not cgroup memory; file lengths are not physical I/O.
Parent CPU includes any source threads in this process. No arbitrary
latency thresholds or performance claims; workflow fails on source count,
receipt, restore, idle-write, generation, retirement, digest or grouping
regression, and has a bounded 30-minute CI job limit. Resource metrics
are evidence for later VPS-specific acceptance thresholds. No live alerts,
broker, strategy formulas, deployment or activation.

## Failure localization (d8264cf)
Exact-head run 49094799297, job 151019240615 failed with generic
NONRETRYABLE_RECOVERY_FAULT. No original exception or partial resource
measurements were emitted, so root cause is unconfirmed. New synthetic-only
supervisor instrumentation retains original traceback on unexpected faults,
index, grouping and durable cursor, and archives stderr. On failure, replay
up to 4096 source observations in a fresh private diagnostic checkpoint
using the same dispatcher and JSON wire types, with full fresh restore and
byte parity at each group. This exposes codec errors masked by subprocess
fencing without changing production exception contracts. A successful
local diagnostic does NOT waive the failed subprocess qualification. The
original exception is re-raised. No thresholds reduced and concurrent
benchmark deferred until failure diagnosis is available.
