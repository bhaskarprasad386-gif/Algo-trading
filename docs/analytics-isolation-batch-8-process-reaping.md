# Analytics Isolation Batch 8 — Bounded Worker Process Reaping

## Finding

The worker supervisor used `Process.terminate()` followed by a one-second join in startup-failure cleanup and forced shutdown. A spawned handler can install a SIGTERM handler or become stuck during import/initialization. In that case, terminate alone does not prove the child has exited.

The previous cleanup path could clear the supervisor's process reference after the join timeout. That weakens the single-worker ownership invariant and can leave a child alive while the supervisor believes it has released the worker.

## Change

- Centralize child cleanup in `_terminate_process_bounded()`.
- Send TERM and wait for a bounded grace period.
- Escalate to `Process.kill()` when the child remains alive.
- Wait for a second bounded interval and verify process exit.
- If the child still cannot be reaped, raise an explicit failure and retain process/IPC ownership rather than clearing references or allowing a replacement generation.
- Apply the same cleanup path to startup failure and forced shutdown.

## Regression coverage

- A fake process that ignores TERM must receive KILL and be reaped.
- A process that remains alive after KILL must produce an explicit error.
- Existing supervisor lifecycle, recovery, cgroup fail-closed and shutdown tests remain part of exact-head Backend CI.

## Safety boundary

This change is confined to the opt-in analytics supervisor. It does not modify Shared Runner, broker WebSocket ownership, IV Skew Flip calculations, quote eligibility, expiry/strike selection, or scanner cadence. Analytics remains disabled by default and is not integrated into live feed callbacks.

No VPS deployment, service restart, PR merge, rebase, or live trading activation is included. Production process/cgroup behavior still requires target-VPS verification.
