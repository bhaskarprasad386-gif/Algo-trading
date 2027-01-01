# Visual Market Intelligence (VMI)

Research-only chart and Gemini Vision analysis for NIFTY and BANKNIFTY.

## Production isolation

- `algo-vmi.service` owns the scheduler, image parsing/rendering, provider API,
  cache and result store. It runs with a distinct dynamic UID and cgroup, 25% of
  one CPU, 512 MiB memory cap, lower CPU/I/O scheduling priority, restricted
  writable paths and independent restart/stop.
- The main FastAPI service exposes only a bounded, async Unix-socket facade for
  existing API compatibility. One POST and four GETs may be in-flight; there
  is no waiting admission queue, synchronous AI work, local fallback or shared
  database connection. Failure returns a VMI-only 503/504.
- The existing Shared Runner publisher atomically publishes
  `/run/algo-vptx-feed/tape.json`. VMI independently reads that <=2 MiB mailbox
  once every five seconds when resources permit. It never modifies the publisher,
  subscribes to brokers, reads the live recorder SQLite database, waits for
  durable ACKs, participates in recorder FIFO, or imports the live scanners.
- The VMI-only cached spot observations are deduplicated and expire/cap within
  VMI state. No fabricated volume, options PCR, IV or option OI is returned
  from the spot tape. Gaps are not backfilled from recorder shards; warm-up
  and missing/stale history are visible. 1h/1d requested charts may have
  insufficient history; long historical/option-chart inputs can use manual
  uploads. No extra recording or archive of the live journal is performed.
- Only allowlisted VMI/Gemini/auth settings are copied into a private service
  credential, not broker keys. VMI shadow mode is forced ON, scanner influence
  OFF and trading OFF. No VMI dependency in the feed systemd unit.
- VMI writes to `/var/lib/algo-vmi/` only, with its own bounded state. Legacy
  VMI records in the previous backend paths are left intact, not migrated
  automatically or deleted. If needed, request a controlled VMI-only migration.

## Scheduling and provider behavior

The automatic producer checks exchange-session hours, fresh tape timestamps and
system pressure; schedules each closed 5m/15m candle at most once per running
scheduler for each index, with no automatic historical replay. Stale/missing/
insufficient history does not call vision. Without a Gemini key, only
deterministic chart results are produced. The existing provider quota/circuit
breaker remains active; the configured quota is process-local and logical
analysis requests (provider retries can make additional HTTP requests).
Manual upload and explicit chart-generation remain authenticated and
pressure-gated. VMI caches are research-only, not used by the three scanners.

## API (unchanged paths)

- GET `/api/v1/vmi/status`: actual worker/scheduler state, latest fresh tape,
  pressure deferrals, enqueues, data-quality outcomes, key configured (boolean),
  completed deterministic/AI counts, provider quota and circuit breaker.
- GET `/api/v1/vmi/analyses`, `/analyses/{analysis_id}`,
  `/charts/image/{analysis_id}`, `/compare`.
- POST `/api/v1/vmi/charts/generate` and `/api/v1/vmi/manual/upload`
  require authorization. Existing dashboard path `/visual-intelligence`.

## Release qualification

Local focused gate: `PYTHONPATH=backend python backend/tests/test_vmi_process_isolation.py -v`.
Full Backend/Integration/Three Scanner/Shared Index Admission CI must still pass.
On the VPS, independently verify:
```sh
systemctl status algo-vmi.service --no-pager
/opt/Algo-Trading/.venv/bin/python /opt/Algo-Trading/deploy/verify-vmi-isolation.py
curl -fsS http://127.0.0.1:8000/api/v1/vmi/status
```

No production disturbance is implied by a VMI-only fault: do not restart the
feed or relax the live <=500 ms or recorder durable ACK/FIFO/zero-loss gates.
A real Gemini request with valid credentials, a successful result for both
symbols, separate cgroups and market-live latency/recorder continuity under VMI
pressure/restart must be observed before claiming full production readiness.
