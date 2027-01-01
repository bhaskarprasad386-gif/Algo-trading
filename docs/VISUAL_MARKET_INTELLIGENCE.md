# Visual Market Intelligence (VMI)

Additive, resource-isolated visual chart & Gemini Vision analysis module for `NIFTY` and `BANKNIFTY`.

## Architecture & Isolation Invariants
- **Existing Live Scanners Preserved**: `VPT-X Reversal`, `Early Impulse Pro`, and `Volatility Pulse Pro (IV Skew/Flip)` remain untouched.
- **Sole Broker WebSocket Owner**: Angel One remains the exclusive WebSocket owner (`SharedIndexOnlyWebSocketManager`). VMI never opens broker WebSockets or REST pollers.
- **Read-Only Market Data Access**: VMI reads `data_catalog` SQLite shards via `mode=ro` + `PRAGMA query_only=ON` (`ReadOnlyShardReader`) and approved latest snapshots from `BoundedMarketDataCache`.
- **Dedicated Persistence**: VMI writes only to `VMI_DB_PATH` (`./vmi_intelligence.sqlite3`, WAL mode) and stores opaque upload/chart files under `VMI_UPLOAD_DIR` and `VMI_CHART_CACHE_DIR`.
- **Resource & Latency Guards**: Bounded auto/manual queues, concurrency semaphores (`VMI_MAX_CONCURRENT_RENDERS=1`, `VMI_MAX_CONCURRENT_AI=1`), and automatic pause under CPU/RAM pressure (`VMI_CPU_LOAD_LIMIT_RATIO`, `VMI_MIN_FREE_MEMORY_MB`).

## Initial Production Configuration
- `VMI_ENABLED=true`
- `VMI_AUTO_ENABLED=true`
- `VMI_AUTO_SHADOW_MODE=true` (shadow mode initially)
- `VMI_MANUAL_ENABLED=true` (requires `Authorization: Bearer <token>`)
- `VMI_AI_SCANNER_INFLUENCE_ENABLED=false`
- `VMI_AUTO_TRADING_ENABLED=false`
- `GEMINI_API_KEY=<server-side secret>`
- `GEMINI_VISION_MODEL=gemini-2.5-flash`

## API Endpoints (`/api/v1/vmi`)
- `GET /api/v1/vmi/status` — Worker health, system pressure, circuit breaker, and quota telemetry.
- `GET /api/v1/vmi/analyses` — List persisted `AUTO_GENERATED` and `MANUAL_VISUAL` analyses.
- `GET /api/v1/vmi/analyses/{analysis_id}` — Fetch single validated analysis record.
- `GET /api/v1/vmi/charts/image/{analysis_id}` — Serve rendered PNG chart.
- `POST /api/v1/vmi/charts/generate` — (Auth) Generate auto chart and optional Vision AI analysis.
- `POST /api/v1/vmi/manual/upload` — (Auth) Upload 1–3 PNG/JPEG/WEBP screenshots (`MANUAL_VISUAL`, `research_only=true`).
- `GET /api/v1/vmi/compare` — Compare latest `AUTO_GENERATED` vs `MANUAL_VISUAL` for matching instrument/timeframe.
