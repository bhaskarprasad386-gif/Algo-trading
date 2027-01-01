"""Service launch boundary: allowed VMI-only configuration, no broker secrets."""
from __future__ import annotations

import json
import os
from pathlib import Path

def main():
    credential = Path(os.environ["CREDENTIALS_DIRECTORY"]) / "config.json"
    config = json.loads(credential.read_text())
    for key, value in config.items():
        if key.startswith("VMI_") or key in {
            "GEMINI_API_KEY", "GEMINI_VISION_MODEL", "SECRET_KEY",
            "REAL_TRADING_OWNER_PASSWORD", "BOX_SPREAD_REAL_OWNER_PASSWORD",
        }:
            os.environ[key] = str(value)
    # These are hard production invariants, not configurable live switches.
    os.environ.update({
        "VMI_DB_PATH": "/var/lib/algo-vmi/vmi_intelligence.sqlite3",
        "VMI_UPLOAD_DIR": "/var/lib/algo-vmi/uploads",
        "VMI_CHART_CACHE_DIR": "/var/lib/algo-vmi/charts",
        "VMI_AI_SCANNER_INFLUENCE_ENABLED": "false",
        "VMI_AUTO_TRADING_ENABLED": "false",
        "VMI_AUTO_SHADOW_MODE": "true",
        "VMI_MAX_CONCURRENT_RENDERS": "1",
        "VMI_MAX_CONCURRENT_AI": "1",
    })
    import uvicorn
    uvicorn.run("app.vmi.service:app", uds="/run/algo-vmi/api.sock", workers=1,
                limit_concurrency=8, timeout_keep_alive=3, log_level="info")

if __name__ == "__main__":
    main()
