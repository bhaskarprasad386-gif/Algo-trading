"""Production unit defaults must opt in together; offline defaults stay unchanged."""
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


def _environment(name):
    service = (ROOT / "deploy" / name).read_text()
    return dict(line.removeprefix("Environment=").split("=", 1)
                for line in service.splitlines() if line.startswith("Environment="))


def test_production_market_intelligence_enforcement_is_consistent():
    backend = _environment("algo-trading.service")
    vptx = _environment("algo-vptx.service")
    assert backend["ALGO_MARKET_INTELLIGENCE_MODE"] == "enforce"
    assert vptx["ALGO_MARKET_INTELLIGENCE_MODE"] == backend["ALGO_MARKET_INTELLIGENCE_MODE"]
    assert backend["ALGO_PRIMARY_LIVE_ISOLATION"] == "1"
    assert "ALGO_PRIMARY_LIVE_ISOLATION" not in vptx
    assert backend["IV_DURABLE_SPOOL_ENABLED"] == "1"
