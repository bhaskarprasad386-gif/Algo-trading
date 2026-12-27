"""Contract tests for the read-only production probe (no external messages)."""
import json
import textwrap
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = (ROOT / "deploy/vps-health-probe.sh").read_text() + (ROOT / ".github/workflows/vps-health-probe.yml").read_text()
SOURCE = textwrap.dedent(WORKFLOW[
    WORKFLOW.index("def iv_telegram_evidence("):
    WORKFLOW.index('print("IV_TELEGRAM_EVIDENCE=')
])
ns = {}
exec(compile(SOURCE, "vps-health-probe:iv_telegram_evidence", "exec"), ns)
evidence = ns["iv_telegram_evidence"]


def sample():
    return {"status": "ok", "runtime": {
        "telegram_configuration": {"enabled": True, "configured": True, "bot_token": "SECRET"},
        "telegram_delivery": {"worker_alive": True, "status": "READY",
                              "supported_underlyings": ["NIFTY", "BANKNIFTY"],
                              "by_underlying": {}},
    }}


def test_ready_is_not_actual_delivery():
    result = evidence(sample(), "200")
    assert result["readiness"] == "READY"
    assert result["dual_index_scope"] is True
    assert all(r["delivery_evidence"] == "NOT_CONFIRMED" for r in result["by_underlying"].values())
    assert "SECRET" not in json.dumps(result)


def test_independent_recorded_delivery_and_failure():
    payload = sample()
    delivery = payload["runtime"]["telegram_delivery"]
    delivery["by_underlying"] = {
        "NIFTY": {"status": "SENT", "last_attempt_ns": 123, "last_error": "SECRET"},
        "BANKNIFTY": {"status": "FAILED", "last_attempt_ns": 124},
    }
    result = evidence(payload, "200")
    assert result["by_underlying"]["NIFTY"]["delivery_evidence"] == "SENT_RECORDED"
    assert result["by_underlying"]["BANKNIFTY"]["delivery_evidence"] == "NOT_CONFIRMED"
    assert "SECRET" not in json.dumps(result)
    assert evidence(payload, "503")["readiness"] == "UNKNOWN"
    assert evidence(payload, "503")["by_underlying"]["NIFTY"]["delivery_evidence"] == "NOT_CONFIRMED"


def test_missing_config_dead_worker_wrong_scope_and_unknown_state():
    payload = sample()
    payload["runtime"]["telegram_configuration"]["configured"] = False
    assert evidence(payload, "200")["readiness"] == "CONFIG_REQUIRED"
    for key, value in (("worker_alive", False), ("supported_underlyings", ["NIFTY"])):
        payload = sample()
        payload["runtime"]["telegram_delivery"][key] = value
        assert evidence(payload, "200")["readiness"] == "NOT_READY"
    payload = sample()
    payload["runtime"]["telegram_delivery"]["status"] = "UNCERTAIN"
    assert evidence(payload, "200")["readiness"] == "DEGRADED"
    assert evidence({}, "200")["readiness"] == "UNKNOWN"


def test_invalid_timestamp_never_implies_delivery():
    payload = sample()
    for invalid in (None, True, -1, "123"):
        payload["runtime"]["telegram_delivery"]["by_underlying"]["NIFTY"] = {"status": "SENT", "last_attempt_ns": invalid}
        assert evidence(payload, "200")["by_underlying"]["NIFTY"]["delivery_evidence"] == "NOT_CONFIRMED"


def test_both_history_endpoints_and_strict_public_checks():
    assert "history?underlying=NIFTY" in WORKFLOW
    assert "history?underlying=BANKNIFTY" in WORKFLOW
    assert "http://127.0.0.1:3000/strategies/iv-skew-flip" in WORKFLOW
    public = WORKFLOW.split("      - name: Check public HTTPS trust", 1)[1]
    assert "--insecure" not in public and "curl -k" not in public
    assert public.count("curl -q --proto '=https'") == 2
    assert 'PUBLIC_IV_ROUTE_HTTP=NOT_TESTED_UNTRUSTED' in public
    assert "'200 text/html'" in public


def test_tls_shell_reports_errors_even_with_actions_errexit():
    import subprocess
    import tempfile
    script = textwrap.dedent(WORKFLOW.split("      - name: Check public HTTPS trust", 1)[1]
                            .split("        run: |\n", 1)[1]
                            .split("      - name: Upload VPS health evidence", 1)[0])
    with tempfile.TemporaryDirectory() as tmp:
        script = script.replace("/tmp/vps-health-probe.txt", tmp + "/probe.txt")
        for health_rc, route, expected in (
            (60, "200 text/html", "PUBLIC_HTTPS_TRUST=NOT_VERIFIED curl_exit=60"),
            (0, "200 text/html; charset=utf-8", "PUBLIC_IV_ROUTE_HTTP=PASS"),
            (0, "301 text/html", "PUBLIC_IV_ROUTE_HTTP=FAIL"),
            (0, "200 application/json", "PUBLIC_IV_ROUTE_HTTP=FAIL"),
        ):
            mock = """timeout() { printf 'MOCK_WSS_PROBE\n'; }
            curl() {
                if [[ "$*" == */health ]]; then
                    if [[ "$1" != "-q" ]]; then return 9; fi
                    if [[ "$HEALTH_RC" != 0 ]]; then printf 000; return "$HEALTH_RC"; fi
                    printf 200
                else
                    printf 'ROUTE_REQUESTED\n' >&2
                    printf '%s' "$ROUTE"
                fi
            }
            """
            result = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", mock + script],
                                    env={"HEALTH_RC": str(health_rc), "ROUTE": route, "PATH": "/usr/bin:/bin"},
                                    capture_output=True, text=True, check=True)
            assert expected in result.stdout
            assert ("ROUTE_REQUESTED" in result.stderr) == (health_rc == 0)
