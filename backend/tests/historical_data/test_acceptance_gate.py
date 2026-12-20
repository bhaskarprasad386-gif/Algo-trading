"""No network, broker, backup, or Drive access is needed for these tests."""
import json

import pytest

from app.historical_data.acceptance_gate import GATES, evaluate, main


def test_missing_evidence_is_never_ready():
    result = evaluate({"gates": {}})
    assert result["status"] == "NOT_READY"
    assert result["counts"]["PENDING"] == len(GATES)


def test_partial_or_failed_evidence_blocks_readiness():
    gates = {key: {"status": "PASS", "evidence": "audit/" + key, "sha256": "a" * 64}
             for key in GATES}
    gates["coverage_16_17_18"] = {"status": "PARTIAL"}
    assert evaluate({"gates": gates})["status"] == "NOT_READY"
    gates["coverage_16_17_18"] = {"status": "FAIL"}
    assert evaluate({"gates": gates})["counts"]["FAIL"] == 1


def test_all_gates_require_independent_evidence():
    gates = {key: {"status": "PASS", "evidence": "audit/" + key, "sha256": "a" * 64}
             for key in GATES}
    assert evaluate({"gates": gates})["status"] == "READY"
    gates["restore_sha256"].pop("evidence")
    with pytest.raises(ValueError, match="requires an evidence"):
        evaluate({"gates": gates})


@pytest.mark.parametrize("payload", [
    None, [], {"gates": []}, {"gates": {"invented": {"status": "PASS"}}},
    {"gates": {"disk_reserve": {"status": "READY"}}},
])
def test_invalid_evidence_rejected(payload):
    with pytest.raises(ValueError):
        evaluate(payload)


def test_cli_exit_codes(tmp_path, capsys):
    path = tmp_path / "evidence.json"
    path.write_text(json.dumps({"gates": {}}))
    assert main(["--evidence", str(path)]) == 2
    assert json.loads(capsys.readouterr().out)["status"] == "NOT_READY"
    path.write_text("{not-json")
    assert main(["--evidence", str(path)]) == 1
    assert json.loads(capsys.readouterr().out)["status"] == "INVALID_EVIDENCE"
    path.write_text(json.dumps({"gates": {
        key: {"status": "PASS", "evidence": "audit/" + key, "sha256": "a" * 64} for key in GATES
    }}))
    assert main(["--evidence", str(path)]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "READY"


def test_pass_rejects_missing_or_malformed_digest():
    gates = {key: {"status": "PASS", "evidence": "audit/" + key,
                   "sha256": "a" * 64} for key in GATES}
    for bad in (None, "", "A" * 64, "x" * 64, "a" * 63):
        gates["restore_sha256"]["sha256"] = bad
        with pytest.raises(ValueError, match="SHA256"):
            evaluate({"gates": gates})


def test_future_capacity_is_fixture_based_not_real_history():
    assert "month_30_fixture" in GATES
    assert "year_365_fixture" in GATES
    assert "one_month_benchmark" not in GATES
    assert "year_365_benchmark" not in GATES
    assert evaluate({"gates": {}})["status"] == "NOT_READY"
