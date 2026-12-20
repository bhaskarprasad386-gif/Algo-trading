import hashlib

from app.historical_data.acceptance_gate import GATES
from app.historical_data.evidence_integrity import verify


def test_actual_evidence_files_are_verified(tmp_path):
    (tmp_path / "proof.txt").write_bytes(b"verified")
    digest = hashlib.sha256(b"verified").hexdigest()
    evidence = {"gates": {g: {"status": "PASS", "evidence": "proof.txt",
                              "sha256": digest} for g in GATES}}
    result = verify(evidence, tmp_path)
    assert result["status"] == "READY"
    assert result["evidence_integrity"] == "PASS"
    (tmp_path / "proof.txt").write_bytes(b"tampered")
    result = verify(evidence, tmp_path)
    assert result["status"] == "NOT_READY"
    assert len(result["evidence_failures"]) == len(GATES)


def test_path_escape_rejected(tmp_path):
    evidence = {"gates": {g: {"status": "PASS", "evidence": "../secret",
                              "sha256": "a" * 64} for g in GATES}}
    result = verify(evidence, tmp_path)
    assert result["status"] == "NOT_READY"
    assert result["evidence_integrity"] == "FAIL"


def test_missing_gate_is_not_ready(tmp_path):
    result = verify({"gates": {}}, tmp_path)
    assert result["status"] == "NOT_READY"
