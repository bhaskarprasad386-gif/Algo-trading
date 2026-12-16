from app.market_data.drive_archive_coverage import verify_sequence_coverage as verify


DIGEST = "a" * 64


def test_contiguous_coverage_requires_archive_proof():
    observations = [{"sequence": i} for i in range(5, 8)]
    result = verify(observations, 5, 7)
    assert result["state"] == "COVERAGE_AWAITING_ARCHIVE_PROOF"
    assert not result["deletion_allowed"]


def test_matching_archive_report_is_read_only():
    observations = [{"sequence": i} for i in range(5, 8)]
    report = {"logical_sha256": DIGEST, "records": 3, "max_sequence": 7}
    result = verify(observations, 5, 7, expected_count=3,
                    expected_logical_sha256=DIGEST, archive_report=report)
    assert result["state"] == "SEQUENCE_COVERAGE_VERIFIED_READ_ONLY"
    assert result["deletion_allowed"] is False


def test_missing_duplicate_and_out_of_range_sequences():
    assert verify([], 5, 7)["state"] == "COVERAGE_MISSING"
    assert verify([{"sequence": 5}, {"sequence": 5}], 5, 6)["state"] == "COVERAGE_DUPLICATE"
    assert verify([{"sequence": 5}, {"sequence": 7}], 5, 7)["state"] == "COVERAGE_GAP_OR_OUT_OF_RANGE"
    assert verify([{"sequence": 5}, {"sequence": 6}, {"sequence": 8}], 5, 7)["state"] == "COVERAGE_GAP_OR_OUT_OF_RANGE"


def test_logical_archive_mismatch():
    observations = [{"sequence": 5}, {"sequence": 6}]
    report = {"logical_sha256": "b" * 64, "records": 2, "max_sequence": 6}
    assert verify(observations, 5, 6, expected_logical_sha256=DIGEST,
                  archive_report=report)["state"] == "COVERAGE_ARCHIVE_MISMATCH"
