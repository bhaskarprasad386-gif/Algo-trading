import pytest

from app.historical_data.quality_report import describe, read_evidence


def test_gaps_keep_distinct_attribution():
    evidence = dict(status="PARTIAL", rows=200, required_minutes=375,
                    all_required_observed_minutes=89, excessive_gaps=[],
                    coverage_status="GAPS", instruments={
                        "NFO:1": dict(expectation="GAPS", gap_evidence=dict(
                            source_data_missing=["09:15-14:00"], unexplained=["14:15-14:16"]))},
                    unconfirmed_trade_minutes={"NFO:1":["14:16-14:17"]})
    report = describe(evidence, "k", reused=False)
    assert report["covered_minutes"] == 89
    assert report["reasons"] == {
        "OPERATOR_REPORTED_GAP":{"NFO:1":["09:15-14:00"]},
        "UNEXPLAINED_GAP":{"NFO:1":["14:15-14:16"]},
        "TRADE_DATE_UNCONFIRMED":{"NFO:1":["14:16-14:17"]}}


def test_viewer_never_creates_missing_database(tmp_path):
    for key in ("invalid", "a"*64):
        with pytest.raises(ValueError):
            read_evidence(tmp_path, key)
    assert not list(tmp_path.iterdir())


def test_legacy_gap_without_attribution():
    evidence = dict(status="PARTIAL", rows=100, required_minutes=375,
                    all_required_observed_minutes=90, excessive_gaps=[],
                    coverage_status="GAPS", instruments={
                        "FUT": dict(expectation="GAPS", missing_expected_ranges=["09:15-14:00"])})
    assert describe(evidence, "k", reused=True)["reasons"] == {
        "UNEXPLAINED_GAP": {"FUT": ["09:15-14:00"]}}
