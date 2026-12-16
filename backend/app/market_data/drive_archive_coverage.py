"""Conservative historical archive sequence coverage audit.

Read-only manifest checker. Sequence coverage is only one necessary condition:
cloud readback, source seals, and stable roster evidence remain separate gates.
"""


def verify_sequence_coverage(observations, expected_first, expected_last, *,
                             expected_count=None, expected_logical_sha256=None,
                             archive_report=None):
    if (type(expected_first) is not int or type(expected_last) is not int
            or expected_first < 0 or expected_last < expected_first):
        raise ValueError("invalid expected sequence bounds")
    if expected_count is not None and (
            type(expected_count) is not int or expected_count < 1):
        raise ValueError("invalid expected count")
    if not observations:
        return {"state": "COVERAGE_MISSING", "deletion_allowed": False}
    seen = set()
    for item in observations:
        sequence = item["sequence"]
        if type(sequence) is not int or sequence < 0:
            raise ValueError("invalid sequence")
        if sequence in seen:
            return {"state": "COVERAGE_DUPLICATE", "sequence": sequence,
                    "deletion_allowed": False}
        seen.add(sequence)
    expected_span = expected_last - expected_first + 1
    if len(seen) != expected_span or min(seen) != expected_first or max(seen) != expected_last:
        return {"state": "COVERAGE_GAP_OR_OUT_OF_RANGE",
                "observed_count": len(seen), "expected_span": expected_span,
                "deletion_allowed": False}
    if expected_count is not None and len(seen) != expected_count:
        return {"state": "COVERAGE_COUNT_MISMATCH", "deletion_allowed": False}
    if archive_report is None or expected_logical_sha256 is None:
        return {"state": "COVERAGE_AWAITING_ARCHIVE_PROOF", "deletion_allowed": False}
    if (not isinstance(expected_logical_sha256, str) or
            len(expected_logical_sha256) != 64 or
            any(ch not in "0123456789abcdef" for ch in expected_logical_sha256)):
        raise ValueError("invalid logical digest")
    if (archive_report.get("logical_sha256") != expected_logical_sha256 or
            archive_report.get("records") != len(seen) or
            archive_report.get("max_sequence") != expected_last):
        return {"state": "COVERAGE_ARCHIVE_MISMATCH", "deletion_allowed": False}
    return {"state": "SEQUENCE_COVERAGE_VERIFIED_READ_ONLY",
            "observed_count": len(seen), "first_sequence": expected_first,
            "last_sequence": expected_last, "deletion_allowed": False}
