"""Compact certification diagnostics and a local read-only evidence viewer."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import re
import sqlite3


def describe(evidence, key, *, reused):
    result = dict(status=evidence["status"], key=key, reused=reused)
    if result["status"] == "READY":
        return result
    reasons = {}
    if evidence["coverage_status"] == "UNSPECIFIED":
        reasons["NO_EXPECTED_ROSTER"] = True
    if not evidence["rows"]:
        reasons["EMPTY_PARTITION"] = True
    for token, info in sorted(evidence["instruments"].items()):
        if info.get("expectation") == "MISSING":
            reasons.setdefault("MISSING_INSTRUMENT", []).append(token)
        gaps = info.get("gap_evidence") or {}
        if not gaps and info.get("missing_expected_ranges"):
            reasons.setdefault("UNEXPLAINED_GAP", {})[token] = info["missing_expected_ranges"]
        for group, code in (("source_data_missing", "OPERATOR_REPORTED_GAP"),
                            ("unexplained", "UNEXPLAINED_GAP")):
            if gaps.get(group):
                reasons.setdefault(code, {})[token] = gaps[group]
    for field, code in (("unconfirmed_trade_minutes", "TRADE_DATE_UNCONFIRMED"),
                        ("later_trade_tokens", "LATER_TRADE_DATE"),
                        ("missing_fields", "MISSING_FIELDS"),
                        ("duplicate_keys", "DUPLICATE_EVENT_KEYS")):
        if evidence.get(field):
            reasons[code] = evidence[field]
    if evidence["excessive_gaps"]:
        reasons["GAP_LIMIT_EXCEEDED_NS"] = {
            token: evidence["scoped_max_gap_ns"][token] for token in evidence["excessive_gaps"]}
    result.update(reasons=reasons, required_minutes=evidence["required_minutes"],
                  covered_minutes=evidence["all_required_observed_minutes"])
    return result


def read_evidence(state, key):
    if not re.fullmatch("[a-f0-9]{64}", key):
        raise ValueError("invalid quality report key")
    path = Path(state) / "quality-v1.sqlite3"
    if path.is_symlink() or not path.is_file():
        raise ValueError("quality database missing or unsafe")
    with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro", uri=True)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA query_only=ON")
        row = db.execute("SELECT report FROM evidence WHERE id=?", (key,)).fetchone()
    if not row:
        raise ValueError("quality report not found")
    return json.loads(row[0])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--key", required=True)
    args = parser.parse_args()
    try:
        report = read_evidence(args.state, args.key)
    except (ValueError, sqlite3.Error) as exc:
        parser.error(str(exc))
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
