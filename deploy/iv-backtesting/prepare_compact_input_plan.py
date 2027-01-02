"""Manual metadata-only bridge from compact reports to dashboard input plan.

Reads only explicitly pinned bounded JSON files in the fixed input root.
Never opens SQLite files, copies data, installs a catalog or starts replay.
The exact worker independently checks all archive bytes and coverage.
"""
import argparse
from datetime import date, datetime
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

# Explicit sibling import also works under python -I from a reviewed checkout.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from prepare_vps_catalog import (ROOT, MAX_JSON, file_metadata, name_pin, read_pinned,
                                 require, strict_json, trusted_root)

INDICES = ("NIFTY", "BANKNIFTY")
ROLES = {"iv": "iv.sqlite3", "futures": "futures.sqlite3"}
MAX_COMPACT = 1024**3
TABLES = ("iv_option_observations", "iv_spot_observations", "data_catalog")
MINUTE_FLAGS = ("spot_source", "same_minute_native_pair", "future_source", "joint_same_minute")


def stage_names(day):
    return {"preparation": f"{day}-preparation.json", "manifest": f"{day}-manifest.json",
            "iv": f"{day}-iv.sqlite3", "futures": f"{day}-futures.sqlite3"}


def exact_int(value, expected):
    return type(value) is int and value == expected


def positive_int(value):
    return type(value) is int and value > 0


def report_pins(report, day):
    require(isinstance(report, dict)
            and report.get("contract") == "iv-compact-session-input-v1"
            and report.get("status") == "COMPACT_INPUTS_PREPARED"
            and report.get("session") == day and report.get("indices") == list(INDICES),
            "compact report date, status or index scope mismatch")
    require(all(report.get(key) is False for key in (
        "native_receipt_bundle_supplied", "runtime_parity", "replay_executed",
        "live_feed_continuity_certified", "authorizes_replay_orders_or_deployment")),
        "unexpected compact report authority")
    files = report["files"]
    require(isinstance(files, dict) and set(files) == set(ROLES.values()),
            "compact report roles mismatch")
    pins = {}
    for role, name in ROLES.items():
        info = files[name]
        require(isinstance(info, dict) and set(info) == {"sha256", "bytes"}
                and positive_int(info["bytes"]) and info["bytes"] <= MAX_COMPACT,
                "compact report file size invalid")
        pins[role] = name_pin({"name": name, "sha256": info["sha256"]})
    require(pins["iv"]["sha256"] != pins["futures"]["sha256"], "duplicate compact archive bytes")
    projections = report["projections"]
    require(isinstance(projections, dict) and set(projections) == set(TABLES),
            "missing compact projection evidence")
    for table in TABLES:
        row = projections[table]
        require(isinstance(row, dict) and set(row) == {"rows", "ordered_projection_sha256"}
                and positive_int(row["rows"]) and row["rows"] <= 10_000_000,
                "invalid compact projection counts")
        name_pin({"name": table, "sha256": row["ordered_projection_sha256"]})
    coverage = report["coverage"]
    require(coverage.get("date") == day and coverage.get("coverage_errors") == []
            and coverage.get("runtime_parity") is False and coverage.get("signals_generated") is False
            and set(coverage["indices"]) == set(INDICES),
            day + ": compact export has incomplete or inconsistent historical coverage")
    for symbol in INDICES:
        row = coverage["indices"][symbol]
        require(row.get("status") == "FULL_REGULAR_MINUTE_COVERAGE_RECONSTRUCTED"
                and row.get("coverage_errors") == [] and row.get("strict_native_receipts_ready") is False,
                day + ": " + symbol + " incomplete compact coverage")
        stats = row["coverage"]
        require(all(exact_int(stats.get(key), 375) for key in ("minutes", "joint_minutes", "futures_minutes"))
                and positive_int(stats.get("spot_frames")), day + ": " + symbol + " missing session minutes")
        quality = stats["data_quality"]
        require(quality.get("contract") == "iv-minute-evidence-v1"
                and exact_int(quality.get("minute_count"), 375)
                and quality.get("receipt_bundle_supplied") is False
                and quality.get("native_receipt_contents_verified") is False
                and all(exact_int(quality["covered_minutes"].get(flag), 375)
                        and quality["missing_minute_ranges"].get(flag) == [] for flag in MINUTE_FLAGS),
                day + ": " + symbol + " missing same-minute source evidence")
    return pins


def verify_manifest(manifest, pins):
    expected = {"contract": "iv-archive-readiness-manifest-v1",
                "files": [{"kind": "SQLITE", **pins[role]} for role in ROLES],
                "sets": [{"id": "compact-session", "iv_db": ROLES["iv"],
                          "futures_db": ROLES["futures"], "native_receipts_db": None}]}
    require(manifest == expected, "compact manifest differs from pinned preparation report")


def compile_plan(sessions, *, today, root=ROOT, move_bps=None):
    require(isinstance(sessions, (list, tuple)) and 1 <= len(sessions) <= 31,
            "one to 31 explicit dates required")
    require(move_bps is None or (type(move_bps) in (float, int) and math.isfinite(move_bps)
                                 and 0 < move_bps <= 1000), "invalid explicit movement threshold")
    result, evidence = {}, []
    for day, report_sha in sessions:
        require(isinstance(day, str) and date.fromisoformat(day).isoformat() == day
                and date.fromisoformat(day) < today and day not in result,
                "unique explicit past session date required")
        names = stage_names(day)
        report = strict_json(read_pinned(root, {"name": names["preparation"], "sha256": report_sha}))
        pins = report_pins(report, day)
        manifest_pin = {"name": names["manifest"], "sha256": report["manifest_sha256"]}
        manifest = strict_json(read_pinned(root, manifest_pin))
        verify_manifest(manifest, pins)
        row = {}
        for role in ROLES:
            size = file_metadata(root, names[role], MAX_COMPACT).st_size
            require(size == report["files"][ROLES[role]]["bytes"],
                    day + ": staged compact file size differs from pinned report")
            row[role] = {"name": names[role], "sha256": pins[role]["sha256"]}
        result[day] = {**row, "move_bps": move_bps}
        evidence.append({"date": day, "preparation_sha256": report_sha,
                         "manifest_sha256": manifest_pin["sha256"],
                         "status": "REPORTED_FULL_COVERAGE_PENDING_ISOLATED_PREFLIGHT",
                         "archive_hashes_verified_on_vps": False,
                         "coverage_recalculated_on_vps": False})
    return {"contract": "iv-dashboard-detached-input-plan-v1", "sessions": result}, evidence


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session", nargs=2, metavar=("DATE", "PREPARATION_SHA256"),
                        required=True, action="append")
    parser.add_argument("--move-bps", type=float)
    args = parser.parse_args()
    base = {"contract": "iv-dashboard-compact-handoff-v1", "replay_executed": False,
            "catalog_installed": False, "production_certified": False}
    try:
        require(os.geteuid() == 0, "explicit root operator required")
        trusted_root(ROOT)
        plan, evidence = compile_plan(args.session, today=datetime.now(ZoneInfo("Asia/Kolkata")).date(),
                                      move_bps=args.move_bps)
        raw = (json.dumps(plan, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode()
        require(len(raw) <= MAX_JSON, "input plan size exceeded")
        # Only success writes an exact canonical input plan to stdout.
        # The operator may save it separately; this tool never creates files.
        print(json.dumps({**base, "status": "PROPOSED_INPUT_PLAN", "input_plan_sha256": sha256(raw).hexdigest(),
                          "sessions": evidence}, sort_keys=True), file=sys.stderr)
        sys.stdout.buffer.write(raw)
        return 0
    except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError, RecursionError) as exc:
        print(json.dumps({**base, "status": "BLOCKED", "reason": str(exc)}, sort_keys=True), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
