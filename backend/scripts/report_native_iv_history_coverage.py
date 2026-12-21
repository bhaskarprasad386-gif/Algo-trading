"""Offline native-IV history coverage report from a verified compressed archive.

A receipt records an Angel One REST response, not a synchronized WebSocket
quote. Coverage is reported per stream/expiry/contract and capture minute.
No trading signals, broker requests or automatic backtests.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import date, datetime
import gzip
import json
from pathlib import Path
from zoneinfo import ZoneInfo

from scripts.verify_native_iv_archive import verify_archive

IST = ZoneInfo("Asia/Kolkata")


def coverage(archive: Path, day: date):
    verified = verify_archive(archive, day)
    captures = defaultdict(int)
    observed = defaultdict(set)
    by_contract = defaultdict(lambda: {"captures": 0, "first_ns": None, "last_ns": None})
    invalid = 0
    with gzip.open(archive, "rt", encoding="ascii") as f:
        for line in f:
            row = json.loads(line)["capture"]
            stream = row["stream"]
            timestamp = row["captured_at_ns"]
            minute = datetime.fromtimestamp(timestamp / 1e9, IST).strftime("%H:%M")
            captures[stream] += 1
            observed[stream].add(minute)
            for value in row["values"]:
                if not isinstance(value, dict):
                    invalid += 1
                    continue
                if (value.get("underlying") not in ("NIFTY", "BANKNIFTY")
                    or value.get("option_type") not in ("CE", "PE")
                    or not isinstance(value.get("token"), str)
                    or not value.get("token")
                    or not isinstance(value.get("expiry"), str)
                    or not isinstance(value.get("strike"), (int, float))
                    or not isinstance(value.get("value"), (int, float))
                    or isinstance(value.get("value"), bool)
                    or not 0 < value["value"] <= 5
                    or value.get("source") != "ANGEL_ONE"
                    or value.get("captured_at_ns") != timestamp):
                    invalid += 1
                    continue
                key = (stream, value["expiry"], value["token"],
                       value["strike"], value["option_type"])
                item = by_contract[key]
                item["captures"] += 1
                item["first_ns"] = (timestamp if item["first_ns"] is None
                                    else min(timestamp, item["first_ns"]))
                item["last_ns"] = (timestamp if item["last_ns"] is None
                                   else max(timestamp, item["last_ns"]))
    summary = {}
    for stream in ("NIFTY_WEEKLY", "BANKNIFTY_MONTHLY"):
        contracts = [key for key in by_contract if key[0] == stream]
        summary[stream] = {
            "rest_captures": captures[stream],
            "distinct_capture_minutes": len(observed[stream]),
            "distinct_contracts": len(contracts),
            "ce_contracts": sum(key[-1] == "CE" for key in contracts),
            "pe_contracts": sum(key[-1] == "PE" for key in contracts),
        }
    return {"date": day.isoformat(), "archive_sha256": verified["archive_sha256"],
            "receipt_count": verified["receipts"], "invalid_native_values": invalid,
            "streams": summary,
            "research_qualified": False,
            "reason": "REST receipt coverage does not prove WS pairing, complete market session or alert replay"}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    print(json.dumps(coverage(args.archive, args.date), sort_keys=True))


if __name__ == "__main__":
    main()
