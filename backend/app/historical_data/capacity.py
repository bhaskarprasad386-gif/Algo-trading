"""Report one-session scratch requirements from local catalog metadata only."""
import argparse
import json
from pathlib import Path
import shutil

from app.backtesting.drive_stream_verify import plan_drive_verification
from app.backtesting.journal_audit import scratch_plan


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--session", required=True)
    parser.add_argument("--snapshot")
    args = parser.parse_args()
    day = args.session
    pins = {day: args.snapshot} if args.snapshot else None
    row = plan_drive_verification(args.state, sessions=[day], pins=pins)[day]
    plan = scratch_plan(row["declared_bytes"], shutil.disk_usage(args.state).free, export=True)
    print(json.dumps(dict(session=day, snapshot=row["snapshot_id"], **plan)))
    return 75 if plan["shortfall_bytes"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
