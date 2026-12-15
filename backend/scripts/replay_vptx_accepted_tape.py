#!/usr/bin/env python3
"""Explicit, bounded capture and offline replay; never starts app services."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
import time

from app.scanner.vptx_live_mailbox import FEED_PATH, MAX_FEED_BYTES, read_snapshot
from app.scanner.vptx_replay import MAX_CORPUS_BYTES, MAX_FRAMES, replay, validate_frame


def capture(source, destination, *, frames, interval):
    if not 1 <= frames <= MAX_FRAMES or not .5 <= interval <= 60:
        raise ValueError("capture requires 1–10000 samples at >=0.5 seconds")
    # Exclusive private file; never overwrite source, other captures or runtime.
    if destination.resolve() == source.resolve() or str(destination.resolve()).startswith("/run/"):
        raise ValueError("capture must use a detached output path outside /run")
    digest = sha256()
    count = size = 0
    fd = os.open(destination, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as output:
        for i in range(frames):
            if i:
                time.sleep(interval)
            data = validate_frame(read_snapshot(source, max_bytes=MAX_FEED_BYTES))
            encoded = json.dumps(data, separators=(",", ":"), allow_nan=False).encode()+b"\n"
            if len(encoded) > MAX_FEED_BYTES+1 or size+len(encoded) > MAX_CORPUS_BYTES:
                break
            output.write(encoded)
            size += len(encoded)
            digest.update(encoded)
            count += 1
        output.flush()
        os.fsync(output.fileno())
    if not count:
        raise ValueError("no frames captured")
    return {"frames": count, "bytes": size, "sha256": digest.hexdigest(),
            "source_kind": "captured_accepted_mailbox", "lossless": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="command", required=True)
    cap = subs.add_parser("capture", help="read the existing mailbox; no broker or API")
    cap.add_argument("destination", type=Path)
    cap.add_argument("--source", type=Path, default=FEED_PATH)
    cap.add_argument("--frames", type=int, default=600)
    cap.add_argument("--interval", type=float, default=.5)
    rep = subs.add_parser("replay", help="offline differential validation")
    rep.add_argument("corpus", type=Path)
    rep.add_argument("--sha256", required=True)
    rep.add_argument("--source-kind", choices=["synthetic", "captured_accepted_mailbox"], required=True)
    rep.add_argument("--advanced-entry", action="store_true", help="optional live direct policy parity, without daily context")
    rep.add_argument("--shadow", action="store_true", help="offline first-touch and early-alert timing study")
    rep.add_argument("--horizons", nargs="+", type=int, default=None,
                     help="shadow observation-count horizons (default: 16 32 64; no live expiry)")
    rep.add_argument("--daily-context", type=Path, help="detached prior-session OHLC JSON for one replay session")
    outcome = subs.add_parser("outcomes", help="detached baseline-off versus advanced-on actual entry outcome replay")
    outcome.add_argument("corpus", type=Path)
    outcome.add_argument("--sha256", required=True)
    outcome.add_argument("--source-kind", choices=["synthetic", "captured_accepted_mailbox"], required=True)
    outcome.add_argument("--research-policy", choices=["rsi60_quality", "sparse_calibration", "adaptive_flow", "multiscale_swing", "gradual_exhaustion", "independent_geometry", "quote_anticipation", "spot_led_transfer", "adaptive_corridor", "structural_retest", "combined_reversal"],
                         help="compare detached alternative with baseline; RSI quality enables advanced direct in both; other policies disable it")
    outcome.add_argument("--compare-futures-intelligence", action="store_true", help="isolate futures intelligence off versus on; advanced entry off in both")
    args = parser.parse_args()
    if args.command == "replay" and args.advanced_entry and args.shadow:
        parser.error("--advanced-entry and --shadow are separate replay modes")
    if args.command == "replay" and args.horizons is not None and not args.shadow:
        parser.error("--horizons requires --shadow")
    if args.command == "replay" and args.daily_context is not None and not args.shadow:
        parser.error("--daily-context requires --shadow")
    try:
        if args.command == "capture":
            report = capture(args.source, args.destination, frames=args.frames, interval=args.interval)
        elif args.command == "outcomes":
            from app.scanner.vptx_actual_outcomes import replay_outcomes
            report = replay_outcomes(args.corpus,args.sha256,args.source_kind, research_policy=args.research_policy,
                                     compare_futures_intelligence=args.compare_futures_intelligence)
        else:
            horizons = None
            if args.shadow:
                from app.scanner.vptx_shadow import DEFAULT_HORIZONS
                horizons = args.horizons if args.horizons is not None else DEFAULT_HORIZONS
            daily = None
            if args.daily_context is not None:
                from app.scanner.vptx_daily_context import MAX_CACHE_BYTES
                with args.daily_context.open("rb") as stream:
                    raw = stream.read(MAX_CACHE_BYTES+1)
                if len(raw)>MAX_CACHE_BYTES:
                    raise ValueError("daily context exceeds size limit")
                daily = json.loads(raw)
                if not isinstance(daily,dict):
                    raise ValueError("invalid daily context")
            report = replay(args.corpus, expected_sha256=args.sha256, source_kind=args.source_kind,
                            shadow_horizons=horizons, daily_snapshot=daily, advanced_entry=args.advanced_entry)
    except (OSError, ValueError, TypeError, OverflowError, RecursionError) as exc:
        print(f"VPT-X evidence failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
