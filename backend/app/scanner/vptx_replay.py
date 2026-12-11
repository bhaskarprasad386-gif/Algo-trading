"""Offline differential replay of detached accepted Shared Runner mailboxes.

No live journal access, broker, Telegram sender or writes to runtime paths.
A corpus's provenance is caller-declared, not established by parity.
"""
from collections import Counter
from hashlib import sha256
from pathlib import Path
from time import perf_counter
import json

from app.scanner.vptx_live_mailbox import MAX_FEED_BYTES, SOURCE
from app.scanner.vptx_live_worker import LiveScanner, SYMBOLS
from app.scanner.vptx_arrival_recovery import invalid_symbols

MAX_FRAMES = 10_000
MAX_CORPUS_BYTES = 512 * 1024 * 1024


def validate_frame(frame):
    if (not isinstance(frame, dict) or type(frame.get("version")) is not int or frame["version"] != 1
            or frame.get("source") != SOURCE or type(frame.get("enabled")) is not bool
            or not isinstance(frame.get("generation"), str) or not frame["generation"]
            or type(frame.get("published_at_ms")) is not int or frame["published_at_ms"] <= 0):
        raise ValueError("not a Shared Runner accepted mailbox frame")
    for key, capacity in (("tapes", 180), ("arrivals", 512)):
        table = frame.get(key)
        if not isinstance(table, dict) or set(table) != set(SYMBOLS):
            raise ValueError(f"invalid {key} lanes")
        for symbol in SYMBOLS:
            lanes = table[symbol]
            if not isinstance(lanes, dict) or set(lanes) != {"index", "future"}:
                raise ValueError(f"invalid {symbol} {key}")
            for rows in lanes.values():
                if not isinstance(rows, list) or len(rows) > capacity or not all(isinstance(r, dict) for r in rows):
                    raise ValueError(f"invalid {key} window")
                if key == "arrivals" and (any(type(r.get("ordinal")) is not int or r["ordinal"] <= 0 for r in rows)
                    or any(b["ordinal"] != a["ordinal"]+1 for a,b in zip(rows, rows[1:]))):
                    raise ValueError("invalid accepted arrival ordinals")
    if invalid_symbols(frame):
        raise ValueError("invalid shared tape structure")
    # Journal rows are pre-live admission, not equivalent to accepted events.
    # Never follow a path embedded in a replay artifact.
    frame = dict(frame)
    frame.pop("journal_path", None)
    return frame


def semantic_result(result):
    """Ignore only nondeterministic runtime timing/worker UUID."""
    result = dict(result)
    result.pop("processing_ms", None)
    stream = dict(result["notification_stream"])
    stream.pop("id", None)
    result["notification_stream"] = stream
    return result


def _reject_constant(value):
    raise ValueError(f"nonfinite JSON value {value}")


def replay(path, *, expected_sha256, source_kind, shadow_horizons=None, daily_snapshot=None, advanced_entry=False):
    if advanced_entry and shadow_horizons is not None:
        raise ValueError("advanced live parity and legacy shadow research are separate replay modes")
    if daily_snapshot is not None:
        if shadow_horizons is None:
            raise ValueError("daily context requires shadow replay")
        from app.scanner.vptx_daily_context import validate, day
        daily_snapshot = validate(daily_snapshot, day(daily_snapshot.get("for_session")))
    if source_kind not in {"synthetic", "captured_accepted_mailbox"}:
        raise ValueError("declare corpus source kind")
    path = Path(path)
    if path.stat().st_size > MAX_CORPUS_BYTES:
        raise ValueError("corpus exceeds byte limit")
    if len(expected_sha256) != 64 or any(c not in "0123456789abcdef" for c in expected_sha256.lower()):
        raise ValueError("expected SHA-256 required")
    if shadow_horizons is None:
        incremental = LiveScanner(advanced_entry=advanced_entry)
    else:
        # Only the explicit offline research path imports the observer.
        from app.scanner.vptx_shadow import ShadowScanner
        incremental = ShadowScanner(shadow_horizons, daily_snapshot=daily_snapshot)
    scanners = (incremental, LiveScanner(reference=True, advanced_entry=advanced_entry))
    durations = [0.0, 0.0]
    counts = Counter()
    cursor = 0
    notification_gaps = 0
    digest = sha256()
    frames = total_bytes = 0
    with path.open("rb") as handle:
        while line := handle.readline(MAX_FEED_BYTES+2):
            frames += 1
            total_bytes += len(line)
            if frames > MAX_FRAMES or total_bytes > MAX_CORPUS_BYTES or len(line) > MAX_FEED_BYTES+1:
                raise ValueError("replay corpus limit exceeded")
            digest.update(line)
            try:
                frame = validate_frame(json.loads(line, parse_constant=_reject_constant))
            except (TypeError, ValueError, KeyError) as exc:
                raise ValueError(f"invalid frame {frames}") from exc
            # Use captured publication timestamp, not machine clock. This
            # reproduces observation order without wall-time rejection.
            now = frame["published_at_ms"]
            outputs = []
            for i, scanner in enumerate(scanners):
                start = perf_counter()
                outputs.append(scanner.step(frame, now))
                durations[i] += perf_counter()-start
            if semantic_result(outputs[0]) != semantic_result(outputs[1]):
                raise ValueError(f"incremental/reference divergence at frame {frames}")
            stream = outputs[0]["notification_stream"]
            fresh = [e for e in stream["events"] if e["ordinal"] > cursor]
            notification_gaps += max(0, stream["last_ordinal"]-cursor-len(fresh))
            for event in fresh:
                counts[(event["underlying"], event["direction"], event["pattern"], event["status"])] += 1
            cursor = stream["last_ordinal"]
    if not frames:
        raise ValueError("empty replay corpus")
    if digest.hexdigest() != expected_sha256.lower():
        raise ValueError("corpus SHA-256 mismatch")
    scanner = scanners[0]
    coverage = {s: scanner.recovery.snapshot(s) for s in SYMBOLS}
    # Parity may hold even for a sparse or gapped corpus. Keep coverage
    # separate; no synthetic or self-declared capture certifies market quality.
    lanes = [lane for symbol in coverage.values() for lane in symbol.values()]
    complete = all(lane["delivered"] > 0 and not any(lane[k] for k in
                   ("missed", "unresolved", "calculation_failed", "partial_price", "identity_fenced"))
                   for lane in lanes) and notification_gaps == 0
    result = {"source_kind": source_kind, "sha256": digest.hexdigest(), "frames": frames,
            "semantic_parity": True, "advanced_entry_enabled": advanced_entry,
            "advanced_daily_context_replayed": False, "observed_arrival_coverage_complete": complete, "observations": dict(scanner.observations),
            "evaluations": dict(scanner.evaluations), "arrival_coverage": coverage,
            "notification_ring_gaps": notification_gaps,
            "transitions": [{"underlying": s, "direction": d, "pattern": p, "status": st, "count": n}
                            for (s,d,p,st),n in sorted(counts.items())],
            "incremental_ms": round(durations[0]*1000, 3), "reference_ms": round(durations[1]*1000, 3),
            "real_market_calibration_accepted": False, "orders_enabled": False,
            "external_notifications_sent": False}
    if shadow_horizons is not None:
        result["shadow"] = incremental.study.report()
        result["shadow"]["daily_context"] = {"provided": daily_snapshot is not None,
            "for_session": daily_snapshot["for_session"] if daily_snapshot else None,
            "previous_session": daily_snapshot["previous_session"] if daily_snapshot else None,
            "availability_independently_verified": False,
            "timing": "prior completed frame only", "entry_policy_changed": False}
        studied = sum(c["alerts"].get("ARMED", 0)+c["alerts"].get("TRIGGERED", 0)
                      for c in result["shadow"]["cohorts"])
        emitted = scanner.notification_sequence
        if studied != emitted or sum(counts.values())+notification_gaps != emitted:
            raise ValueError("shadow transition accounting mismatch")
        result["shadow"]["engine_transitions"] = emitted
        result["shadow"]["studied_transitions"] = studied
        result["shadow"]["ring_visible_transitions"] = sum(counts.values())
        result["incremental_timing_includes_shadow_observer"] = True
        result["shadow"]["captured_provenance_independently_verified"] = False
        # Do not present a research sample as complete if any future path
        # was ambiguous, even when the two scanner implementations agree.
        if any(any(q.get(k, 0) for k in ("untracked_future_frames", "partial_price_frames", "degraded_frames"))
               for q in result["shadow"]["quality"].values()):
            result["observed_arrival_coverage_complete"] = False
    return result
