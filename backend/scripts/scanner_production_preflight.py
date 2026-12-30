"""Bounded, read-only scanner evidence. No login, replay, backup or writes.

Native capture receipts and committed journal watermarks are independent of
scanner decision coverage. Neither an inventory match nor a healthy worker
authorizes cleanup, advances a checkpoint, or proves alert accuracy.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import closing
from datetime import date, datetime, timedelta
from hashlib import sha256
import json
from math import isfinite
import os
from pathlib import Path
import re
import sqlite3
import stat
import time
from urllib.request import urlopen
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
SCOPES = {"NIFTY_WEEKLY": ("NIFTY", "WEEKLY", 26), "BANKNIFTY_MONTHLY": ("BANKNIFTY", "MONTHLY", 22)}
MAX_RECEIPTS = 20_000
MAX_BYTES = 128 * 1024 * 1024
RECEIPT_MAX_BYTES = 64 * 1024
STREAM = "shared-index-runner"
INDEX = "idx_data_catalog_source_instrument_timeframe_sequence"
# A full closed session can visit many ATM option rosters. This is an
# indexed diagnostic work bound, NOT a live subscription/universe limit.
MAX_INSTRUMENTS = 2048
JOURNAL_SCAN_SECONDS = 30
SHARD_SCAN_SECONDS = 12
QUOTE_INDEX = "idx_data_catalog_source_instrument_timeframe_ts"
QUOTE_INDEX_COLUMNS = ("source", "instrument", "timeframe", "timestamp_ns", "sequence")
QUOTE_AGE_NS = 2_000_000_000
QUOTE_SAMPLE_SECONDS = 15
QUOTE_SAMPLE_INTERVAL_NS = 900_000_000_000
QUOTE_SAMPLE_MAX_PAYLOAD = 128 * 1024
OI_WINDOW_NS = 300_000_000_000
OI_AUDIT_SECONDS = 10


def allow(obj, keys):
    if not isinstance(obj, dict):
        return {}
    return {k: obj[k] for k in keys if k in obj
            and (obj[k] is None or type(obj[k]) in (bool, int) or (type(obj[k]) is float and isfinite(obj[k])) or
                 (isinstance(obj[k], str) and re.fullmatch(r"[A-Za-z0-9_ /:-]{1,100}", obj[k])))}


def api(path):
    try:
        with urlopen("http://127.0.0.1:8000" + path, timeout=5) as response:
            raw = response.read(8 * 1024 * 1024 + 1)
        if len(raw) > 8 * 1024 * 1024:
            raise ValueError("response too large")
        obj = json.loads(raw)
        return obj if isinstance(obj, dict) else {}
    except (OSError, ValueError, TimeoutError):
        return {}


def nested(obj, key, depth=0):
    if not isinstance(obj, dict) or depth > 8:
        return None
    val = obj.get(key)
    if isinstance(val, dict):
        return val
    for child in obj.values():
        if isinstance(child, dict):
            found = nested(child, key, depth+1)
            if found is not None:
                return found
    return None


def live_status():
    iv = api("/api/v1/scanner/iv-skew-flip/status")
    vpt = api("/api/v1/scanner/vpt-x/live")
    common = api("/api/v1/market-data/common-feed-health")
    # The API envelope reports HTTP/application status even when the live
    # runtime is absent. Only the nested runtime contains scanner evidence.
    runtime = iv.get("runtime")
    runtime_present = isinstance(runtime, dict)
    runtime = runtime if runtime_present else {}
    chains = runtime.get("option_chains", {})
    alerts = runtime.get("early_entry_alerts_by_underlying", {})
    if not isinstance(chains, dict):
        chains = {}
    if not isinstance(alerts, dict):
        alerts = {}
    out = {
        "iv": {"endpoint_available": bool(iv),
               **allow(iv, ("status", "orders_enabled", "desired_state", "runner_status",
                            "market_open", "shared_runner_connected", "shared_runner_ready")),
               "runtime_present": runtime_present,
               "runtime_status": allow(runtime, ("status",)).get("status"),
               "runtime_orders_enabled": allow(runtime, ("orders_enabled",)).get("orders_enabled"),
               **allow(runtime, ("last_evaluation_ns", "telegram_configured")),
               "runner_health": allow(iv.get("runner_health"), ("status", "worker_alive", "shared_runner_ready", "degraded")),
               "telegram": allow(runtime.get("telegram_delivery"), ("status", "worker_alive", "last_attempt_ns")),
               "chains": {}, "alerts": {}},
        "vptx": {"endpoint_available": bool(vpt),
                 **allow(vpt, ("runner_status", "market_open", "worker_heartbeat_ok", "source_heartbeat_ok",
                              "order_routing_enabled", "advanced_entry_enabled", "futures_intelligence_enabled",
                              "processing_ms", "owns_broker_websocket")),
                 "symbols": [], "telegram": {}},
        "retention_policy": allow(nested(common,"retention_policy"), ("scheduled","mode","legacy_request_ignored")),
        "external_replay": allow(nested(common, "external_replay"),
                                 ("enabled", "roster_valid", "manifest_fenced", "registered_shards",
                                  "committed_sequence", "runtime_storage_fault")),
    }
    iv_tg = runtime.get("telegram_delivery")
    if isinstance(iv_tg, dict):
        out["iv"]["telegram"]["delivery_timing"] = allow(iv_tg.get("delivery_timing"),
            ("claim_to_dispatch_ms","http_attempt_duration_ms","observation_to_dispatch_ms","observation_to_response_ms"))
    for stream in SCOPES:
        chain = chains.get(stream)
        if not isinstance(chain, dict):
            continue
        out["iv"]["chains"][stream] = {
            **allow(chain, ("enabled", "status", "universe_tokens")),
            "sampler": allow(chain.get("sampler"), ("status", "sampled_at_ns", "sample_count", "iv_live_count",
                "oi_live_count", "oi_missing_count", "history_persistence", "history_persisted_count",
                "history_persistence_pending_count", "history_persistence_dropped_count")),
            "consumer": allow(chain.get("durable_consumer_recovery"),
                              ("status", "attempts", "recovered", "retry_in_ms", "retry_delay_seconds")),
        }
        feed=chain.get("option_feed", {})
        if isinstance(feed, dict):
            out["iv"]["chains"][stream]["durable_feed"] = allow(feed.get("durable_consumer"),
                ("status", "checkpoint_sequence", "reserved_sequence_lag", "projection_pending_records"))
    for symbol in ("NIFTY", "BANKNIFTY"):
        alert = alerts.get(symbol)
        if isinstance(alert, dict):
            d = alert.get("evaluation_diagnostics", {})
            out["iv"]["alerts"][symbol] = {
                **allow(alert, ("state", "evaluated_at_ns", "signals_allowed")),
                "diagnostics": allow(d, ("combined_futures_required", "spot_timestamp_conflicts",
                                         "matched_pairs", "active_option_samples", "publication_block")),
            }
    for view in vpt.get("symbols", []) if isinstance(vpt.get("symbols"), list) else []:
        if isinstance(view, dict) and view.get("underlying") in ("NIFTY", "BANKNIFTY"):
            out["vptx"]["symbols"].append({
                **allow(view, ("underlying", "status", "quote_age_ms", "spot_age_ms", "tick_count", "feed_connected", "entry_delivery_ready")),
                "advanced_context": allow(view.get("advanced_context"),
                                          ("status", "completed_candles_retained", "rsi", "bb_width",
                                           "expanding", "elevated", "recovery_status")),
            })
    tg = vpt.get("telegram", {})
    out["vptx"]["telegram"] = allow(tg, ("status", "configured", "configuration_known", "reason", "stream_attached", "alert_policy", "pending",
                                         "sent", "missed", "overflow", "rejected", "unknown",
                                         "retired_entries", "retired_stale_entries"))
    if isinstance(tg, dict):
        out["vptx"]["telegram"]["delivery_latency_ms"] = allow(
            tg.get("delivery_latency_ms"), tuple(f"{prefix}_{field}_ms"
                for prefix in ("last", "max")
                for field in ("source_to_ack", "outbox_wait", "attempt_to_ack")))
    return out


def read_receipt(path, day):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= RECEIPT_MAX_BYTES:
            raise ValueError("invalid receipt size")
        with os.fdopen(fd, "rb", closefd=False) as f:
            raw = f.read(RECEIPT_MAX_BYTES+1)
    finally:
        os.close(fd)
    if len(raw) > RECEIPT_MAX_BYTES or sha256(raw).hexdigest() != path.stem:
        raise ValueError("receipt digest mismatch")
    data = json.loads(raw)
    stream = data["stream"]
    symbol, expiry_type, maximum = SCOPES[stream]
    stamp = data["captured_at_ns"]
    if (type(stamp) is not int or stamp <= 0 or datetime.fromtimestamp(stamp / 1e9, IST).date() != day
            or data.get("version") != 1 or data.get("source") != "ANGEL_ONE_OPTION_GREEKS"
            or data.get("scope") != "ACCEPTED_REST_RESPONSE_NOT_WS_PAIRING"
            or data.get("iv_unit") != "DECIMAL" or data.get("orders_enabled") is not False
            or data.get("authorizes_signals") is not False):
        raise ValueError("receipt provenance")
    universe = data["universe"]
    if universe["underlying"] != symbol or universe["expiry_type"] not in ({"WEEKLY", "MONTHLY"} if symbol == "NIFTY" else {"MONTHLY"}):
        raise ValueError("receipt universe")
    def ident(row):
        return (row["token"], row["expiry"], row["strike"], row["option_type"])
    expected = {ident(row) for row in universe["contracts"]}
    values = data["values"]
    actual = {ident(row) for row in values}
    if (not 0 < len(expected) <= maximum or len(expected) != len(universe["contracts"])
            or len(actual) != len(values) or not actual <= expected
            or len(expected) != data["expected_contracts"] or len(actual) != data["available_contracts"]
            or any(r.get("underlying") != symbol or r.get("captured_at_ns") != stamp
                   or r.get("source") != "ANGEL_ONE" or type(r.get("value")) not in (int,float)
                   or not isfinite(r["value"]) or not 0 < r["value"] <= 5 for r in values)):
        raise ValueError("receipt contract coverage")
    return stream, stamp, expected, actual, len(raw)


def native_history(root, days, *, seconds=35, quote_samples=None):
    if not root or not root.is_absolute() or root.is_symlink() or not root.is_dir():
        return {"status": "UNAVAILABLE"}
    deadline = time.monotonic() + seconds
    report = {"status": "OBSERVED_RECEIPTS_ONLY", "days": {}, "scanned": 0, "invalid": 0, "bytes": 0}
    for day in days:
        folder = root / day.isoformat()
        summary = {s: {"captures": 0, "complete_roster_captures": 0, "partial_captures": 0,
                       "expected_rows": 0, "available_rows": 0, "missing_rows": 0, "incomplete_roster_captures": 0,
                       "first_capture_ns": None, "last_capture_ns": None, "max_observed_gap_seconds": None}
                   for s in SCOPES}
        report["days"][day.isoformat()] = {"streams": summary, "invalid": 0, "status": "NO_DIRECTORY"}
        day_report = report["days"][day.isoformat()]
        if folder.is_symlink() or not folder.is_dir():
            continue
        stamps = defaultdict(list)
        try:
            for path in folder.iterdir():
                if not re.fullmatch(r"[0-9a-f]{64}\.json", path.name):
                    continue
                if (report["scanned"] >= MAX_RECEIPTS or report["bytes"] + RECEIPT_MAX_BYTES > MAX_BYTES
                        or time.monotonic() >= deadline):
                    report["status"] = "BOUNDED_PARTIAL"
                    day_report["status"] = "BOUNDED_PARTIAL"
                    break
                report["scanned"] += 1
                try:
                    # Charge malformed receipts as well, before opening them.
                    report["bytes"] += min(RECEIPT_MAX_BYTES, path.lstat().st_size)
                    stream, stamp, expected, actual, _ = read_receipt(path, day)
                    x = summary[stream]
                    x["captures"] += 1
                    x["incomplete_roster_captures"] += int(len(expected) != SCOPES[stream][2])
                    complete = len(actual) == len(expected) == SCOPES[stream][2]
                    x["complete_roster_captures" if complete else "partial_captures"] += 1
                    x["expected_rows"] += len(expected)
                    x["available_rows"] += len(actual)
                    x["missing_rows"] += len(expected - actual)
                    stamps[stream].append(stamp)
                    # Deterministic earliest actual capture in each 15-minute
                    # market bucket. Keep only identities, never output IVs.
                    if quote_samples is not None:
                        local = datetime.fromtimestamp(stamp/1e9, IST)
                        minute = local.hour * 60 + local.minute
                        if 555 <= minute < 930:
                            key = (day, stream, (minute-555)//15)
                            old = quote_samples.get(key)
                            # Tie break by receipt digest, not filesystem order.
                            if old is None or (stamp, path.stem) < old[:2]:
                                quote_samples[key] = (stamp, path.stem, actual)
                except (OSError, ValueError, KeyError, TypeError, OverflowError):
                    report["invalid"] += 1
                    day_report["invalid"] += 1
                # Keep this off-market, bounded audit low priority; no writes.
            else:
                day_report["status"] = "OBSERVED_RECEIPTS_ONLY"
        except OSError:
            day_report["status"] = "UNREADABLE"
        for stream, observed in stamps.items():
            ordered = sorted(observed)
            summary[stream].update(first_capture_ns=ordered[0], last_capture_ns=ordered[-1],
                                   max_observed_gap_seconds=max((b-a for a,b in zip(ordered,ordered[1:])), default=0)/1e9)
        if report["status"] == "BOUNDED_PARTIAL":
            break
    return report


class EvidenceUnavailable(ValueError):
    """Stable, sanitized diagnostic reason; never include raw SQLite errors."""


def _quote_index(con):
    # Old shards retain the named timestamp index. Newer shards deliberately
    # omit it because the exact composite PRIMARY KEY already provides the
    # same B-tree. Validate metadata before selecting either: no CREATE INDEX,
    # unbounded table scan, or degraded source/timeframe-only range lookup.
    candidates = []
    for row in con.execute("PRAGMA index_list(data_catalog)"):
        name, origin, partial = row[1], row[3], row[4]
        if partial or not (name == QUOTE_INDEX or (
                origin == "pk" and re.fullmatch(r"sqlite_autoindex_data_catalog_[0-9]+", name))):
            continue
        info = [r for r in con.execute(f'PRAGMA index_xinfo("{name}")') if r[5]]
        if (tuple(r[2] for r in info) != QUOTE_INDEX_COLUMNS
                or any(r[3] != 0 or str(r[4]).upper() != "BINARY" for r in info)):
            continue
        candidates.append((name != QUOTE_INDEX, name))
    if not candidates:
        raise EvidenceUnavailable("EXACT_TIMESTAMP_INDEX_UNAVAILABLE")
    _, selected = min(candidates)
    plan = con.execute(f"""
        EXPLAIN QUERY PLAN SELECT timestamp_ns,payload_json,payload_hash
        FROM data_catalog INDEXED BY "{selected}"
        WHERE source=? AND instrument=? AND timeframe='tick'
          AND timestamp_ns BETWEEN ? AND ?
        ORDER BY timestamp_ns DESC, sequence DESC LIMIT 16
    """, (STREAM, "NFO:NFO:0", 1, 2)).fetchall()
    details = " ".join(str(row[3]) for row in plan).upper()
    if ("SEARCH " not in details or "SCAN " in details or "TEMP B-TREE" in details
            or not all(term in details for term in ("SOURCE=?", "INSTRUMENT=?", "TIMEFRAME=?", "TIMESTAMP_NS>?","TIMESTAMP_NS<?"))):
        raise EvidenceUnavailable("EXACT_TIMESTAMP_RANGE_PLAN_UNVERIFIED")
    return selected, "LEGACY_NAMED_INDEX" if selected == QUOTE_INDEX else "COMPOSITE_PRIMARY_KEY"


def _quote_candidate(con, symbol, identity, captured_ns, *, quote_index):
    token, expiry, strike, side = identity
    if not isinstance(token, str) or not re.fullmatch(r"[0-9]{1,20}", token):
        return False
    key = "NFO:NFO:" + token
    # No lookahead, no full scan, no substitution of another strike or expiry.
    # Bound the same-timestamp search; an unobserved older candidate is not
    # inferred. Exchange and receive timestamps must both be causal.
    rows = con.execute(f"""
        SELECT timestamp_ns,
          CASE WHEN length(CAST(payload_json AS BLOB))<=? THEN payload_json END,
          payload_hash
        FROM data_catalog INDEXED BY "{quote_index}"
        WHERE source=? AND instrument=? AND timeframe='tick'
          AND timestamp_ns BETWEEN ? AND ?
        ORDER BY timestamp_ns DESC, sequence DESC LIMIT 16
    """, (QUOTE_SAMPLE_MAX_PAYLOAD, STREAM, key, captured_ns-QUOTE_AGE_NS, captured_ns))
    for stamp, raw, digest in rows:
        if not isinstance(raw, str) or sha256(raw.encode()).hexdigest() != digest:
            raise ValueError("unverified quote payload")
        row = json.loads(raw)
        if not isinstance(row, dict):
            raise ValueError("invalid quote row")
        if (row.get("timestamp_ns") != stamp or row.get("exchange") != "NFO"
                or row.get("segment") != "NFO" or row.get("token") != token
                or row.get("underlying") != symbol or row.get("instrument_type") != "option"
                or row.get("expiry") != expiry or row.get("strike") != strike
                or row.get("option_type") != side):
            raise ValueError("quote identity mismatch")
        received = row.get("received_at_wall_ns")
        exchange = row.get("exchange_timestamp_ns")
        bid, ask = row.get("bid"), row.get("ask")
        if (type(received) is int and type(exchange) is int
                and 0 <= captured_ns-received <= QUOTE_AGE_NS
                and 0 <= received-exchange <= QUOTE_AGE_NS
                and 0 <= captured_ns-exchange <= QUOTE_AGE_NS
                and all(type(v) in (int, float) and isfinite(v) and v > 0 for v in (bid, ask))
                and bid <= ask):
            return True
    return False


def sampled_native_quote_evidence(base, days, samples, *, seconds=QUOTE_SAMPLE_SECONDS):
    """Sampled historical input evidence, not a live accepted pair or signal replay."""
    deadline = time.monotonic()+seconds
    result = {"status": "SAMPLED_INPUT_EVIDENCE", "source": "HASH_VERIFIED_JOURNAL_QUOTES_BEFORE_REST_CAPTURE",
              "exact_live_pairing_verified": False, "signal_validation_completed": False,
              "sample_interval_minutes": 15, "quote_age_limit_ns": QUOTE_AGE_NS,
              "days": {}}
    for day in days:
        day_summary = {stream: {"sampled_captures": 0, "evaluated_captures": 0,
                               "native_pairs": 0, "pairs_with_causal_quotes": 0} for stream in SCOPES}
        item = {"status": "SAMPLED", "streams": day_summary}
        result["days"][day.isoformat()] = item
        selected = sorted((key, sample) for key, sample in samples.items() if key[0] == day)
        for (_, stream, _), _sample in selected:
            day_summary[stream]["sampled_captures"] += 1
        if not selected:
            item["status"] = "NO_CAPTURE_SAMPLES"
            result["status"] = "INCOMPLETE_EVIDENCE"
            continue
        path = base.with_name(f"{base.stem}_{day:%Y_%m_%d}{base.suffix}")
        try:
            if not stat.S_ISREG(path.lstat().st_mode):
                raise ValueError("not regular shard")
            with closing(sqlite3.connect(path.absolute().as_uri()+"?mode=ro", uri=True, timeout=1)) as con:
                con.execute("PRAGMA query_only=ON")
                con.execute("PRAGMA trusted_schema=OFF")
                con.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
                con.execute("BEGIN")
                index, index_kind = _quote_index(con)
                item["timestamp_index"] = index_kind
                for (_, stream, _), (capture, _digest, identities) in selected:
                    if time.monotonic() >= deadline:
                        raise TimeoutError("sample time bound")
                    symbol = SCOPES[stream][0]
                    groups = defaultdict(dict)
                    for identity in identities:
                        token, expiry, strike, side = identity
                        if side in ("CE", "PE"):
                            groups[(expiry, strike)].setdefault(side, []).append(identity)
                    pairs = [legs for legs in groups.values()
                             if len(legs.get("CE", ())) == len(legs.get("PE", ())) == 1]
                    matched = 0
                    for legs in pairs:
                        if time.monotonic() >= deadline:
                            raise TimeoutError("sample time bound")
                        ce = _quote_candidate(con, symbol, legs["CE"][0], capture, quote_index=index)
                        pe = _quote_candidate(con, symbol, legs["PE"][0], capture, quote_index=index)
                        matched += int(ce and pe)
                    summary = day_summary[stream]
                    summary["evaluated_captures"] += 1
                    summary["native_pairs"] += len(pairs)
                    summary["pairs_with_causal_quotes"] += matched
        except (OSError, ValueError, sqlite3.Error, TypeError, OverflowError) as exc:
            item["status"] = "BOUNDED_PARTIAL" if time.monotonic() >= deadline or isinstance(exc, TimeoutError) else "UNVERIFIED"
            item["error_type"] = type(exc).__name__
            if isinstance(exc, EvidenceUnavailable):
                item["reason"] = str(exc)
            elif isinstance(exc, sqlite3.Error):
                item["sqlite_error_name"] = getattr(exc, "sqlite_errorname", "SQLITE_ERROR")
            result["status"] = "INCOMPLETE_EVIDENCE"
    return result


def committed_bounds(path, deadline, *, inventory=None):
    if not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError("not a regular shard")
    con = sqlite3.connect(path.absolute().as_uri()+"?mode=ro", uri=True, timeout=1)
    first, last, count = None, None, 0
    keys = []

    def partial(reason):
        # Do not publish an incomplete day's maximum as a committed bound.
        return {"status": "BOUNDED_PARTIAL", "reason": reason,
                "instruments": count, "instrument_inventory_complete": False,
                "instrument_scan_limit": MAX_INSTRUMENTS,
                "min_sequence": None, "max_sequence": None,
                "observed_partial_min_sequence": first,
                "observed_partial_max_sequence": last}

    try:
        con.execute("PRAGMA query_only=ON")
        con.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
        con.execute("BEGIN")
        # Seek each distinct instrument in the existing covering index.
        # Reaching the exact cap is not truncation: one extra seek proves
        # whether there is a further key. Never COUNT(*) or scan tick rows.
        previous = ""
        while True:
            if time.monotonic() >= deadline:
                return partial("SHARD_TIME_LIMIT")
            row = con.execute(f"SELECT instrument FROM data_catalog INDEXED BY {INDEX} "
                              "WHERE source=? AND instrument>? ORDER BY instrument LIMIT 1",
                              (STREAM, previous)).fetchone()
            if not row:
                break
            if count == MAX_INSTRUMENTS:
                return partial("INSTRUMENT_SCAN_LIMIT")
            previous = row[0]
            if not isinstance(previous, str) or not previous:
                raise ValueError("invalid instrument")
            lo = con.execute(f"SELECT sequence FROM data_catalog INDEXED BY {INDEX} "
                             "WHERE source=? AND instrument=? AND timeframe='tick' AND sequence IS NOT NULL "
                             "ORDER BY sequence ASC LIMIT 1", (STREAM, previous)).fetchone()
            hi = con.execute(f"SELECT sequence FROM data_catalog INDEXED BY {INDEX} "
                             "WHERE source=? AND instrument=? AND timeframe='tick' AND sequence IS NOT NULL "
                             "ORDER BY sequence DESC LIMIT 1", (STREAM, previous)).fetchone()
            if (lo is None) != (hi is None):
                raise ValueError("inconsistent sequence bounds")
            if lo and hi:
                if type(lo[0]) is not int or type(hi[0]) is not int or not 0 <= lo[0] <= hi[0]:
                    raise ValueError("invalid sequence bounds")
                first = lo[0] if first is None else min(first, lo[0])
                last = hi[0] if last is None else max(last, hi[0])
            count += 1
            keys.append(previous)
        if inventory is not None:
            inventory.extend(keys)
        return {"status": "INDEXED_BOUNDS", "min_sequence": first, "max_sequence": last,
                "instruments": count, "instrument_inventory_complete": True,
                "instrument_scan_limit": MAX_INSTRUMENTS}
    except sqlite3.OperationalError:
        if time.monotonic() >= deadline:
            return partial("SHARD_TIME_LIMIT")
        raise
    finally:
        con.close()


def journal_bounds(base, days, *, inventories=None):
    result = {"status": "RECENT_SHARDS_ONLY", "shards": {}, "cleanup_authorized": False,
              "snapshot_atomic_across_stores": False, "sequence_distance_is_not_tick_count": True}
    deadline = time.monotonic() + JOURNAL_SCAN_SECONDS
    for day in days:
        path = base.with_name(f"{base.stem}_{day:%Y_%m_%d}{base.suffix}")
        try:
            keys = []
            result["shards"][day.isoformat()] = committed_bounds(
                path, min(deadline, time.monotonic() + SHARD_SCAN_SECONDS), inventory=keys)
            if inventories is not None and result["shards"][day.isoformat()].get("instrument_inventory_complete"):
                inventories[day] = tuple(keys)
        except (OSError, ValueError, sqlite3.Error) as exc:
            result["shards"][day.isoformat()] = {"status": "UNVERIFIED", "error_type": type(exc).__name__}
    maxima = [s["max_sequence"] for s in result["shards"].values() if s.get("max_sequence") is not None]
    observed_max = max(maxima, default=None)
    result["observed_committed_max_sequence"] = observed_max
    result["all_requested_shards_verified"] = all(
        shard.get("status") == "INDEXED_BOUNDS" for shard in result["shards"].values())
    checkpoint = Path(str(base)+".consumer-checkpoints.sqlite3")
    result["iv_checkpoints"] = {}
    try:
        if not stat.S_ISREG(checkpoint.lstat().st_mode):
            raise ValueError("checkpoint not regular")
        with closing(sqlite3.connect(checkpoint.absolute().as_uri()+"?mode=ro", uri=True, timeout=1)) as con:
            con.execute("PRAGMA query_only=ON")
            for name, sequence, updated in con.execute(
                "SELECT consumer_name,sequence,updated_at_ns FROM shared_index_consumer_checkpoints "
                "WHERE consumer_name IN (?,?)", ("iv-skew-flip-banknifty_monthly", "iv-skew-flip-nifty_weekly")):
                result["iv_checkpoints"][name] = {"sequence": sequence, "updated_at_ns": updated,
                    "distance_to_observed_committed_max": max(0,observed_max-sequence)
                    if observed_max is not None and type(sequence) is int else None}
    except (OSError, ValueError, sqlite3.Error) as exc:
        result["checkpoint_error_type"] = type(exc).__name__
    return result


def _derivative_oi(con, key, index, day, *, near_close):
    # Inspect only a bounded ordered prefix/suffix of the real session
    # window. No reconstructing OI between observations or crossing expiry.
    minute = 15*60+30 if near_close else 9*60+15
    stamp = int(datetime(day.year, day.month, day.day, minute//60, minute%60,
                         tzinfo=IST).timestamp())*1_000_000_000
    lo, hi = (stamp-OI_WINDOW_NS, stamp) if near_close else (stamp, stamp+OI_WINDOW_NS)
    direction = "DESC" if near_close else "ASC"
    rows = con.execute(f"""
        SELECT timestamp_ns,
          CASE WHEN length(CAST(payload_json AS BLOB))<=? THEN payload_json END,
          payload_hash
        FROM data_catalog INDEXED BY "{index}"
        WHERE source=? AND instrument=? AND timeframe='tick'
          AND timestamp_ns BETWEEN ? AND ?
        ORDER BY timestamp_ns {direction}, sequence {direction} LIMIT 16
    """, (QUOTE_SAMPLE_MAX_PAYLOAD, STREAM, key, lo, hi))
    for ts, raw, digest in rows:
        if not isinstance(raw, str) or sha256(raw.encode()).hexdigest() != digest:
            raise EvidenceUnavailable("OI_PAYLOAD_HASH_UNVERIFIED")
        row = json.loads(raw)
        if not isinstance(row, dict) or row.get("timestamp_ns") != ts or (
                ":".join(str(row.get(k)) for k in ("exchange","segment","token")) != key):
            raise EvidenceUnavailable("OI_ROW_IDENTITY_MISMATCH")
        symbol, kind = row.get("underlying"), row.get("instrument_type")
        if symbol not in ("NIFTY","BANKNIFTY") or kind not in ("future","option"):
            continue
        expiry = row.get("expiry")
        try:
            if date.fromisoformat(expiry).isoformat() != expiry or expiry < day.isoformat():
                continue
        except (ValueError, TypeError):
            continue
        side, strike = row.get("option_type"), row.get("strike")
        if kind == "option" and (side not in ("CE","PE") or type(strike) not in (int,float)
                                  or not isfinite(strike) or strike <= 0):
            continue
        if kind == "future" and (side is not None or strike is not None):
            continue
        oi, receive, exchange = row.get("oi"), row.get("received_at_wall_ns"), row.get("exchange_timestamp_ns")
        if (type(oi) is int and oi >= 0 and type(receive) is int and type(exchange) is int
                and lo <= exchange <= receive <= hi and lo <= ts <= hi):
            return (symbol, kind, key, expiry, strike, side), oi
    return None


def sampled_previous_oi_evidence(base, inventories, *, seconds=OI_AUDIT_SECONDS):
    """Observed packet OI candidates only; not official EOD or active-roster proof."""
    result = {"status": "OBSERVED_PACKET_CANDIDATES", "pairs": {},
              "window_minutes": 5, "official_eod_verified": False,
              "active_roster_verified": False, "signal_validation_completed": False}
    deadline = time.monotonic()+seconds
    cache = {}
    def observations(day, close):
        key = (day, close)
        if key in cache:
            return cache[key]
        if day not in inventories:
            raise EvidenceUnavailable("COMPLETE_INVENTORY_UNAVAILABLE")
        path = base.with_name(f"{base.stem}_{day:%Y_%m_%d}{base.suffix}")
        if not stat.S_ISREG(path.lstat().st_mode):
            raise EvidenceUnavailable("SHARD_NOT_REGULAR")
        values = {}
        with closing(sqlite3.connect(path.absolute().as_uri()+"?mode=ro", uri=True, timeout=1)) as con:
            con.execute("PRAGMA query_only=ON")
            con.execute("PRAGMA trusted_schema=OFF")
            con.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
            con.execute("BEGIN")
            index, _ = _quote_index(con)
            for instrument in inventories[day]:
                if time.monotonic() >= deadline:
                    raise TimeoutError("OI sampling time bound")
                if not re.fullmatch(r"NFO:NFO:[0-9]{1,20}", instrument):
                    continue
                found = _derivative_oi(con, instrument, index, day, near_close=close)
                if found is not None:
                    identity, oi = found
                    values[identity] = oi
        cache[key] = values
        return values
    for day in sorted(inventories):
        prev = day-timedelta(days=1)
        if prev not in inventories:
            continue
        item = {"previous_date": prev.isoformat(), "status": "OBSERVED_PACKET_CANDIDATES", "symbols": {}}
        result["pairs"][day.isoformat()] = item
        try:
            old, new = observations(prev, True), observations(day, False)
            for symbol in ("NIFTY","BANKNIFTY"):
                kinds = {}
                for kind in ("future","option"):
                    left = {k:v for k,v in old.items() if k[:2] == (symbol,kind)}
                    right = {k:v for k,v in new.items() if k[:2] == (symbol,kind)}
                    matched = left.keys() & right.keys()
                    row = {"near_close_candidates":len(left), "next_open_candidates":len(right),
                           "exact_contract_matches":len(matched),
                           "unmatched_next_open_candidates":len(right.keys()-left.keys())}
                    # Only a unique exact future identity allows a candidate
                    # delta. Multiple observed contracts remain ambiguous.
                    if kind == "future":
                        row["comparison_status"] = ("EXACT_CONTRACT_PACKET_DELTA" if len(left)==len(right)==len(matched)==1
                                                    else "UNAVAILABLE_OR_AMBIGUOUS")
                        if row["comparison_status"] == "EXACT_CONTRACT_PACKET_DELTA":
                            contract = next(iter(matched))
                            row.update(expiry=contract[3], previous_oi=left[contract],
                                       next_open_oi=right[contract], observed_delta=right[contract]-left[contract])
                    kinds[kind] = row
                item["symbols"][symbol] = kinds
        except (OSError, ValueError, sqlite3.Error, TypeError, OverflowError) as exc:
            item["status"] = "BOUNDED_PARTIAL" if time.monotonic() >= deadline or isinstance(exc, TimeoutError) else "UNVERIFIED"
            item["error_type"] = type(exc).__name__
            if isinstance(exc, EvidenceUnavailable):
                item["reason"] = str(exc)
            result["status"] = "INCOMPLETE_EVIDENCE"
    if not result["pairs"]:
        result["status"] = "NO_CONSECUTIVE_REQUESTED_SESSIONS"
    return result


def history_root(env_file):
    root = None
    try:
        with env_file.open() as f:
            for line in f:
                if line.startswith("IV_NATIVE_HISTORY_DIR="):
                    root = Path(line.partition("=")[2].strip().strip("'\""))
    except OSError:
        pass
    return root


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--app-dir", type=Path, required=True)
    parser.add_argument("--journal-base", type=Path, required=True)
    parser.add_argument("--days", type=int, default=5, choices=range(1,8))
    parser.add_argument("--sessions", nargs="+", type=date.fromisoformat,
                        help="explicit closed IST sessions (maximum seven)")
    args = parser.parse_args()
    today = datetime.now(IST).date()
    if args.sessions is not None and (not 1 <= len(set(args.sessions)) == len(args.sessions) <= 7
            or any(day >= today for day in args.sessions)):
        parser.error("distinct closed IST sessions required, maximum seven")
    days = args.sessions or [today-timedelta(days=i) for i in range(args.days)]
    samples = {}
    live = live_status()
    inventories = {}
    bounds = journal_bounds(args.journal_base, days, inventories=inventories)
    history = native_history(history_root(args.app_dir/"backend/.env"), days, quote_samples=samples)
    quote_days = [day for day in days if day < today]
    quotes = sampled_native_quote_evidence(args.journal_base, quote_days, samples)
    quotes["capture_inventory_status"] = history.get("status")
    if history.get("status") != "OBSERVED_RECEIPTS_ONLY" or history.get("invalid", 0):
        quotes["status"] = "INCOMPLETE_EVIDENCE"
    oi = sampled_previous_oi_evidence(args.journal_base, {day:inventories[day] for day in quote_days if day in inventories})
    print(json.dumps({"live": live, "committed_bounds": bounds,
                      "native_history": history, "sampled_native_quote_evidence": quotes,
                      "sampled_previous_oi_evidence": oi,
                      "writes": False, "cleanup_authorized": False}, sort_keys=True))


if __name__ == "__main__":
    main()
