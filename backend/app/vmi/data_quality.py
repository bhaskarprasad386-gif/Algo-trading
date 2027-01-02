"""Strict data-quality, read-only shard access, and candle aggregation for VMI.

Invariants:
- Preserves exchange timestamps (IST / Asia/Kolkata).
- Never forward-fills OHLC, OI, IV, or volume as genuine observations.
- Reconstructs candles only from real recorded ticks.
- Marks incomplete candles and detects missing intervals explicitly.
- Reads historical SQLite shards using read-only URI connections and bounded queries
  so live recorder writes are never blocked.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, time as dt_time, timedelta
import json
from math import isfinite
from pathlib import Path
import sqlite3
from typing import Any, Iterable, Sequence
from zoneinfo import ZoneInfo

from app.vmi.contracts import (
    DataCoverageSummary,
    DataQualityStatus,
    SupportedInstrument,
    SupportedTimeframe,
)

IST = ZoneInfo("Asia/Kolkata")
SECOND_NS = 1_000_000_000
MINUTE_NS = 60 * SECOND_NS
HOUR_NS = 60 * MINUTE_NS
DAY_NS = 24 * HOUR_NS

TIMEFRAME_SECONDS: dict[str, int] = {
    "1m": 60,
    "5m": 300,
    "15m": 900,
    "1h": 3600,
    "1d": 86400,
}

# Minimum completed candles required for indicator/chart validity.
MIN_HISTORY_CANDLES: dict[str, int] = {
    "1m": 25,
    "5m": 22,
    "15m": 20,
    "1h": 15,
    "1d": 10,
}

# Maximum acceptable age of the latest tick before marking STALE (seconds).
STALE_THRESHOLD_SECONDS: dict[str, float] = {
    "1m": 120.0,
    "5m": 600.0,
    "15m": 1200.0,
    "1h": 4200.0,
    "1d": 90000.0,
}

MARKET_OPEN_IST = dt_time(9, 15)
MARKET_CLOSE_IST = dt_time(15, 30)


@dataclass(frozen=True, slots=True)
class RecordedTick:
    timestamp_ns: int
    price: float
    volume: int | None = None
    oi: int | None = None
    iv: float | None = None
    instrument: str = ""
    segment: str = "index"  # index | future | option
    option_type: str | None = None  # CE | PE | None
    strike: float | None = None
    expiry: str | None = None
    expiry_type: str | None = None  # WEEKLY | MONTHLY | None
    instrument_type: str | None = None


@dataclass(frozen=True, slots=True)
class OHLCVCandle:
    start_ns: int
    end_ns: int
    open: float
    high: float
    low: float
    close: float
    volume: int | None
    sample_count: int
    complete: bool
    reliable: bool
    gap_before: bool = False
    oi: int | None = None
    iv: float | None = None


@dataclass(frozen=True, slots=True)
class MissingInterval:
    start_ns: int
    end_ns: int
    expected_candles: int
    reason: str = "NO_RECORDED_TICKS"


@dataclass(frozen=True, slots=True)
class CandleSeries:
    instrument: SupportedInstrument
    timeframe: SupportedTimeframe
    as_of_ns: int
    candles: tuple[OHLCVCandle, ...]
    developing: OHLCVCandle | None
    missing_intervals: tuple[MissingInterval, ...]
    status: DataQualityStatus
    freshness_seconds: float | None
    notes: tuple[str, ...] = ()

    @property
    def all_valid_candles(self) -> tuple[OHLCVCandle, ...]:
        return tuple(c for c in self.candles if c.complete and c.reliable)


def _bucket_start_ns(timestamp_ns: int, timeframe: str) -> int:
    if timeframe == "1d":
        dt = datetime.fromtimestamp(timestamp_ns / SECOND_NS, tz=IST)
        day_start = datetime(dt.year, dt.month, dt.day, 9, 15, tzinfo=IST)
        return int(day_start.timestamp() * SECOND_NS)
    if timeframe == "1h":
        # Align 1h NSE candles to 09:15 IST session start when during market day.
        dt = datetime.fromtimestamp(timestamp_ns / SECOND_NS, tz=IST)
        session_open = datetime(dt.year, dt.month, dt.day, 9, 15, tzinfo=IST)
        open_ns = int(session_open.timestamp() * SECOND_NS)
        if timestamp_ns >= open_ns:
            offset = (timestamp_ns - open_ns) // HOUR_NS
            return open_ns + offset * HOUR_NS
    period_ns = TIMEFRAME_SECONDS[timeframe] * SECOND_NS
    return (timestamp_ns // period_ns) * period_ns


def _bucket_end_ns(start_ns: int, timeframe: str) -> int:
    if timeframe == "1d":
        dt = datetime.fromtimestamp(start_ns / SECOND_NS, tz=IST)
        session_close = datetime(dt.year, dt.month, dt.day, 15, 30, tzinfo=IST)
        return int(session_close.timestamp() * SECOND_NS)
    return start_ns + TIMEFRAME_SECONDS[timeframe] * SECOND_NS


def _is_market_session_bucket(start_ns: int, timeframe: str) -> bool:
    dt = datetime.fromtimestamp(start_ns / SECOND_NS, tz=IST)
    if dt.weekday() >= 5:
        return False
    if timeframe == "1d":
        return True
    t = dt.time()
    return MARKET_OPEN_IST <= t < MARKET_CLOSE_IST


def aggregate_candles_strict(
    ticks: Iterable[RecordedTick],
    *,
    instrument: SupportedInstrument,
    timeframe: SupportedTimeframe,
    now_ns: int,
    max_candles: int = 120,
    stale_threshold_seconds: float | None = None,
) -> CandleSeries:
    """Aggregate recorded ticks into OHLCV candles without forward-filling gaps."""
    if now_ns <= 0:
        raise ValueError("now_ns must be positive")
    tf = timeframe.value
    valid_ticks: list[RecordedTick] = []
    for tick in ticks:
        if tick.timestamp_ns <= 0 or tick.timestamp_ns > now_ns + 60 * SECOND_NS:
            continue
        if not isfinite(tick.price) or tick.price <= 0:
            continue
        valid_ticks.append(tick)

    if not valid_ticks:
        return CandleSeries(
            instrument=instrument,
            timeframe=timeframe,
            as_of_ns=now_ns,
            candles=(),
            developing=None,
            missing_intervals=(),
            status=DataQualityStatus.MISSING_DATA,
            freshness_seconds=None,
            notes=("No valid recorded ticks available for instrument/timeframe.",),
        )

    valid_ticks.sort(key=lambda t: t.timestamp_ns)
    latest_tick_ns = valid_ticks[-1].timestamp_ns
    freshness_sec = max(0.0, (now_ns - latest_tick_ns) / SECOND_NS)

    # Group into timeframe buckets
    buckets: dict[int, list[RecordedTick]] = {}
    for tick in valid_ticks:
        b_start = _bucket_start_ns(tick.timestamp_ns, tf)
        buckets.setdefault(b_start, []).append(tick)

    # Compute bucketed volume strictly from monotonic cumulative day volume
    volume_by_bucket: dict[int, int] = {}
    invalid_vol_buckets: set[int] = set()
    prev_vol: int | None = None
    prev_day: tuple[int, int, int] | None = None
    for tick in valid_ticks:
        b_start = _bucket_start_ns(tick.timestamp_ns, tf)
        dt_day = datetime.fromtimestamp(tick.timestamp_ns / SECOND_NS, tz=IST).timetuple()[:3]
        if prev_day != dt_day:
            prev_vol = None
            prev_day = dt_day
        if tick.volume is None or tick.volume < 0:
            invalid_vol_buckets.add(b_start)
            prev_vol = None
        elif prev_vol is None:
            # First tick of session establishes baseline without fabricating delta
            prev_vol = tick.volume
            volume_by_bucket.setdefault(b_start, 0)
        elif tick.volume < prev_vol:
            invalid_vol_buckets.add(b_start)
            prev_vol = tick.volume
        else:
            volume_by_bucket[b_start] = volume_by_bucket.get(b_start, 0) + (tick.volume - prev_vol)
            prev_vol = tick.volume

    sorted_starts = sorted(buckets.keys())
    if len(sorted_starts) > max_candles:
        sorted_starts = sorted_starts[-max_candles:]

    completed: list[OHLCVCandle] = []
    developing: OHLCVCandle | None = None
    missing_intervals: list[MissingInterval] = []
    notes: list[str] = []

    period_ns = TIMEFRAME_SECONDS[tf] * SECOND_NS
    prev_end_ns: int | None = None

    for b_start in sorted_starts:
        group = buckets[b_start]
        b_end = _bucket_end_ns(b_start, tf)
        is_complete = b_end <= now_ns

        gap_before = False
        if prev_end_ns is not None and b_start > prev_end_ns:
            # Check if gap spans at least one full market-session bucket
            if tf == "1d":
                gap_days = (b_start - prev_end_ns) // DAY_NS
                if gap_days > 3:  # beyond weekend
                    missing_intervals.append(
                        MissingInterval(prev_end_ns, b_start, int(gap_days), "MISSING_DAILY_SESSION")
                    )
                    gap_before = True
            else:
                # Count expected market-session buckets between prev_end_ns and b_start
                cursor = prev_end_ns
                missing_count = 0
                while cursor < b_start and missing_count < 500:
                    if _is_market_session_bucket(cursor, tf):
                        missing_count += 1
                    cursor += period_ns
                if missing_count > 0:
                    missing_intervals.append(
                        MissingInterval(prev_end_ns, b_start, missing_count, "INTRADAY_TICK_GAP")
                    )
                    gap_before = True

        # Reliability check: single-tick intraday candles for >=5m are marked unreliable
        # unless it's daily or has >=2 samples covering a reasonable span
        reliable = True
        if tf in ("5m", "15m", "1h") and len(group) < 2:
            reliable = False

        vol = None if b_start in invalid_vol_buckets else volume_by_bucket.get(b_start)
        last_oi = next((t.oi for t in reversed(group) if t.oi is not None), None)
        last_iv = next((t.iv for t in reversed(group) if t.iv is not None), None)

        candle = OHLCVCandle(
            start_ns=b_start,
            end_ns=b_end,
            open=group[0].price,
            high=max(t.price for t in group),
            low=min(t.price for t in group),
            close=group[-1].price,
            volume=vol,
            sample_count=len(group),
            complete=is_complete,
            reliable=reliable,
            gap_before=gap_before,
            oi=last_oi,
            iv=last_iv,
        )
        if is_complete:
            completed.append(candle)
        else:
            developing = candle
        prev_end_ns = b_end

    # Determine explicit DataQualityStatus
    stale_limit = stale_threshold_seconds if stale_threshold_seconds is not None else STALE_THRESHOLD_SECONDS[tf]
    min_req = MIN_HISTORY_CANDLES[tf]
    complete_count = len(completed)
    reliable_count = sum(1 for c in completed if c.reliable)

    if complete_count == 0 and developing is None:
        status = DataQualityStatus.MISSING_DATA
        notes.append("No candles could be reconstructed from recorded ticks.")
    elif freshness_sec > stale_limit:
        status = DataQualityStatus.STALE
        notes.append(f"Latest observation is {freshness_sec:.0f}s old (limit {stale_limit:.0f}s).")
    elif complete_count < min_req:
        status = DataQualityStatus.INSUFFICIENT_HISTORY
        notes.append(f"Only {complete_count} completed {tf} candles available; need at least {min_req}.")
    elif missing_intervals or reliable_count < complete_count:
        status = DataQualityStatus.PARTIAL
        if missing_intervals:
            notes.append(f"Detected {len(missing_intervals)} missing interval(s); gaps are not forward-filled.")
        if reliable_count < complete_count:
            notes.append(f"{complete_count - reliable_count} candle(s) have sparse tick coverage.")
    else:
        status = DataQualityStatus.VALID

    return CandleSeries(
        instrument=instrument,
        timeframe=timeframe,
        as_of_ns=now_ns,
        candles=tuple(completed),
        developing=developing,
        missing_intervals=tuple(missing_intervals),
        status=status,
        freshness_seconds=freshness_sec,
        notes=tuple(notes),
    )


def summarize_coverage(
    series: CandleSeries,
    *,
    has_derivatives: bool = False,
    derivatives_scope: str = "NONE",
    extra_notes: Sequence[str] = (),
) -> DataCoverageSummary:
    notes = list(series.notes)
    for note in extra_notes:
        if note and note not in notes:
            notes.append(note)
    return DataCoverageSummary(
        status=series.status,
        candle_count=len(series.candles) + (1 if series.developing else 0),
        complete_candle_count=len(series.candles),
        missing_interval_count=len(series.missing_intervals),
        freshness_seconds=series.freshness_seconds,
        has_derivatives=has_derivatives,
        derivatives_scope=derivatives_scope,
        notes=notes[:12],
    )


class ReadOnlyShardReader:
    """Bounded, read-only SQLite reader for HistoricalCatalog / daily shards.

    Never opens shards in write mode and never executes unbounded full-table scans.
    """

    def __init__(self, db_paths: Sequence[Path | str], *, max_rows: int = 20_000) -> None:
        self._db_paths = [Path(p) for p in db_paths]
        self._max_rows = max(100, int(max_rows))

    def read_ticks(
        self,
        *,
        instrument: str,
        start_ns: int,
        end_ns: int,
        source: str = "angelone-live",
        segment: str = "index",
    ) -> list[RecordedTick]:
        ticks: list[RecordedTick] = []
        remaining = self._max_rows
        for path in self._db_paths:
            if not path.exists() or remaining <= 0:
                continue
            conn = None
            try:
                uri = f"{path.resolve().as_uri()}?mode=ro"
                conn = sqlite3.connect(uri, uri=True, timeout=0.5, check_same_thread=False)
                conn.execute("PRAGMA query_only=ON")
                conn.execute("PRAGMA busy_timeout=250")
                cur = conn.execute(
                    """
                    SELECT timestamp_ns, payload_json
                    FROM data_catalog
                    WHERE source = ?
                      AND instrument = ?
                      AND timestamp_ns >= ?
                      AND timestamp_ns <= ?
                    ORDER BY timestamp_ns ASC
                    LIMIT ?
                    """,
                    (source, instrument, int(start_ns), int(end_ns), remaining),
                )
                rows = cur.fetchall()
                for ts_ns, payload_json in rows:
                    try:
                        payload = json.loads(payload_json)
                    except (TypeError, ValueError):
                        continue
                    price = payload.get("ltp") or payload.get("price") or payload.get("close")
                    if price is None:
                        continue
                    try:
                        price_f = float(price)
                    except (TypeError, ValueError):
                        continue
                    vol = payload.get("volume")
                    oi = payload.get("oi") or payload.get("open_interest")
                    iv = payload.get("iv")
                    ticks.append(
                        RecordedTick(
                            timestamp_ns=int(ts_ns),
                            price=price_f,
                            volume=int(vol) if vol is not None else None,
                            oi=int(oi) if oi is not None else None,
                            iv=float(iv) if iv is not None else None,
                            instrument=instrument,
                            segment=segment,
                            option_type=payload.get("option_type"),
                            strike=float(payload["strike"]) if payload.get("strike") is not None else None,
                        )
                    )
                remaining -= len(rows)
            except sqlite3.Error:
                continue
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except sqlite3.Error:
                        pass
        return ticks


class ReadOnlySnapshotReader:
    """Bounded reader over finalized, verified immutable VMI snapshots.

    Never opens active WAL recorder databases and never runs unbounded queries.
    """

    def __init__(
        self,
        snapshot_dir: Path | str,
        *,
        lease_dir: Path | str | None = None,
        max_rows: int = 20_000,
        max_lookback_seconds: int = 7 * 86400,
        max_snapshot_age_seconds: float | None = None,
    ) -> None:
        self._snapshot_dir = Path(snapshot_dir)
        self._lease_dir = Path(lease_dir) if lease_dir is not None else None
        self._max_rows = max(100, min(50_000, int(max_rows)))
        self._max_lookback_ns = max(60, int(max_lookback_seconds)) * SECOND_NS
        self._max_snapshot_age_seconds = max_snapshot_age_seconds

    def read_ticks(
        self,
        *,
        instrument: str,
        start_ns: int,
        end_ns: int,
        source: str | None = None,
        segment: str | None = None,
        now_ns: int | None = None,
    ) -> tuple[list[RecordedTick], str]:
        from app.vmi.snapshot import open_verified_snapshot

        if instrument not in ("NIFTY", "BANKNIFTY"):
            raise ValueError(f"Unsupported VMI instrument: {instrument}")
        clamped_start = max(int(start_ns), int(end_ns) - self._max_lookback_ns, 1)
        ticks: list[RecordedTick] = []
        with open_verified_snapshot(
            self._snapshot_dir,
            lease_dir=self._lease_dir,
            max_age_seconds=self._max_snapshot_age_seconds,
            now_ns=now_ns,
        ) as (conn, manifest):
            if source:
                cur = conn.execute(
                    """
                    SELECT timestamp_ns, payload_json
                    FROM data_catalog
                    WHERE source = ?
                      AND instrument = ?
                      AND timestamp_ns >= ?
                      AND timestamp_ns <= ?
                    ORDER BY timestamp_ns ASC
                    LIMIT ?
                    """,
                    (source, instrument, clamped_start, int(end_ns), self._max_rows),
                )
            else:
                cur = conn.execute(
                    """
                    SELECT timestamp_ns, payload_json
                    FROM data_catalog
                    WHERE source IN ('shared-index-runner', 'angelone-live')
                      AND instrument = ?
                      AND timestamp_ns >= ?
                      AND timestamp_ns <= ?
                    ORDER BY timestamp_ns ASC
                    LIMIT ?
                    """,
                    (instrument, clamped_start, int(end_ns), self._max_rows),
                )
            for ts_ns, payload_json in cur.fetchall():
                try:
                    payload = json.loads(payload_json)
                except (TypeError, ValueError):
                    continue
                price = payload.get("ltp") or payload.get("price") or payload.get("close")
                if price is None:
                    continue
                try:
                    price_f = float(price)
                except (TypeError, ValueError):
                    continue
                vol = payload.get("volume")
                oi = payload.get("oi") or payload.get("open_interest")
                iv = payload.get("iv")
                opt_type = payload.get("option_type")
                strike_raw = payload.get("strike")
                inst_type = payload.get("instrument_type")
                raw_seg = str(payload.get("segment") or "").lower()
                if opt_type in ("CE", "PE") and strike_raw is not None:
                    resolved_seg = "option"
                elif str(inst_type or "").upper() in ("FUTIDX", "FUT") or raw_seg == "future":
                    resolved_seg = "future"
                else:
                    resolved_seg = segment or "index"
                ticks.append(
                    RecordedTick(
                        timestamp_ns=int(ts_ns),
                        price=price_f,
                        volume=int(vol) if vol is not None else None,
                        oi=int(oi) if oi is not None else None,
                        iv=float(iv) if iv is not None else None,
                        instrument=instrument,
                        segment=resolved_seg,
                        option_type=opt_type,
                        strike=float(strike_raw) if strike_raw is not None else None,
                        expiry=str(payload["expiry"]) if payload.get("expiry") else None,
                        expiry_type=str(payload["expiry_type"]).upper() if payload.get("expiry_type") else None,
                        instrument_type=str(inst_type).upper() if inst_type else None,
                    )
                )
            return ticks, manifest.snapshot_id

