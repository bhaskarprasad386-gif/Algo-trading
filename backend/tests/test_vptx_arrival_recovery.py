"""Accepted-arrival coverage and isolated journal recovery."""
from copy import deepcopy
from datetime import datetime
from pathlib import Path
import sqlite3

from app.scanner.vptx_arrival_recovery import ArrivalRecovery, ReadOnlyJournal, RING_CAPACITY
from app.scanner.vptx_live_worker import LiveScanner
from app.scanner.vptx_live_mailbox import SharedTapePublisher, MAX_FEED_BYTES, read_snapshot
from tests.test_vptx_live_worker import NOW, frame, row, state


def compact(stamp, price, ordinal, *, kind="future", session="provider:3:2:1"):
    result = row(stamp, price, kind=kind, volume=1000+ordinal, session=session)
    result["canonical_ns"] = result["timestamp_ns"]
    result["ordinal"] = ordinal
    return result


def with_ring(f, rows, path=None):
    f["arrivals"] = {"NIFTY": {"future": rows}}
    f["journal_path"] = str(path) if path else None
    return f


def write_journal(path, rows):
    import json
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE data_catalog (source, instrument, timeframe, timestamp_ns INTEGER, sequence INTEGER, payload_json)")
    db.execute("CREATE INDEX arrival_idx ON data_catalog(source,instrument,timeframe,sequence)")
    db.execute("CREATE INDEX anchor_idx ON data_catalog(source,instrument,timeframe,timestamp_ns)")
    for n, r in rows:
        payload = {"provider_session_id": r["session"], "provider_sequence_number": r.get("sequence"),
                   "exchange_timestamp_ns": r["timestamp_ns"], "received_at_wall_ns": r["received_ns"],
                   "ltp": r["price"], **{k: r.get(k) for k in ("bid","ask","bid_qty","ask_qty","volume","oi","expiry")}}
        db.execute("INSERT INTO data_catalog VALUES (?,?,?,?,?,?)",
                   ("shared-index-runner", r["key"], "tick", r["canonical_ns"], n, json.dumps(payload)))
    db.commit()
    db.close()


def test_arrival_ring_keeps_late_record_older_than_source_history():
    s = LiveScanner()
    f = frame()
    r = compact(NOW, 25036, 31)
    f["tapes"]["NIFTY"]["future"][-1] = {k:v for k,v in r.items() if k != "ordinal"}
    first = state(s.step(with_ring(f, [r]), NOW))
    late = compact(NOW-999_999, 24900, 32)
    late["received_ns"] = (NOW+100000)*1_000_000
    # Source tape intentionally unchanged; only arrival ring exposes late record.
    out = state(s.step(with_ring(f, [r,late]), NOW+100000))
    assert out["observations"] == first["observations"]+1
    assert out["evaluations"] == first["evaluations"]+1
    assert out["futures_price"] == first["futures_price"]
    assert out["history_revisions"] == first["history_revisions"]+1
    assert state(s.step(f, NOW+200000))["evaluations"] == out["evaluations"]


def test_exact_gap_recovery_counts_and_never_creates_live_signal(tmp_path):
    path = tmp_path/"journal.sqlite3"
    a = compact(NOW, 25036, 31)
    b = compact(NOW+1000, 25037, 32)
    c = compact(NOW+2000, 25038, 33)
    d = compact(NOW+3000, 25039, 34)
    write_journal(path, [(100,a),(103,b),(108,c),(110,d)])
    before_bytes = path.read_bytes()
    f = frame()
    f["tapes"]["NIFTY"]["future"][-1] = {k:v for k,v in a.items() if k != "ordinal"}
    s = LiveScanner()
    s.step(with_ring(f,[a],path),NOW)
    f["tapes"]["NIFTY"]["future"].append({k:v for k,v in d.items() if k != "ordinal"})
    live = state(s.step(with_ring(f,[d],path),NOW+3000))
    ids = [c["signal_id"] for c in live["candidates"]]
    assert live["arrival_recovery"]["future"]["missed"] == 2
    assert live["arrival_recovery"]["future"]["pending"] == 2
    for _ in range(10):
        s.work_recovery(f)
    result = state(s.step(f,NOW+120000))
    recovery = result["arrival_recovery"]["future"]
    assert recovery["count_matched"] == recovery["replayed"] == 2
    assert recovery["pending"] == 0 and recovery["unresolved"] == 0
    assert recovery["last_recovery_evidence"]["kind"] == "future"
    assert [c["signal_id"] for c in result["candidates"]] == ids
    assert result["futures_price"] == live["futures_price"]
    assert path.read_bytes() == before_bytes


def test_gap_mismatch_and_generation_fence(tmp_path):
    path=tmp_path/"journal.sqlite3"
    a=compact(NOW,25036,1)
    b=compact(NOW+1000,25037,2)
    d=compact(NOW+3000,25039,4)
    write_journal(path,[(1,a),(2,b),(4,d)])  # one missing durable row
    rec=ArrivalRecovery()
    f=frame()
    f["tapes"]["NIFTY"]["future"][-1]=a
    rec.observe(with_ring(f,[a],path))
    f["tapes"]["NIFTY"]["future"].append(d)
    rec.observe(with_ring(f,[d],path))
    for _ in range(10):
        rec.work_one(f,lambda j,r:{"price":r["price"]},lambda j:None)
    assert rec.snapshot("NIFTY")["future"]["status"] == "JOURNAL_COUNT_MISMATCH"
    assert rec.snapshot("NIFTY")["future"]["unresolved"] == 2
    assert rec.snapshot("NIFTY")["future"]["count_matched"] == 0
    e=compact(NOW+5000,25040,6)
    f["tapes"]["NIFTY"]["future"].append(e)
    rec.observe(with_ring(f,[e],path))
    assert rec.pending
    f["generation"]="new:2"
    rec.observe(f)
    assert not rec.pending


def test_state_arrival_ordinals_include_evicted_delayed_records_and_retire():
    from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
    s=SharedIndexMarketDataState()
    key=InstrumentKey("NFO","FUT","2")
    option=InstrumentKey("NFO","OPT","3")
    s.retain_instruments([key,option])
    for n in range(RING_CAPACITY+1):
        assert s.on_record(MarketDataRecord(key,"NIFTYFUT",InstrumentType.FUTURE,(NOW+n)*1_000_000,ltp=25000+n,underlying="NIFTY"))
    late=MarketDataRecord(key,"NIFTYFUT",InstrumentType.FUTURE,(NOW-100000)*1_000_000,ltp=24999,underlying="NIFTY")
    assert s.on_record(late)
    assert s.on_record(MarketDataRecord(option,"OPTION",InstrumentType.OPTION,NOW*1_000_000,ltp=100,underlying="NIFTY",strike=25000,option_type=OptionType.CALL))
    tapes,arrivals=s.strategy_tape_snapshot(include_arrivals=True)
    records=arrivals[("NIFTY","future")]
    assert len(records)==RING_CAPACITY
    assert records[-1]==(RING_CAPACITY+2,late)
    assert late not in tapes[("NIFTY","future")]
    assert set(arrivals)=={("NIFTY","future")}
    s.retain_instruments([option])
    assert s.strategy_tape_snapshot(include_arrivals=True)==({}, {})


def test_recovery_waits_for_committed_anchor_without_age_cutoff(tmp_path):
    path = tmp_path/"journal.sqlite3"
    a = compact(NOW,25036,1)
    b = compact(NOW-100000,25000,2)
    d = compact(NOW+1000,25037,3)
    write_journal(path,[(1,a),(2,b)])
    rec=ArrivalRecovery()
    f=frame()
    f["tapes"]["NIFTY"]["future"][-1]=a
    rec.observe(with_ring(f,[a],path))
    f["tapes"]["NIFTY"]["future"].append(d)
    rec.observe(with_ring(f,[d],path))
    for _ in range(5):
        rec.work_one(f,lambda job,r:{"price":r["price"]},lambda job:None)
    assert rec.pending and rec.snapshot("NIFTY")["future"]["count_matched"]==0
    # Recorder's SQLite projection catches up after the live sample.
    path.unlink()
    write_journal(path,[(1,a),(2,b),(3,d)])
    f["published_at_ms"] += 600000
    for _ in range(10):
        rec.work_one(f,lambda job,r:{"price":r["price"]},lambda job:None)
    assert rec.snapshot("NIFTY")["future"]["count_matched"] == 1
    assert rec.snapshot("NIFTY")["future"]["last_recovery_evidence"]["price"] == b["price"]


def test_gap_recovery_read_only_wal_reader(tmp_path):
    path = tmp_path/"journal.sqlite3"
    a = compact(NOW,25036,1)
    b = compact(NOW+1000,25037,2)
    write_journal(path,[(1,a),(2,b)])
    writer = sqlite3.connect(path)
    try:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("UPDATE data_catalog SET sequence=4 WHERE sequence=2")
        writer.commit()
        assert ReadOnlyJournal(path).anchor(b)==4
        # Readonly replay does not change the committed sequence or journal mode.
        assert writer.execute("PRAGMA journal_mode").fetchone()[0]=="wal"
        assert writer.execute("SELECT COUNT(*) FROM data_catalog").fetchone()[0]==2
    finally:
        writer.close()


def test_coarse_timestamp_anchor_recovers_beyond_first_page_for_both_worker_policies(tmp_path):
    from app.scanner.vptx_arrival_recovery import ANCHOR_PAGE_SIZE

    path = tmp_path / "journal.sqlite3"
    rows = []
    for ordinal in range(1, ANCHOR_PAGE_SIZE + 5):
        item = compact(NOW, 25000 + ordinal, ordinal)
        item["received_ns"] = NOW * 1_000_000 + ordinal
        item["sequence"] = ordinal
        rows.append((ordinal, item))
    a, b, c, d = [item for _, item in rows[-4:]]
    write_journal(path, rows[:-1])  # upper anchor is not committed yet
    for strict in (False, True):
        rec = ArrivalRecovery(strict_count=strict)
        f = frame()
        f["tapes"]["NIFTY"]["future"][-1] = a
        rec.observe(with_ring(f, [a], path))
        f["tapes"]["NIFTY"]["future"].append(d)
        rec.observe(with_ring(f, [d], path))
        rec.work_one(f, lambda job, item: {}, lambda job: None)
        assert rec.pending[0].lower is None
        assert rec.pending[0].lower_search_after == ANCHOR_PAGE_SIZE
        rec.work_one(f, lambda job, item: {}, lambda job: None)
        assert rec.pending[0].lower == a["ordinal"]
        # Wait through at least one complete unsuccessful search, then let
        # the durable recorder catch up. No tick-age cutoff is involved.
        for _ in range(4):
            rec.work_one(f, lambda job, item: {}, lambda job: None)
        assert rec.pending and rec.pending[0].upper is None
        path.unlink()
        write_journal(path, rows)
        seen, reconciled = [], []
        for _ in range(12):
            rec.work_one(f, lambda job, item: seen.append(item["sequence"]) or {},
                         lambda job: reconciled.append(job.count))
        assert seen == [b["sequence"], c["sequence"]]
        assert reconciled == [2]
        stats = rec.snapshot("NIFTY")["future"]
        assert stats["count_matched"] == 2
        assert stats["pending"] == stats["unresolved"] == 0
        path.unlink()
        write_journal(path, rows[:-1])


def test_anchor_pagination_does_not_skip_base_when_daily_page_is_full(tmp_path):
    from app.scanner.vptx_arrival_recovery import ANCHOR_PAGE_SIZE, IST

    base = tmp_path / "journal.sqlite3"
    target = compact(NOW, 25000, ANCHOR_PAGE_SIZE + 1)
    target["received_ns"] = NOW * 1_000_000 + ANCHOR_PAGE_SIZE + 1
    target["sequence"] = ANCHOR_PAGE_SIZE + 1
    day = datetime.fromtimestamp(target["canonical_ns"] / 1e9, IST)
    daily = tmp_path / f"journal_{day:%Y_%m_%d}.sqlite3"
    def candidate(n):
        item = compact(NOW, 25000, n)
        item["received_ns"] = NOW * 1_000_000 + n
        item["sequence"] = n
        return n, item
    write_journal(daily, [candidate(n) for n in range(1000, 1000 + ANCHOR_PAGE_SIZE)])
    write_journal(base, [candidate(n) for n in range(1, ANCHOR_PAGE_SIZE + 1)] + [(target["ordinal"], target)])
    journal = ReadOnlyJournal(base)
    anchor, cursor = journal.anchor_page(target)
    assert anchor is None and cursor == ANCHOR_PAGE_SIZE
    assert journal.anchor_page(target, cursor) == (target["ordinal"], 0)


def _cross_shard_gap(tmp_path, *, count=70, duplicate=False):
    from app.scanner.vptx_arrival_recovery import IST

    base = tmp_path / "journal.sqlite3"
    rows = []
    for n in range(1, count + 3):
        stamp = NOW if n in (1, count + 2) or n % 2 else NOW - 86_400_000
        item = compact(stamp, 25000 + n, n)
        item["received_ns"] = NOW * 1_000_000 + n
        item["sequence"] = n
        rows.append((n, item))
    day = datetime.fromtimestamp(rows[1][1]["canonical_ns"] / 1e9, IST)
    older = tmp_path / f"journal_{day:%Y_%m_%d}.sqlite3"
    day_rows = [(n, r) for n, r in rows if r["canonical_ns"] != NOW * 1_000_000]
    base_rows = [(n, r) for n, r in rows if r["canonical_ns"] == NOW * 1_000_000]
    if duplicate:
        base_rows.append(day_rows[0])
    write_journal(base, base_rows)
    write_journal(older, day_rows)
    f = frame()
    rec = ArrivalRecovery(strict_count=True)
    a, d = rows[0][1], rows[-1][1]
    f["tapes"]["NIFTY"]["future"][-1] = a
    rec.observe(with_ring(f, [a], base))
    f["tapes"]["NIFTY"]["future"].append(d)
    rec.observe(with_ring(f, [d], base))
    assert rec.pending
    return rec, f


def test_cross_shard_gap_replays_global_sequence_across_multiple_bounded_pages(tmp_path):
    from app.scanner.vptx_arrival_recovery import PAGE_SIZE

    rec, f = _cross_shard_gap(tmp_path)
    seen, reconciled = [], []
    for _ in range(30):
        rec.work_one(f, lambda job, item: seen.append(item["sequence"]) or {},
                     lambda job: reconciled.append(job.count))
        if rec.pending:
            assert len(rec.pending[0].page_rows) <= PAGE_SIZE
    assert seen == list(range(2, 72))
    assert reconciled == [70]
    assert rec.snapshot("NIFTY")["future"]["count_matched"] == 70


def test_duplicate_cross_shard_sequence_fences_before_reconciliation(tmp_path):
    rec, f = _cross_shard_gap(tmp_path, duplicate=True)
    seen, reconciled = [], []
    for _ in range(20):
        rec.work_one(f, lambda job, item: seen.append(item["sequence"]) or {},
                     lambda job: reconciled.append(job.count))
    stats = rec.snapshot("NIFTY")["future"]
    assert not seen and not reconciled
    assert stats["status"] == "JOURNAL_INTEGRITY_ERROR"
    assert stats["count_matched"] == 0 and stats["unresolved"] == 70


def test_cross_shard_read_retry_does_not_repeat_calculation(tmp_path, monkeypatch):
    rec, f = _cross_shard_gap(tmp_path, count=4)
    original = ReadOnlyJournal.page
    calls, seen, reconciled = [], [], []

    def flaky(self, path, *args):
        calls.append(path)
        if len(calls) == 2:
            raise sqlite3.OperationalError("injected busy reader")
        return original(self, path, *args)

    monkeypatch.setattr(ReadOnlyJournal, "page", flaky)
    for _ in range(20):
        before = len(calls)
        rec.work_one(f, lambda job, item: seen.append(item["sequence"]) or {},
                     lambda job: reconciled.append(job.count))
        assert len(calls) - before <= 1
        if len(calls) == 2:
            assert not seen
    assert seen == [2, 3, 4, 5]
    assert reconciled == [4]
