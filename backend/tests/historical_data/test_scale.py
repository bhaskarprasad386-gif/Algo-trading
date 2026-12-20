import hashlib
import json
import pytest

from app.backtesting import drive_parquet as drive
from app.backtesting.drive_catalog_refresh import RefreshDeferred
from app.historical_data import certification as c

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
DAY = "2026-12-18"
SCOPE = dict(expected={"NFO:1": [["09:15","09:16"]]})


def table(day, payload=12):
    raw = json.dumps(dict(ltp=payload, token="1", payload={
        "last_traded_timestamp": c._midnight(day)//10**9 + 555*60}))
    return pa.table(dict(source=["shared-index-runner"], instrument=["NFO:1"], timeframe=["tick"], timestamp_ns=[c._midnight(day)+555*c.MINUTE],
                         sequence=[1], payload_json=[raw], payload_hash=["h"], ingested_at_ns=[1]))


@pytest.mark.parametrize("n,price,status", [(1,12,"READY"),(2,12,"PARTIAL"),(1,None,"PARTIAL")])
def test_quality(n, price, status):
    result = c.certify(table(DAY, price).to_batches()*n, DAY, SCOPE, lambda: True)
    assert result["status"] == status
    assert not result["replay_qualified"]


def fake_partitions(tmp_path, monkeypatch, days):
    files = {}
    for day in days:
        buf = pa.BufferOutputStream()
        pq.write_table(table(day).replace_schema_metadata({
            "session":day, "manifest_sha256":"f"*64}), buf)
        data = buf.getvalue().to_pybytes()
        sha = hashlib.sha256(data).hexdigest()
        r = dict(session=day, manifest_sha256="f"*64, records=1, bytes=len(data), sha256=sha,
                 blocks=[sha], block_size=drive.BLOCK, readback_verified=True)
        r["remote"] = drive._remote(r)
        files[r["remote"]] = data
        drive._commit_receipt(tmp_path, r, lambda: True)
    calls = []

    def transfer(cmd, guard, deadline, consume):
        calls.append(cmd[2])
        consume(files[cmd[2]])

    monkeypatch.setattr(drive, "_transfer", transfer)
    return files, calls


def test_year_with_interruption(tmp_path, monkeypatch):
    start, end = "2026-01-01","2026-12-31"
    days = [day for day, kind in c.calendar(start, end) if kind=="REGULAR"]
    files, calls = fake_partitions(tmp_path, monkeypatch, days)
    args = dict(start=start, end=end, scopes={day:SCOPE for day in days}, max_sessions=366)
    with pytest.raises(RefreshDeferred):
        c.run(tmp_path, **args, guard=lambda: len(calls)<4)
    result = c.run(tmp_path, **args, guard=lambda: True)
    assert len(result["days"]) == 365 and result["counts"]["READY"] == len(days)
    assert result["processed"] == len(days)-3 and calls.count(next(iter(files))) == 1
    assert c.run(tmp_path, **args, guard=lambda: True)["processed"] == 0
    args["scopes"][days[0]] = dict(SCOPE, fields=["oi"])
    fresh = c.run(tmp_path, **args, guard=lambda: True)
    assert fresh["counts"]["PARTIAL"] == 1
    item = fresh["days"][days[0]]
    assert item["reasons"] == {"MISSING_FIELDS": {"NFO:1/oi": 1}}
    repeated = c.run(tmp_path, **args, guard=lambda: True)["days"][days[0]]
    assert repeated == dict(item, reused=True)
    from app.historical_data.quality_report import read_evidence
    assert read_evidence(tmp_path, item["key"])["session"] == days[0]


def test_month_missing(tmp_path):
    r = c.run(tmp_path,start="2026-12-01",end="2026-12-31",scopes={},guard=lambda:True)
    assert len(r["days"]) == 31 and r["counts"]["UNAVAILABLE"] > 0
    assert "READY" not in r["counts"]


def quote(day, key, stamp, minute=555, seq=1):
    raw = json.dumps({"ltp": 12, "token": "1", "payload": {"last_traded_timestamp": stamp}})
    return pa.record_batch(dict(instrument=[key], timestamp_ns=[c._midnight(day)+minute*c.MINUTE],
                                sequence=[seq], payload_json=[raw]))


@pytest.mark.parametrize("value,category", [
    (None, "unknown"), (True, "unknown"), (1797588893000, "unknown"),
    (1797588893, "prior"), (c._midnight("2026-12-20")//10**9, "later")])
def test_closed_day_quotes_cannot_certify(value, category):
    day = "2026-12-19"
    r = c.certify([quote(day,"NFO:1",value)],day,SCOPE,lambda:True)
    assert r["status"] == "PARTIAL"
    assert r["trade_day_counts"] == {"NFO:1": {category: 1}}
    assert r["unconfirmed_trade_minutes"] == {"NFO:1": ["09:15-09:16"]}


def test_trade_evidence_is_per_minute_not_per_tick():
    start = c._midnight(DAY)//10**9
    batches = [quote(DAY,"NFO:1",start-1), quote(DAY,"NFO:1",start,seq=2)]
    assert c.certify(batches,DAY,SCOPE,lambda:True)["status"] == "READY"
    batches.append(quote(DAY,"NFO:1",start-1,minute=556))
    spec = dict(expected={"NFO:1":[["09:15","09:17"]]})
    r = c.certify(batches,DAY,spec,lambda:True)
    assert r["unconfirmed_trade_minutes"] == {"NFO:1":["09:16-09:17"]}
    assert r["status"] == "PARTIAL"


def test_index_does_not_require_trade_timestamp():
    spec = dict(expected={"NSE:1":[["09:15","09:16"]]})
    r = c.certify([quote(DAY,"NSE:1",None)],DAY,spec,lambda:True)
    assert r["status"] == "READY" and not r["trade_day_counts"]


def test_limit_keeps_finished_days_and_resumes(tmp_path, monkeypatch):
    days = ["2026-12-16", "2026-12-17", "2026-12-18"]
    files, calls = fake_partitions(tmp_path, monkeypatch, days)
    args = dict(start=days[0], end=days[-1], scopes=dict.fromkeys(days, SCOPE), guard=lambda: True)
    budget = len(next(iter(files.values())))
    result = c.run(tmp_path, cache=c.BlockCache(tmp_path, max_download_bytes=budget), **args)
    assert result["counts"] == {"READY": 1, "PENDING": 2}
    assert result["download_blocked_day"] == days[1]
    assert result["days"][days[2]]["reason"] == "WAITING_FOR_DOWNLOAD_BUDGET"
    assert len(calls) == 1
    resumed = c.run(tmp_path, **args)
    assert resumed["processed"] == 2 and resumed["counts"] == {"READY": 3}
    assert resumed["days"][days[0]]["reused"]
    assert calls == list(files)


def test_cache_only_keeps_later_checkpoint(tmp_path, monkeypatch):
    from app.historical_data.operations import execute
    from types import SimpleNamespace
    days = ["2026-12-17", "2026-12-18"]
    _, calls = fake_partitions(tmp_path, monkeypatch, days)
    c.run(tmp_path, start=days[1], end=days[1], scopes={days[1]:SCOPE}, guard=lambda: True)
    spec = tmp_path / "scope.json"
    spec.write_text(json.dumps(dict(scopes=dict.fromkeys(days, SCOPE))))
    args = SimpleNamespace(action="certify", state=tmp_path, start=days[0], end=days[1],
                           spec=spec, limit=10, max_download_bytes=0)
    report, summary = execute(args, lambda: True)
    assert report["days"][days[1]]["reused"] and len(calls) == 1
    assert summary["download_blocked_day"] == days[0]
    assert summary["READY"] == summary["PENDING"] == 1
    assert summary["verified_download_bytes"] == 0


@pytest.mark.parametrize("fault,status,reason", [
    ("timeout", "PENDING", "DRIVE_TIMEOUT"),
    ("transient", "PENDING", "DRIVE_TEMPORARY_ERROR"),
    ("missing", "UNAVAILABLE", "DRIVE_TRANSFER_FAILED"),
    ("corrupt", "UNAVAILABLE", "RANGE_INTEGRITY_FAILURE"),
])
def test_transfer_fault_keeps_verified_progress(tmp_path, monkeypatch, fault, status, reason):
    from app.historical_data.operations import execute
    from types import SimpleNamespace

    days = ["2026-12-16", "2026-12-17", "2026-12-18"]
    files, calls = fake_partitions(tmp_path, monkeypatch, days)
    transfer = drive._transfer
    remotes = list(files)
    attempted = []

    def fail_second(cmd, guard, deadline, consume):
        remote = cmd[2]
        attempted.append(remote)
        if remote != remotes[1]:
            return transfer(cmd, guard, deadline, consume)
        if fault == "corrupt":
            return consume(b"x"*len(files[remote]))
        consume(files[remote][:7])
        if fault == "timeout":
            raise drive.DriveTimeout()
        raise drive.TransferFailed("cat", 5 if fault == "transient" else 4)

    spec = tmp_path / "scope.json"
    spec.write_text(json.dumps(dict(scopes=dict.fromkeys(days, SCOPE))))
    args = SimpleNamespace(action="certify", state=tmp_path, start=days[0], end=days[2],
                           spec=spec, limit=10, max_download_bytes=None)
    monkeypatch.setattr(drive, "_transfer", fail_second)
    report, summary = execute(args, lambda: True)
    assert attempted == remotes[:2]
    assert summary["error"] == reason and summary["completed_this_run"] == 1
    assert report["days"][days[1]] == dict(status=status, reason=reason)
    assert report["days"][days[2]]["status"] == "PENDING"
    monkeypatch.setattr(drive, "_transfer", transfer)
    resumed, summary = execute(args, lambda: True)
    assert resumed["processed"] == 2 and summary["READY"] == 3
    assert calls == remotes
