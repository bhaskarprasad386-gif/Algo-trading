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
    raw = json.dumps(dict(ltp=payload, token="1"))
    return pa.table(dict(source=["shared-index-runner"], instrument=["NFO:1"], timeframe=["tick"], timestamp_ns=[c._midnight(day)+555*c.MINUTE],
                         sequence=[1], payload_json=[raw], payload_hash=["h"], ingested_at_ns=[1]))


@pytest.mark.parametrize("n,price,status", [(1,12,"READY"),(2,12,"PARTIAL"),(1,None,"PARTIAL")])
def test_quality(n, price, status):
    result = c.certify(table(DAY, price).to_batches()*n, DAY, SCOPE, lambda: True)
    assert result["status"] == status
    assert not result["replay_qualified"]


def test_year_with_interruption(tmp_path, monkeypatch):
    files = {}
    start, end = "2026-01-01","2026-12-31"
    days = [day for day, kind in c.calendar(start, end) if kind=="REGULAR"]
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
    args = dict(start=start, end=end, scopes={day:SCOPE for day in days}, max_sessions=366)
    with pytest.raises(RefreshDeferred):
        c.run(tmp_path, **args, guard=lambda: len(calls)<4)
    result = c.run(tmp_path, **args, guard=lambda: True)
    assert len(result["days"]) == 365 and result["counts"]["READY"] == len(days)
    assert result["processed"] == len(days)-3 and calls.count(next(iter(files))) == 1
    assert c.run(tmp_path, **args, guard=lambda: True)["processed"] == 0
    args["scopes"][days[0]] = dict(SCOPE, fields=["oi"])
    assert c.run(tmp_path, **args, guard=lambda: True)["counts"]["PARTIAL"] == 1


def test_month_missing(tmp_path):
    r = c.run(tmp_path,start="2026-12-01",end="2026-12-31",scopes={},guard=lambda:True)
    assert len(r["days"]) == 31 and r["counts"]["UNAVAILABLE"] > 0
    assert "READY" not in r["counts"]
