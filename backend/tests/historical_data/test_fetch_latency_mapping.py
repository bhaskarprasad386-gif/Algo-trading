import hashlib
import json
from types import SimpleNamespace

import pytest

from app.backtesting import drive_parquet as drive
from app.historical_data import data_gateway as gw
from app.historical_data.field_mapping import resolve_field, provenance


def receipt(blocks):
    return {"remote": "test", "bytes": sum(map(len, blocks)),
            "blocks": [hashlib.sha256(b).hexdigest() for b in blocks]}


def setup(monkeypatch, blocks, corrupt=False, interrupt=False):
    calls = []
    data = b"".join(blocks)
    def transfer(cmd, guard, deadline, consume):
        a = int(cmd[cmd.index("--offset")+1])
        n = int(cmd[cmd.index("--count")+1])
        calls.append((a, n))
        chunk = data[a:a+n]
        if interrupt:
            consume(chunk[:5])
            raise drive.TransferFailed("cat", 1)
        if corrupt:
            chunk = chunk[:-1] + bytes([chunk[-1] ^ 1])
        consume(chunk)
    monkeypatch.setattr(drive, "_transfer", transfer)
    monkeypatch.setattr(gw.shutil, "disk_usage", lambda _: SimpleNamespace(free=10**11))
    return calls


def test_coalesced_exact_plan_and_warm(tmp_path, monkeypatch):
    blocks = [bytes([n])*drive.BLOCK for n in (1,2,3)] + [b"tail"]
    r = receipt(blocks)
    calls = setup(monkeypatch, blocks)
    c = gw.BlockCache(tmp_path, max_download_bytes=r["bytes"])
    with gw.CachedRanges(r, lambda: True, c) as stream:
        stream.planned = {0,1,2}  # tail deliberately excluded
        assert stream.read(drive.BLOCK*3) == b"".join(blocks[:3])
    assert calls == [(0, drive.BLOCK*3)]
    assert c.range_requests == 1 and c.downloads == 3
    assert c.download_bytes == drive.BLOCK*3
    warm = gw.BlockCache(tmp_path, max_download_bytes=0)
    with gw.CachedRanges(r, lambda: True, warm) as stream:
        stream.planned = {0,1,2}
        assert stream.read(drive.BLOCK*3) == b"".join(blocks[:3])
        with pytest.raises(gw.DownloadLimitExceeded):
            stream.read(1)
    assert warm.hits == 3 and warm.download_bytes == 0
    assert len(calls) == 1


@pytest.mark.parametrize("failure", ["corrupt", "interrupted"])
def test_coalesced_failure_is_atomic(tmp_path, monkeypatch, failure):
    blocks = [b"a"*drive.BLOCK, b"last"]
    r = receipt(blocks)
    calls = setup(monkeypatch, blocks, corrupt=failure=="corrupt", interrupt=failure=="interrupted")
    c = gw.BlockCache(tmp_path, max_download_bytes=r["bytes"])
    with gw.CachedRanges(r, lambda: True, c) as stream:
        stream.planned={0,1}
        with pytest.raises(drive.VerificationError):
            stream.read(1)
    assert calls == [(0,r["bytes"])]
    assert c.requested_bytes == r["bytes"] and c.download_bytes == 0
    assert not any((c.root / digest).exists() for digest in r["blocks"])


def test_budget_limits_prefetch(tmp_path, monkeypatch):
    blocks = [b"a"*drive.BLOCK, b"last"]
    r = receipt(blocks)
    calls = setup(monkeypatch, blocks)
    c = gw.BlockCache(tmp_path, max_download_bytes=drive.BLOCK)
    with gw.CachedRanges(r, lambda: True, c) as stream:
        stream.planned={0,1}
        assert stream.read(1)==b"a"
        stream.seek(drive.BLOCK)
        with pytest.raises(gw.DownloadLimitExceeded):
            stream.read(1)
    assert calls == [(0,drive.BLOCK)]


def test_guard_blocks_batch(tmp_path, monkeypatch):
    blocks = [b"a"*drive.BLOCK, b"last"]
    calls = setup(monkeypatch, blocks)
    c = gw.BlockCache(tmp_path)
    from app.backtesting.drive_catalog_refresh import RefreshDeferred
    with gw.CachedRanges(receipt(blocks), lambda: False, c) as stream:
        stream.planned={0,1}
        with pytest.raises(RefreshDeferred):
            stream.read(1)
    assert not calls


def test_projection_preserves_raw_units_and_nulls():
    obj = {"ltp": 140.05, "iv": None, "payload": {
        "last_traded_price": 14005, "total_buy_quantity": 0,
        "best_5_buy_data": [{"price":14000}], "last_traded_timestamp": 1797395400,
        "model_iv": 0.43}}
    assert resolve_field(obj, "ltp") == (140.05, "ltp")
    assert resolve_field(obj, "raw_total_buy_quantity") == (0, "payload.total_buy_quantity")
    assert resolve_field(obj, "payload.last_traded_price") == (14005,"payload.last_traded_price")
    assert resolve_field(obj, "raw_best_5_buy_data")[0] == [{"price":14000}]
    assert resolve_field(obj, "raw_last_traded_timestamp")[0] == 1797395400
    assert provenance(*resolve_field(obj, "iv")) == {"status":"NULL","source":"iv"}
    assert provenance(*resolve_field({"payload":{"model_iv":0.43}}, "iv")) == {
        "status":"MISSING","source":None}
    assert resolve_field(obj, "payload.best_5_buy_data.0.price") == (None,None)
    assert resolve_field({"payload.total_buy_quantity":8,"payload":{"total_buy_quantity":4}},
                         "payload.total_buy_quantity") == (8,"payload.total_buy_quantity")


def test_fetch_mapping_and_source_provenance(tmp_path, monkeypatch):
    pa = pytest.importorskip("pyarrow", reason="Parquet integration requires requirements-parquet.txt")
    row = {"timestamp_ns": 1,"instrument":"token","payload_json":json.dumps(
        {"underlying":"NIFTY","instrument_type":"option","ltp":10,
         "payload":{"total_buy_quantity":0,"total_sell_quantity":11}})}
    monkeypatch.setattr(gw,"calendar",lambda *_:[("2026-12-16","REGULAR")])
    monkeypatch.setattr(gw,"_receipt",lambda *_:{"sha256":"pin","bytes":1})
    monkeypatch.setattr(gw,"_select",lambda *a,**k:[pa.RecordBatch.from_pylist([row])])
    result=list(gw.fetch(tmp_path,start="2026-12-16",end="2026-12-16",guard=lambda:True,
                         underlying="NIFTY",kind="option",columns=("instrument","timestamp_ns"),
                         fields=("ltp","raw_total_buy_quantity","payload.total_sell_quantity","iv"),
                         field_provenance=True))
    out=result[0][1][0]
    assert out["ltp"]==10 and out["raw_total_buy_quantity"]==0
    assert out["payload.total_sell_quantity"]==11 and out["iv"] is None
    assert out["_field_provenance"]["iv"]["status"]=="MISSING"
    assert "payload_json" not in out
