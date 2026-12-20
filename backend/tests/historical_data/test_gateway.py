import hashlib
import shutil
import time
from types import SimpleNamespace

import pytest

from app.historical_data import data_gateway as gateway
from app.backtesting.drive_parquet import publish_partition, VerificationError
from app.backtesting.drive_catalog_refresh import RefreshDeferred


def test_cache(tmp_path, monkeypatch):
    cache = gateway.BlockCache(tmp_path, gateway.BLOCK)
    raw = b"z"*gateway.BLOCK
    digest = hashlib.sha256(raw).hexdigest()
    path = cache.root/digest
    monkeypatch.setattr(shutil, "disk_usage", lambda _: SimpleNamespace(free=10**10))
    assert cache.get(digest, len(raw), lambda: raw, lambda: True) == raw
    assert cache.get(digest, len(raw), lambda: pytest.fail(), lambda: True) == raw
    path.write_bytes(b"x"*len(raw))
    with pytest.raises(ValueError):
        cache.get(digest, len(raw), lambda: b"x"*len(raw), lambda: True)
    with pytest.raises(RefreshDeferred):
        cache.get(digest, len(raw), lambda: raw, lambda: False)
    cache.get(hashlib.sha256(b"a").hexdigest(), 1, lambda: b"a", lambda: True)
    assert not path.exists()
    monkeypatch.setattr(shutil, "disk_usage", lambda _: SimpleNamespace(free=1))
    cache.get(digest, len(raw), lambda: raw, lambda: True)
    assert not path.exists()


def test_preflight_missing(tmp_path):
    with pytest.raises(VerificationError):
        list(gateway.fetch(tmp_path, start="2026-12-17", end="2026-12-18", guard=lambda: True))


def test_selective_fetch(tmp_path, monkeypatch):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    if not shutil.which("rclone"):
        pytest.skip("rclone required")
    alias = tmp_path / "alias"
    alias.write_text(f"[gdrive]\ntype = alias\nremote = {tmp_path}/remote\n")
    monkeypatch.setenv("RCLONE_CONFIG", str(alias))
    monkeypatch.setattr(shutil, "disk_usage", lambda _: SimpleNamespace(free=10**10))
    day = "2026-12-18"
    t = gateway._midnight(day)+555*gateway.MINUTE
    path = tmp_path / "x.parquet"
    rows = [("s", "NFO:1", "tick", t+i, i,
             '{"underlying":"NIFTY","instrument_type":"future","ltp":12}', "h", t)
            for i in (0, gateway.MINUTE)]
    table = pa.table(dict(zip(gateway.COLUMNS, zip(*rows))))
    pq.write_table(table.replace_schema_metadata({"session": day, "manifest_sha256": "e"*64}), path)
    r = dict(session=day, manifest_sha256="e"*64, records=2, path=path,
             sha256=hashlib.sha256(path.read_bytes()).hexdigest(), bytes=path.stat().st_size)
    publish_partition(tmp_path, r, lambda: True, time.monotonic()+30)
    args = dict(start=day, end=day, guard=lambda: True, closing="09:16", columns=["instrument"],
                fields=["ltp"], underlying="NIFTY", kind="future")
    assert list(gateway.fetch(tmp_path, **args)) == [(day, [{"instrument": "NFO:1", "ltp": 12}])]
    shutil.rmtree(tmp_path / "remote")
    assert list(gateway.fetch(tmp_path, **args))[0][1][0]["ltp"] == 12
    assert not list(gateway.fetch(tmp_path, **dict(args, kind="option")))
