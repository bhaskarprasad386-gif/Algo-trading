import pytest
from app.historical_data.archive_registry import inventory


def test_inventory():
    db = "shared_index_observations_2026_12_17.sqlite3"
    root = "physical-snapshots-v2/"+db+"/"+("a"*32)+"/"
    files = [dict(Path=p, Size=100) for p in [
        root+db+".zst", "VPTX-OPT-16-123/options.csv.gz",
        "online-snapshots-v1/"+db+"/"+("e"*64)+"-abc.sqlite3.gz"]]
    x = inventory(files, "2026-12-16", "2026-12-17")
    assert x["missing"] == ["2026-12-16"]
    assert len(x["unassigned"]) == 1
    items = x["sessions"]["2026-12-17"]["objects"]
    assert len(items) == 2 and not items[1]["paired"]
    assert not any(i["verified"] for i in items)
    with pytest.raises(ValueError):
        inventory(files*2, "2026-12-16", "2026-12-17")


def test_recover_and_reject_corruption(tmp_path, monkeypatch):
    import hashlib
    import shutil
    import time
    from app.backtesting.drive_parquet import publish_partition, VerificationError
    from app.historical_data.recovery import restore

    if not shutil.which("rclone"):
        pytest.skip("local rclone required")
    alias = tmp_path / "alias"
    alias.write_text(f"[gdrive]\ntype = alias\nremote = {tmp_path}/remote\n")
    monkeypatch.setenv("RCLONE_CONFIG", str(alias))
    path = tmp_path / "file"
    path.write_bytes(b"test")
    args = dict(session="2026-12-17", manifest_sha256="e"*64,
                sha256=hashlib.sha256(b"test").hexdigest())
    r = publish_partition(tmp_path, dict(**args, path=path, records=1, bytes=4),
                          lambda: True, time.monotonic()+30)
    state = tmp_path / "recovered"
    state.mkdir()
    assert restore(state, **args, guard=lambda: True) == r
    next((tmp_path / "remote").rglob("*.parquet")).write_bytes(b"bad!")
    with pytest.raises(VerificationError):
        restore(state, **args, guard=lambda: True)
