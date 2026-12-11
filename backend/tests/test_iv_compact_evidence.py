from datetime import date,datetime
from pathlib import Path
from zoneinfo import ZoneInfo
from contextlib import closing
import gzip
import json
import runpy
import sqlite3

import pytest

MOD=runpy.run_path(str(Path(__file__).resolve().parents[1]/"scripts/export_iv_compact_evidence.py"))
DAY=date(2026,12,11)
STAMP=int(datetime(2026,12,11,10,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9


def fixture(tmp_path):
    path=tmp_path/"saved.sqlite"
    with closing(sqlite3.connect(path)) as c:
        c.executescript("""
        CREATE TABLE iv_early_entry_alert_events(id INTEGER PRIMARY KEY,underlying TEXT,
        expiry TEXT,strategy TEXT,strike REAL,direction TEXT,option_type TEXT,state TEXT,
        observed_at_ns INTEGER,spot REAL,iv_change_points REAL,volume_ratio REAL,
        delivery_status TEXT,metadata_json TEXT);
        CREATE TABLE iv_spot_observations(underlying TEXT,source_timestamp_ns INTEGER,
        received_at_ns INTEGER,price REAL,PRIMARY KEY(underlying,source_timestamp_ns));
        """)
        for i,state in enumerate(("INVALIDATED","EXPIRED","CONFLICT"),1):
            c.execute("INSERT INTO iv_early_entry_alert_events VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (i,"NIFTY","2026-12-15","IV_VOLUME_MOMENTUM",25900,"BULLISH","CE",
                 state,STAMP,25900,.4,3.0,"SENT",json.dumps({"secret":"not exported"})))
        for i in range(1,31):
            c.execute("INSERT INTO iv_spot_observations VALUES (?,?,?,?)",
                ("NIFTY",STAMP+i*10**9,STAMP+i*10**9,25899 if i==1 else 25900+i))
        c.commit()
    return path


def test_compact_export_preserves_saved_entry_outcomes_and_no_secrets(tmp_path):
    report=MOD["extract"](fixture(tmp_path),DAY)
    assert len(report["rows"])==2
    assert report["indices"]["NIFTY"]["complete_30_updates"]==2
    assert report["indices"]["NIFTY"]["first_adverse"]==2
    assert report["rows"][0]["outcome"]["horizons"]["1"]["signed_move_bps"]<0
    assert report["rows"][0]["features"]["iv_change_points"]==.4
    assert not report["training_ready"]
    root=tmp_path/"exports"
    summary=MOD["save"](report,root,min_free=0)
    raw=gzip.decompress(Path(summary["path"]).read_bytes())
    assert b"secret" not in raw and json.loads(raw)==report
    assert summary["compressed_bytes"]<summary["uncompressed_bytes"]
    with pytest.raises(FileExistsError):
        MOD["save"](report,root,min_free=0)


def test_empty_evidence_and_disk_reserve_fail_closed(tmp_path):
    path=fixture(tmp_path)
    with pytest.raises(ValueError,match="no saved entry"):
        MOD["extract"](path,date(2026,12,10))
    report=MOD["extract"](path,DAY)
    with pytest.raises(ValueError,match="disk reserve"):
        MOD["save"](report,tmp_path/"exports",min_free=10**20)
    assert not list((tmp_path/"exports").iterdir())


def test_concurrent_export_refuses_without_wait_or_second_write(tmp_path):
    report=MOD["extract"](fixture(tmp_path),DAY)
    root=tmp_path/"exports"
    with MOD["_exclusive_directory"](root):
        with pytest.raises(ValueError,match="another compact export"):
            MOD["save"](report,root,min_free=0)
    assert not list(root.iterdir())
    MOD["save"](report,root,min_free=0)


def test_untrusted_metadata_categorical_strings_are_not_exported(tmp_path):
    path=fixture(tmp_path)
    with closing(sqlite3.connect(path)) as c:
        c.execute("UPDATE iv_early_entry_alert_events SET metadata_json=? WHERE id=1",
            (json.dumps({"market_structure":{"regime":{"label":"arbitrary-secret"}},
                         "futures_positioning_shadow":{"status":"private-value"}}),))
        c.commit()
    report=MOD["extract"](path,DAY)
    assert report["rows"][0]["features"]["regime"] is None
    assert "futures_evidence_status" not in report["rows"][0]["features"]
    assert "arbitrary-secret" not in json.dumps(report)
    assert "private-value" not in json.dumps(report)


def test_closed_backup_sidecars_and_symlink_directory_refused(tmp_path):
    path=fixture(tmp_path)
    sidecar=Path(str(path)+"-wal")
    sidecar.touch()
    with pytest.raises(ValueError,match="sidecars"):
        MOD["extract"](path,DAY)
    sidecar.unlink()
    report=MOD["extract"](path,DAY)
    root=tmp_path/"real"
    root.mkdir(mode=0o700)
    link=tmp_path/"link"
    link.symlink_to(root,target_is_directory=True)
    with pytest.raises(OSError):
        MOD["save"](report,link,min_free=0)
    assert not list(root.iterdir())
