from datetime import date,datetime
from zoneinfo import ZoneInfo
import sqlite3

import pytest

from scripts.audit_iv_history_inventory import audit_inventory,NS

DAY=date(2026,12,11)
START=int(datetime(2026,12,11,9,15,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*NS


def fixture(tmp_path):
    path=tmp_path/"closed.sqlite"
    with sqlite3.connect(path) as con:
        con.executescript("""
        CREATE TABLE iv_option_observations (underlying TEXT,expiry TEXT,token TEXT,
          strike REAL,option_type TEXT,source_timestamp_ns INTEGER,sampled_at_ns INTEGER,
          observation_kind TEXT,iv_source TEXT,iv REAL,iv_timestamp_ns INTEGER,
          oi INTEGER,oi_timestamp_ns INTEGER,volume INTEGER,spot_price REAL,spot_timestamp_ns INTEGER);
        CREATE TABLE iv_spot_observations (underlying TEXT,source_timestamp_ns INTEGER,
          received_at_ns INTEGER,price REAL,PRIMARY KEY(underlying,source_timestamp_ns));
        CREATE TABLE iv_early_entry_alert_events (underlying TEXT,observed_at_ns INTEGER,
          state TEXT,direction TEXT,delivery_status TEXT);
        """)
        for i,kind,source,oi,vol in [(1,"WS_QUOTE","ANGEL_ONE",100,1000),
              (2,"REST_CAPTURE","ANGEL_ONE",100,1000),(3,None,"ANGEL_ONE",100,1000),
              (4,"WS_QUOTE","LOCAL_MODEL",100,1000),(5,"WS_QUOTE","ANGEL_ONE",None,1000),
              (6,"WS_QUOTE","ANGEL_ONE",100,None)]:
            con.execute("INSERT INTO iv_option_observations VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                ("NIFTY","2026-12-15",str(i),25900,"CE",START,START,kind,source,15,START,
                 oi,START if oi is not None else None,vol,25900,START))
        con.execute("INSERT INTO iv_spot_observations VALUES (?,?,?,?)",("NIFTY",START,START,25900))
        con.execute("INSERT INTO iv_spot_observations VALUES (?,?,?,?)",("BANKNIFTY",START,START,64600))
        con.execute("INSERT INTO iv_early_entry_alert_events VALUES (?,?,?,?,?)",
                    ("NIFTY",START,"EARLY_ENTRY","BULLISH","SENT"))
        con.execute("INSERT INTO iv_early_entry_alert_events VALUES (?,?,?,?,?)",
                    ("NIFTY",START-NS,"EARLY_ENTRY","BULLISH","SENT"))
    return path


def test_inventory_explicit_provenance_separate_indices_and_missing_days(tmp_path):
    path=fixture(tmp_path)
    before=path.read_bytes()
    report=audit_inventory(path,DAY,date(2026,12,12))
    assert path.read_bytes()==before
    assert not report["training_ready"] and not report["calendar_verified"]
    assert not report["exact_evaluator_frame_parity"]
    nifty=report["daily"][0]["indices"]["NIFTY"]
    assert nifty["option"]["saved_rows"]==6
    assert nifty["option"]["explicit_ws_rows"]==4
    assert nifty["option"]["legacy_unknown_rows"]==1
    assert nifty["option"]["rest_capture_rows"]==1
    assert nifty["option"]["native_iv_rows"]==3
    assert nifty["option"]["valid_oi_rows"]==3
    assert nifty["option"]["native_iv_oi_volume_rows"]==1
    assert nifty["option"]["by_expiry"][0]["ce_strikes"]==1
    assert nifty["alerts"]["regular_entry_rows"]==1
    assert nifty["alerts"]["outside_regular_rows"]==1
    assert report["indices"]["NIFTY"]["days_with_spot_and_joint_option_evidence"]==1
    assert report["daily"][0]["indices"]["BANKNIFTY"]["state"]=="PARTIAL_SAVED_EVIDENCE"
    assert report["daily"][1]["indices"]["NIFTY"]["state"]=="NO_SAVED_EVIDENCE"


def test_inventory_rejects_sidecar_missing_schema_and_excess_range(tmp_path):
    path=fixture(tmp_path)
    with pytest.raises(ValueError,match="calendar range"):
        audit_inventory(path,DAY,date(2028,1,31))
    sidecar=tmp_path/"closed.sqlite-wal"
    sidecar.touch()
    with pytest.raises(ValueError,match="sidecars"):
        audit_inventory(path,DAY,DAY)
    sidecar.unlink()
    empty=tmp_path/"empty.sqlite"
    sqlite3.connect(empty).close()
    with pytest.raises(ValueError,match="missing IV evidence table"):
        audit_inventory(empty,DAY,DAY)
