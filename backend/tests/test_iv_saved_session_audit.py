from datetime import date, datetime
from pathlib import Path
import sqlite3
from zoneinfo import ZoneInfo

import pytest

from scripts.audit_iv_saved_session import audit_saved_session, NS

DAY=date(2026,12,11)
START=int(datetime(2026,12,11,9,15,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*NS


def fixture(tmp_path):
    db=tmp_path/"copy.sqlite"
    with sqlite3.connect(db) as con:
        con.executescript("""
        CREATE TABLE iv_option_observations (underlying TEXT,expiry TEXT,token TEXT,
          source_timestamp_ns INTEGER,sampled_at_ns INTEGER,observation_kind TEXT,
          iv_source TEXT,iv REAL,iv_timestamp_ns INTEGER,oi INTEGER,oi_timestamp_ns INTEGER);
        CREATE TABLE iv_spot_observations (underlying TEXT,source_timestamp_ns INTEGER,
          received_at_ns INTEGER,price REAL,PRIMARY KEY(underlying,source_timestamp_ns));
        CREATE TABLE iv_early_entry_alert_events (id INTEGER,underlying TEXT,expiry TEXT,
          strategy TEXT,strike REAL,direction TEXT,option_type TEXT,state TEXT,
          observed_at_ns INTEGER,spot REAL,delivery_status TEXT,reason TEXT);
        """)
        for token,kind,source,iv,oi in [("a","WS_QUOTE","ANGEL_ONE",15.0,100),
                ("b","REST_CAPTURE","ANGEL_ONE",15.0,None),
                ("c","WS_QUOTE","LOCAL_MODEL",15.0,100),
                ("d","WS_QUOTE","ANGEL_ONE",15.0,None)]:
            con.execute("INSERT INTO iv_option_observations VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                ("BANKNIFTY","2026-12-29",token,START,START,kind,source,iv,START,oi,START if oi else None))
        for i in range(31):
            con.execute("INSERT INTO iv_spot_observations VALUES (?,?,?,?)",
                ("NIFTY",START+i*NS,START+i*NS,25900+i))
        for i,stamp in enumerate((START,START+375*60*NS+600*NS)):
            con.execute("INSERT INTO iv_early_entry_alert_events VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (i+1,"NIFTY","2026-12-15","IV_VOLUME_MOMENTUM",25900,"BULLISH",
                 "CE","EARLY_ENTRY",stamp,25900,"SENT","fixture"))
    return db


def test_saved_coverage_and_after_close_alerts_without_claiming_frame_parity(tmp_path):
    db=fixture(tmp_path)
    before=db.read_bytes()
    report=audit_saved_session(db,DAY)
    assert db.read_bytes()==before
    assert report["exact_frame_parity"] is False
    bank=report["indices"]["BANKNIFTY"]
    assert bank["saved_alert_count"]==0
    assert bank["option_coverage"]["exchange_rows"]==3
    assert bank["option_coverage"]["native_iv_rows"]==2
    assert bank["option_coverage"]["native_iv_and_oi_rows"]==1
    nifty=report["indices"]["NIFTY"]
    assert nifty["saved_alert_count"]==2 and nifty["outside_regular_session_count"]==1
    assert nifty["alerts"][0]["outcome"]["horizons"]["30"]["move_points"]==30
    assert nifty["alerts"][1]["outcome"]["quality"]=="OUTSIDE_REGULAR_SESSION"


def test_missing_database_and_schema_fail_explicitly(tmp_path):
    with pytest.raises(FileNotFoundError):
        audit_saved_session(tmp_path/"absent.sqlite",DAY)
    db=tmp_path/"empty.sqlite"
    sqlite3.connect(db).close()
    with pytest.raises(ValueError,match="missing IV evidence tables"):
        audit_saved_session(db,DAY)
