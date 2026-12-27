import json
import sys
import types
import pytest
from app.scanner.vptx_snapshot_qualification import qualify_verified_batches,qualify_snapshot,MINUTE

START=1797565500000000000
SPOT="NSE:NSE:99926000"
FUT="NFO:NFO:58875"
PIN="a"*64
KW=dict(session="2026-12-18",opening="09:15",closing="15:30",observation="09:20",
        underlying="NIFTY",spot_instrument=SPOT,future_instrument=FUT,partition_sha256=PIN)


def row(token,t,receipt=None,seq=1):
    receipt=t if receipt is None else receipt
    exchange,segment,code=token.split(":")
    k="index" if token==SPOT else "future"
    data=dict(exchange=exchange,segment=segment,token=code,underlying="NIFTY",instrument_type=k,
              symbol="NIFTY" if k=="index" else "NIFTYDEC",expiry="2026-12-29",
              timestamp_ns=t,exchange_timestamp_ns=t,journal_received_at_ns=receipt,
              received_at_wall_ns=receipt,ltp=25000,bid=24999,ask=25001,bid_qty=100,ask_qty=90,oi=1000,volume=2000)
    return dict(source="shared-index-runner",instrument=token,timeframe="tick",timestamp_ns=t,
                ingested_at_ns=receipt,sequence=seq,payload_json=json.dumps(data))


def fixture():
    return [row(token,START+i*MINUTE+j*1_000_000_000,seq=i*4+j)
            for token in (SPOT,FUT) for i in range(5) for j in (0,15,30,45)]


def run(rows,**kw):
    return qualify_verified_batches([("2026-12-18",rows)],**(KW|kw))


def test_complete_explicit_window_and_prefix_checks():
    a=run(fixture())
    assert a["status"]=="COMPLETE_MINUTE_COVERAGE"
    assert a["sealed_1m"]==5 and a["sealed_5m"]==1
    assert all(a["causal_checks"].values())
    assert not a["full_day_requested"] and not a["actionable"] and not a["backtest_executed"]


def test_partial_and_late_rows_not_counted_as_available():
    rows=[r for r in fixture() if r["instrument"]==SPOT]
    rows.append(row(FUT,START+4*MINUTE,START+5*MINUTE+1))
    a=run(rows)
    assert a["status"]=="PARTIAL_MINUTE_COVERAGE"
    assert a["coverage"][FUT]["event_minutes"]==1
    assert a["coverage"][FUT]["available_minutes"]==0
    assert a["coverage"][FUT]["late_rows"]==1
    assert all(a["causal_checks"].values())


def test_no_spot_does_not_claim_causal_pass():
    a=run([r for r in fixture() if r["instrument"]==FUT])
    assert a["qualification_reason"]=="NO_AVAILABLE_SPOT_ROWS" and a["causal_checks"]=={}


def test_fail_closed_bad_scope_and_row_cap():
    with pytest.raises(ValueError,match="pin"):run(fixture(),partition_sha256="")
    with pytest.raises(ValueError,match="row budget"):run(fixture(),max_rows_per_token=3)
    with pytest.raises(ValueError,match="source window"):run(fixture()+[row(SPOT,START+5*MINUTE)])
    with pytest.raises(ValueError,match="batch session"):
        qualify_verified_batches([("2026-12-17",fixture())],**KW)


def test_gateway_wrapper_pinned_bounded_and_explicit(monkeypatch,tmp_path):
    captured={}
    mod=types.ModuleType("app.historical_data.data_gateway")
    class Cache:
        def __init__(self,state,max_download_bytes):
            captured["budget"]=max_download_bytes
            self.requested_bytes=16;self.download_bytes=16;self.range_requests=1;self.hits=2
    def fetch(state,**kwargs):
        captured.update(kwargs)
        yield "2026-12-18",fixture()
    mod.BlockCache=Cache;mod.fetch=fetch
    monkeypatch.setitem(sys.modules,"app.historical_data.data_gateway",mod)
    result=qualify_snapshot(tmp_path,guard=lambda:True,max_download_bytes=1024,**KW)
    assert captured["pins"]=={"2026-12-18":PIN}
    assert captured["closing"]=="09:20" and captured["instruments"]==[SPOT,FUT]
    assert captured["budget"]==1024 and result["verified_range_transport"]["downloaded_bytes"]==16
    with pytest.raises(RuntimeError,match="guard"):qualify_snapshot(tmp_path,guard=lambda:False,max_download_bytes=0,**KW)


def test_transfer_failure_propagates_no_partial_report():
    def batches():
        yield "2026-12-18",fixture()
        raise RuntimeError("transfer allowance exceeded")
    with pytest.raises(RuntimeError,match="allowance"):
        qualify_verified_batches(batches(),**KW)


def test_cli_explicit_scope_partial_is_nonzero(monkeypatch,capsys):
    import app.scanner.vptx_snapshot_qualification as module
    guard_mod=types.ModuleType("app.backtesting.systemd_backup_guard")
    guard_mod.SystemdBackupIdleGuard=lambda units:lambda:True
    monkeypatch.setitem(sys.modules,"app.backtesting.systemd_backup_guard",guard_mod)
    monkeypatch.setattr(module,"qualify_snapshot",lambda **kw:{"status":"PARTIAL_MINUTE_COVERAGE","signal":None})
    cmd=["--state","/tmp/mock","--backup-unit","backup.service","--max-download-bytes","0"]
    for key in ("session","opening","closing","observation","underlying","spot_instrument","future_instrument","partition_sha256"):
        cmd.extend(["--"+key.replace("_","-"),KW[key]])
    assert module.main(cmd)==2
    assert json.loads(capsys.readouterr().out)["status"]=="PARTIAL_MINUTE_COVERAGE"
    def failed(**kw):raise RuntimeError("transfer failed")
    monkeypatch.setattr(module,"qualify_snapshot",failed)
    assert module.main(cmd)==1
    out=capsys.readouterr()
    assert out.out=="" and "RuntimeError" in out.err and "transfer failed" not in out.err
