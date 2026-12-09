"""Documented report shapes, using synthetic OHLC values, no real requests."""
from datetime import date
import pytest

from app.scanner import vptx_eod_fetch as eod
from tests.test_vptx_daily_context import REPORT, CONFIG, TRADING, PREVIOUS

SNAPSHOT = (
    b"Index Name,Index Date,Open Index Value,High Index Value,Low Index Value,Closing Index Value,Points Change,Volume\n"
    b"Nifty 50,08-12-2026,25000,25100,24900,25050,50,123\n"
    b"Nifty Bank,08-12-2026,58000,58200,57800,58100,100,456\n"
    b"Nifty IT,08-12-2026,34000,34100,33900,34050,50,789\n"
)


def test_daily_snapshot_normalizes_to_existing_contract():
    assert eod.parse_report(SNAPSHOT,PREVIOUS,TRADING)==eod.parse_report(REPORT,PREVIOUS,TRADING)


@pytest.mark.parametrize("bad",[
    SNAPSHOT.replace(b"08-12-2026",b"07-12-2026",1),
    SNAPSHOT.replace(b"25100",b"24800",1),
    SNAPSHOT.replace(b"Closing Index Value",b"Close",1),
    SNAPSHOT.replace(b"Points Change",b"Date",1),
    SNAPSHOT.replace(b"Points Change",b"Open Index Value",1),
    SNAPSHOT.replace(b"25050,50,123",b"25050,50,123,unexpected",1),
    SNAPSHOT+SNAPSHOT.splitlines(keepends=True)[1],
    SNAPSHOT.splitlines(keepends=True)[0]+SNAPSHOT.splitlines(keepends=True)[1],
    b"x"*(eod.MAX_REPORT+1),
])
def test_bad_daily_snapshot_fails_closed(bad):
    with pytest.raises(ValueError):
        eod.parse_report(bad,PREVIOUS,TRADING)


@pytest.mark.parametrize("token,expected",[
    ("{date}","2026-12-08"),
    ("{date_ddmmyyyy}","08122026"),
])
def test_explicit_previous_date_filename(token,expected):
    config={**CONFIG,"authorized_host":"licensed.example.net",
            "url_template":"https://licensed.example.net/report_"+token+".csv"}
    assert eod.authorized_url(config,PREVIOUS)=="https://licensed.example.net/report_"+expected+".csv"


@pytest.mark.parametrize("token",[
    "{date}{date_ddmmyyyy}","{date}{date}","{date_ddmmyyyy}{unknown}","{unknown}",
])
def test_ambiguous_date_templates_rejected(token):
    config={**CONFIG,"authorized_host":"licensed.example.net",
            "url_template":"https://licensed.example.net/"+token}
    with pytest.raises(ValueError):
        eod.authorized_url(config,PREVIOUS)


def test_detached_report_check_has_no_side_effects(tmp_path,monkeypatch):
    def forbidden(*args,**kwargs):
        pytest.fail("report verification must not fetch or publish")
    monkeypatch.setattr(eod,"build_opener",forbidden)
    monkeypatch.setattr(eod,"publish",forbidden)
    report=tmp_path/"licensed.csv"
    report.write_bytes(SNAPSHOT)
    before=report.read_bytes()
    result=eod.check_report(CONFIG,TRADING,report)
    assert result["status"]=="REPORT_VALID"
    assert result["symbols"]==["BANKNIFTY","NIFTY"]
    assert result["network_requests"]==0
    assert result["cache_written"] is result["provider_verified"] is False
    from hashlib import sha256
    assert result["report_sha256"]==sha256(before).hexdigest()
    assert report.read_bytes()==before
    assert list(tmp_path.iterdir())==[report]
    with pytest.raises(ValueError):
        eod.check_report({**CONFIG,"authorized":False},TRADING,report)
    with pytest.raises(ValueError):
        eod.check_report(CONFIG,date(2026,12,10),report)
    report.write_bytes(SNAPSHOT.replace(b"08-12-2026",b"07-12-2026"))
    with pytest.raises(ValueError):
        eod.check_report(CONFIG,TRADING,report)
