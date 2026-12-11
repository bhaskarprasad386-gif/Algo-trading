"""Transport contract verification with a fake authorized delivery response."""
from datetime import date, datetime
from urllib.error import HTTPError
from zoneinfo import ZoneInfo

import pytest

from app.scanner import vptx_eod_fetch as eod
from tests.test_vptx_daily_context import REPORT, CONFIG


def test_one_https_request_no_redirect_and_bounded_read(monkeypatch):
    requests=[]
    class Response:
        def __enter__(self):
            return self
        def __exit__(self,*args):
            pass
        def read(self,n):
            assert n==eod.MAX_REPORT+1
            return REPORT
    class Opener:
        def open(self,request,timeout):
            assert timeout==8
            requests.append(request)
            return Response()
    def builder(handler):
        assert isinstance(handler,eod.NoRedirect)
        assert handler.redirect_request(None,None,302,None,None,"https://other.example") is None
        return Opener()
    monkeypatch.setattr(eod,"build_opener",builder)
    config={**CONFIG,"authorized_host":"licensed.example.net",
            "url_template":"https://licensed.example.net/daily/{date}.csv"}
    assert eod.fetch(config,date(2026,12,8))==REPORT
    assert len(requests)==1
    assert requests[0].full_url=="https://licensed.example.net/daily/2026-12-08.csv"
    assert requests[0].get_method()=="GET"


@pytest.mark.parametrize("template",[
    "http://licensed.example.net/{date}.csv",
    "https://unapproved.example/{date}.csv",
    "https://user:secret@licensed.example.net/{date}.csv",
    "https://licensed.example.net:8443/{date}.csv",
    "https://licensed.example.net/no-date.csv",
])
def test_wrong_endpoint_never_opens(monkeypatch,template):
    def forbidden(*args):
        pytest.fail("endpoint validation must precede network access")
    monkeypatch.setattr(eod,"build_opener",forbidden)
    with pytest.raises(ValueError):
        eod.fetch({**CONFIG,"authorized_host":"licensed.example.net","url_template":template},date(2026,12,8))


def test_failed_delivery_preserves_prior_cache_and_no_retry(tmp_path):
    path=tmp_path/"daily.json"
    previous=eod.parse_report(REPORT,date(2026,12,8),date(2026,12,9))
    eod.publish(path,previous)
    original=path.read_bytes()
    attempts=[]
    def failed(*args):
        attempts.append(1)
        raise TimeoutError("simulated delivery timeout")
    config={**CONFIG,"sessions":{"2026-12-10":"2026-12-09"}}
    now=datetime(2026,12,10,8,30,tzinfo=ZoneInfo("Asia/Kolkata"))
    with pytest.raises(TimeoutError):
        eod.run(config,path,clock=lambda:now,download=failed)
    assert len(attempts)==1
    assert path.read_bytes()==original
    assert eod.load_cache(path,now.date()) is None


def test_placeholder_host_never_opens(monkeypatch):
    def forbidden(*args):
        pytest.fail("placeholder must not contact network")
    monkeypatch.setattr(eod,"build_opener",forbidden)
    with pytest.raises(ValueError,match="placeholder"):
        eod.fetch({**CONFIG,"authorized_host":"provider.example",
                   "url_template":"https://provider.example/{date}.csv"},date(2026,12,8))
