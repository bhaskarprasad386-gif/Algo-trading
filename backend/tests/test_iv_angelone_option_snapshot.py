from datetime import datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.core.database import Base
from app.models.iv_option_observation import IVOptionObservation
from app.scanner.iv_skew_flip.angelone_option_snapshot import capture_angelone_option_snapshot


class FakeAngelOneClient:
    def option_greeks(self, underlying, expirydate):
        assert underlying == "NIFTY"
        assert expirydate == "17NOV2026"
        return {
            "status": True,
            "data": [
                {
                    "name": "NIFTY",
                    "expiry": "17NOV2026",
                    "strikePrice": "25000.000000",
                    "optionType": "CE",
                    "impliedVolatility": "14.250000",
                    "delta": "0.51",
                    "tradeVolume": "1000",
                }
            ],
        }

    def quote_many(self, exchange, instruments):
        assert exchange == "NFO"
        assert len(instruments) == 2
        return {
            "status": True,
            "data": {
                "fetched": [
                    {
                        "symbolToken": "ce-token",
                        "ltp": 125.5,
                        "opnInterest": 123456,
                        "tradeVolume": 1100,
                        "depth": {
                            "buy": [{"price": 125.0, "quantity": 10}],
                            "sell": [{"price": 126.0, "quantity": 20}],
                        },
                    }
                ],
                "unfetched": [],
            },
        }




def test_banknifty_monthly_snapshot_persists_only_banknifty_broker_greeks_and_full_quotes():
    class BankNiftyAngelOneClient:
        def option_greeks(self, underlying, expirydate):
            assert underlying == "BANKNIFTY"
            assert expirydate == "26NOV2026"
            return {"status": True, "data": [{
                "name": "BANKNIFTY",
                "expiry": "26NOV2026",
                "strikePrice": "58000.000000",
                "optionType": "CE",
                "impliedVolatility": "17.250000",
            }]}

        def quote_many(self, exchange, instruments):
            assert exchange == "NFO"
            assert len(instruments) == 22
            return {"status": True, "data": {"fetched": [{
                "symbolToken": "bank-ce-token",
                "ltp": 225.5,
                "opnInterest": 223456,
                "tradeVolume": 2100,
                "depth": {
                    "buy": [{"price": 225.0, "quantity": 12}],
                    "sell": [{"price": 226.0, "quantity": 22}],
                },
            }], "unfetched": instruments[1:]}}

    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(bind=engine, tables=[IVOptionObservation.__table__])
    Session = sessionmaker(bind=engine, autoflush=False)
    contracts = tuple(
        SimpleNamespace(
            token=f"bank-{strike}-{side.lower()}-token",
            strike=float(strike),
            option_type=side,
        )
        for strike in (57500, 57600, 57700, 57800, 57900, 58000, 58100, 58200, 58300, 58400, 58500)
        for side in ("CE", "PE")
    )
    contracts = tuple(
        SimpleNamespace(
            token="bank-ce-token" if item.strike == 58000 and item.option_type == "CE" else item.token,
            strike=item.strike,
            option_type=item.option_type,
        )
        for item in contracts
    )
    universe = SimpleNamespace(
        underlying="BANKNIFTY",
        expiry="2026-11-26",
        expiry_type="MONTHLY",
        option_exchange="NFO",
        contracts=contracts,
    )
    captured_ns = 1_795_000_000_000_000_010
    spot = SimpleNamespace(price=58025.0, timestamp_ns=captured_ns - 1_000_000_000)
    result = capture_angelone_option_snapshot(
        universe=universe,
        spot_snapshot=spot,
        client=BankNiftyAngelOneClient(),
        session_factory=Session,
        captured_at_ns=captured_ns,
    )

    assert result["underlying"] == "BANKNIFTY"
    assert result["expiry_type"] == "MONTHLY"
    assert result["expected_contracts"] == 22
    assert result["saved_contracts"] == 22
    assert result["iv_received_contracts"] == 1
    assert result["full_quote_received_contracts"] == 1
    with Session() as db:
        rows = db.query(IVOptionObservation).all()
        assert len(rows) == 22
        bank_ce = next(row for row in rows if row.token == "bank-ce-token")
        assert bank_ce.underlying == "BANKNIFTY"
        assert bank_ce.expiry == "2026-11-26"
        assert bank_ce.iv == 17.25
        assert bank_ce.iv_source == "ANGEL_ONE"
        assert bank_ce.ltp == 225.5
        assert bank_ce.oi == 223456
        assert bank_ce.volume == 2100
        assert bank_ce.bid == 225.0
        assert bank_ce.ask == 226.0
        assert all(row.underlying == "BANKNIFTY" for row in rows)
    engine.dispose()


def test_snapshot_persists_broker_iv_without_calculating_it():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(bind=engine, tables=[IVOptionObservation.__table__])
    Session = sessionmaker(bind=engine, autoflush=False)
    universe = SimpleNamespace(
        underlying="NIFTY",
        expiry="2026-11-17",
        expiry_type="WEEKLY",
        option_exchange="NFO",
        contracts=(
            SimpleNamespace(token="ce-token", strike=25000.0, option_type="CE"),
            SimpleNamespace(token="pe-token", strike=25000.0, option_type="PE"),
        ),
    )
    captured_ns = 1_795_000_000_000_000_000
    spot = SimpleNamespace(price=25010.0, timestamp_ns=captured_ns - 1_000_000_000)
    result = capture_angelone_option_snapshot(
        universe=universe,
        spot_snapshot=spot,
        client=FakeAngelOneClient(),
        session_factory=Session,
        captured_at_ns=captured_ns,
    )
    assert result["saved_contracts"] == 2
    assert result["iv_received_contracts"] == 1
    assert result["full_quote_received_contracts"] == 1
    with Session() as db:
        rows = db.query(IVOptionObservation).order_by(IVOptionObservation.option_type).all()
        ce, pe = rows
        assert ce.iv == 14.25  # Exactly the Angel One response; no local IV solver.
        assert ce.iv_source == "ANGEL_ONE"
        assert ce.observation_kind == "REST_SNAPSHOT"
        assert ce.ltp == 125.5
        assert ce.oi == 123456
        assert ce.volume == 1100
        assert ce.bid == 125.0
        assert ce.ask == 126.0
        assert pe.iv is None
        assert pe.ltp is None
        assert pe.oi is None
        assert ce.spot_price == 25010.0
        assert ce.spot_timestamp_ns == captured_ns - 1_000_000_000
        assert ce.source_timestamp_ns == captured_ns
    engine.dispose()


def test_snapshot_keeps_broker_iv_if_full_quote_request_fails():
    class GreeksOnlyClient:
        def option_greeks(self, underlying, expirydate):
            return {"status": True, "data": [{
                "expiry": "17NOV2026", "strikePrice": "25000", "optionType": "PE",
                "impliedVolatility": "18.75",
            }]}

        def quote_many(self, exchange, instruments):
            raise RuntimeError("FULL quote temporarily unavailable")

    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(bind=engine, tables=[IVOptionObservation.__table__])
    Session = sessionmaker(bind=engine, autoflush=False)
    universe = SimpleNamespace(
        underlying="NIFTY", expiry="2026-11-17", expiry_type="WEEKLY",
        option_exchange="NFO",
        contracts=(SimpleNamespace(token="pe-token", strike=25000.0, option_type="PE"),),
    )
    result = capture_angelone_option_snapshot(
        universe=universe, spot_snapshot=None, client=GreeksOnlyClient(),
        session_factory=Session, captured_at_ns=1_795_000_000_000_000_001,
    )
    assert "FULL quote temporarily unavailable" in result["quote_error"]
    with Session() as db:
        row = db.query(IVOptionObservation).one()
        assert row.iv == 18.75
        assert row.ltp is None
        assert row.oi is None
        assert row.spot_price is None
        assert row.spot_timestamp_ns == 0
    engine.dispose()


def test_snapshot_rejects_monthly_greeks_returned_for_weekly_expiry():
    class WrongExpiryClient:
        def option_greeks(self, underlying, expirydate):
            assert expirydate == "17NOV2026"
            return {"status": True, "data": [{
                "expiry": "26NOV2026", "strikePrice": "25000",
                "optionType": "CE", "impliedVolatility": "31.75",
            }]}

        def quote_many(self, exchange, instruments):
            return {"status": True, "data": {"fetched": [], "unfetched": instruments}}

    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(bind=engine, tables=[IVOptionObservation.__table__])
    Session = sessionmaker(bind=engine, autoflush=False)
    universe = SimpleNamespace(
        underlying="NIFTY", expiry="2026-11-17", expiry_type="WEEKLY",
        option_exchange="NFO",
        contracts=(SimpleNamespace(token="ce-token", strike=25000.0, option_type="CE"),),
    )
    result = capture_angelone_option_snapshot(
        universe=universe, spot_snapshot=None, client=WrongExpiryClient(),
        session_factory=Session, captured_at_ns=1_795_000_000_000_000_002,
    )
    assert result["saved_contracts"] == 1
    assert result["iv_received_contracts"] == 0
    with Session() as db:
        row = db.query(IVOptionObservation).one()
        assert row.iv is None
    engine.dispose()
