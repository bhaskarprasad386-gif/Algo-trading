from app.market_data.contracts import InstrumentKey, InstrumentType, OptionType
from app.market_data.normalizer import AngelOneTickNormalizer
from app.market_data.registry import InstrumentDescriptor


def _descriptor(kind: str) -> InstrumentDescriptor:
    index = kind == "index"
    exchange = "NSE" if index else "NFO"
    segment = exchange
    return InstrumentDescriptor(
        key=InstrumentKey(exchange, segment, "26000" if index else "12345"),
        symbol="NIFTY" if index else "NIFTY-26000-CE",
        instrument_type=kind,
        exchange=exchange,
        segment=segment,
        expiry=None if index else "2026-12-10",
        strike=None if index else 26000.0,
        option_type=None if index else OptionType.CALL,
        underlying="NIFTY",
    )


def _payload(sequence: int) -> dict:
    return {
        "sequence_number": sequence,
        "exchange_timestamp_ns": 1_800_000_000_000_000_000,
        "last_traded_price": 2_200_000,
        "open_interest": 100,
        "volume_trade_for_the_day": 1000,
    }


def test_index_sequence_bytes_are_never_treated_as_provider_sequence():
    record = AngelOneTickNormalizer().normalize(_descriptor("index"), _payload(987654))
    assert record.instrument_type == InstrumentType.INDEX
    assert record.provider_sequence_number is None


def test_option_provider_sequence_is_preserved_when_present():
    record = AngelOneTickNormalizer().normalize(_descriptor("option"), _payload(987654))
    assert record.instrument_type == InstrumentType.OPTION
    assert record.provider_sequence_number == 987654


def test_missing_or_zero_provider_sequence_remains_unavailable():
    normalizer = AngelOneTickNormalizer()
    descriptor = _descriptor("option")
    assert normalizer.normalize(descriptor, _payload(0)).provider_sequence_number is None
    assert normalizer.normalize(descriptor, {"exchange_timestamp_ns": 1_800_000_000_000_000_000}).provider_sequence_number is None
