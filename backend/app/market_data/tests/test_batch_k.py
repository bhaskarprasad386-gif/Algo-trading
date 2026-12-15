from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.ingestion import BoundedMarketDataIngestor
from app.market_data.normalizer import AngelOneTickNormalizer
from app.market_data.registry import InstrumentDescriptor
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal


def descriptor(token="101", exchange="NSE", segment="EQ", instrument_type="equity"):
    key = InstrumentKey(exchange, segment, token)
    return InstrumentDescriptor(
        key=key,
        symbol="ABC",
        instrument_type=instrument_type,
        exchange=exchange,
        segment=segment,
        lot_size=1,
        tick_size=0.05,
    )


def test_angel_one_payload_normalizes_price_units_and_metadata():
    record = AngelOneTickNormalizer().normalize(
        descriptor(),
        {
            "token": "101",
            "exchange_timestamp": 1720000000123,
            "last_traded_price": 12345,
            "open_price_of_the_day": 12000,
            "high_price_of_the_day": 12500,
            "low_price_of_the_day": 11900,
            "closed_price": 12100,
            "volume_trade_for_the_day": 77,
            "open_interest": 88,
            "best_buy_data": [{"price": 12340, "quantity": 10}],
            "best_sell_data": [{"price": 12350, "quantity": 12}],
        },
    )
    assert isinstance(record, MarketDataRecord)
    assert record.instrument_type is InstrumentType.EQUITY
    assert record.timestamp_ns == 1720000000123 * 1_000_000
    assert record.exchange_timestamp_ns == 1720000000123 * 1_000_000
    assert record.ltp == 123.45
    assert record.bid == 123.40
    assert record.ask == 123.50
    assert record.bid_qty == 10.0
    assert record.ask_qty == 12.0
    assert record.volume == 77
    assert record.oi == 88
    assert record.payload["token"] == "101"
    assert isinstance(record.received_at_wall_ns, int)
    assert record.received_at_wall_ns > 0


def test_normalized_callback_uses_exact_exchange_group():
    from app.market_data.common_websocket import CommonWebSocketManager, SocketGroup

    class FakeSocket:
        instances = []
        def __init__(self):
            self.connect_calls = []
            self.closed = False
            FakeSocket.instances.append(self)
        def connect(self, **kwargs):
            self.connect_calls.append(kwargs)
        def subscribe(self, tokens, mode=None):
            pass
        def subscribe_groups(self, groups, mode=None):
            pass
        def unsubscribe_groups(self, groups):
            pass
        def close(self):
            self.closed = True

    registry = __import__("app.market_data.registry", fromlist=["InstrumentRegistry"]).InstrumentRegistry()
    nse = descriptor("101", "NSE", "EQ")
    nfo = descriptor("101", "NFO", "DERIVATIVES", "future")
    registry.register_many([nse, nfo])
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    seen = []
    manager.register_normalized_callback("nse", lambda record: seen.append(record))
    manager.register_normalized_callback("nfo", lambda record: seen.append(record))
    manager.subscribe("nse", [nse.key])
    manager.subscribe("nfo", [nfo.key])

    manager._on_data(SocketGroup(1, 0), {"token": "101", "exchange_type": 1, "last_traded_price": 10000})
    assert len(seen) == 1
    assert seen[0].instrument.exchange == "NSE"
    assert seen[0].ltp == 100.0
    assert isinstance(seen[0].received_at_monotonic_ns, int)
    assert seen[0].received_at_monotonic_ns > 0
    assert isinstance(seen[0].received_at_wall_ns, int)
    assert seen[0].received_at_wall_ns > 0
    assert seen[0].provider_session_id is not None
    assert ":1:0:" in seen[0].provider_session_id
    manager.close()


class FakeCatalog:
    def __init__(self):
        self.batches = []
    def ingest_if_absent_batch(self, records, *, ingested_at_ns=0):
        batch = list(records)
        self.batches.append(batch)
        return len(batch)


def test_bounded_ingestor_batches_and_flushes_without_unbounded_memory():
    catalog = FakeCatalog()
    ingestor = BoundedMarketDataIngestor(
        catalog, max_queue=2, batch_size=2, flush_seconds=0.05
    )
    for token in ("1", "2", "3"):
        ingestor.submit(
            MarketDataRecord(
                instrument=InstrumentKey("NSE", "EQ", token),
                symbol=f"S{token}",
                instrument_type=InstrumentType.EQUITY,
                timestamp_ns=int(token),
                ltp=100.0,
            )
        )
    ingestor.close(timeout=2)
    assert sum(len(batch) for batch in catalog.batches) == 3
    assert all(r.source == "angelone-live-1s" for batch in catalog.batches for r in batch)
    assert ingestor.snapshot()["queue_capacity"] == 2


def test_non_finite_depth_does_not_drop_other_valid_market_fields():
    record = AngelOneTickNormalizer().normalize(
        descriptor(),
        {
            "token": "101",
            "last_traded_price": 12345,
            "volume_trade_for_the_day": 77,
            "open_interest": 88,
            "best_buy_data": [{"price": float("nan"), "quantity": float("inf")}],
            "best_sell_data": [{"price": "not-a-price", "quantity": -1}],
        },
    )
    assert record.ltp == 123.45
    assert record.bid is None
    assert record.ask is None
    assert record.bid_qty is None
    assert record.ask_qty is None
    assert record.volume == 77
    assert record.oi == 88


def test_crossed_depth_does_not_discard_valid_ltp_and_oi():
    record = AngelOneTickNormalizer().normalize(
        descriptor(),
        {
            "token": "101",
            "last_traded_price": 12345,
            "open_interest": 88,
            "best_buy_data": [{"price": 12400, "quantity": 10}],
            "best_sell_data": [{"price": 12300, "quantity": 12}],
        },
    )
    assert record.ltp == 123.45
    assert record.bid is None
    assert record.ask is None
    assert record.oi == 88


def test_price_scale_rejects_non_finite_values():
    for value in (float("nan"), float("inf"), 0, -1):
        try:
            AngelOneTickNormalizer(price_scale=value)
        except ValueError as exc:
            assert "finite and positive" in str(exc)
        else:
            raise AssertionError(f"invalid price scale accepted: {value}")


def test_depth_skips_empty_levels_and_uses_first_valid_price():
    record = AngelOneTickNormalizer().normalize(
        descriptor(),
        {
            "token": "101",
            "last_traded_price": 12345,
            "best_5_buy_data": [
                {"flag": 0, "no of orders": 0, "price": 0, "quantity": 0},
                {"flag": 1, "no of orders": 2, "price": 10100, "quantity": 7},
            ],
            "best_5_sell_data": [
                {"flag": 0, "no of orders": 0, "price": 0, "quantity": 0},
                {"flag": 1, "no of orders": 3, "price": 10150, "quantity": 9},
            ],
        },
    )
    assert record.bid == 101.0
    assert record.ask == 101.5
    assert record.bid_qty == 7.0
    assert record.ask_qty == 9.0


def test_depth_keeps_quote_missing_when_every_level_is_empty():
    record = AngelOneTickNormalizer().normalize(
        descriptor(),
        {
            "token": "101",
            "last_traded_price": 12345,
            "best_5_buy_data": [{"price": 0, "quantity": 0}, {"price": None, "quantity": 0}],
            "best_5_sell_data": [{"price": 0, "quantity": 0}],
        },
    )
    assert record.ltp == 123.45
    assert record.bid is None
    assert record.ask is None




def test_normalizer_converts_epoch_seconds_without_marking_them_stale():
    seconds = 1_780_000_000
    record = AngelOneTickNormalizer().normalize(
        descriptor(),
        {"token": "101", "timestamp": seconds, "last_traded_price": 12345},
    )
    assert record.timestamp_ns == seconds * 1_000_000_000


def test_normalizer_converts_epoch_microseconds_and_preserves_explicit_nanoseconds():
    micros = 1_780_000_000_123_456
    micro_record = AngelOneTickNormalizer().normalize(
        descriptor(),
        {"token": "101", "feed_time": micros, "last_traded_price": 12345},
    )
    explicit_ns = 1_780_000_000_123_456_789
    ns_record = AngelOneTickNormalizer().normalize(
        descriptor(),
        {"token": "101", "timestamp_ns": explicit_ns, "last_traded_price": 12345},
    )
    assert micro_record.timestamp_ns == micros * 1_000
    assert ns_record.timestamp_ns == explicit_ns

def test_provider_normalizers_keep_source_and_local_receive_clocks_separate():
    from app.market_data.shoonya_normalizer import ShoonyaTickNormalizer

    angel = AngelOneTickNormalizer().normalize(
        descriptor(), {"token": "101", "last_traded_price": 12345}
    )
    shoonya = ShoonyaTickNormalizer().normalize(
        descriptor(), {"tk": "101", "e": "NSE", "lp": "123.45"}
    )

    # Angel's compatibility timestamp may fall back to wall clock; Shoonya
    # leaves an absent exchange timestamp at zero. Both carry a distinct
    # monotonic receipt clock for local freshness and latency calculations.
    assert angel.timestamp_ns > 0
    assert shoonya.timestamp_ns == 0
    assert angel.exchange_timestamp_ns is None
    assert shoonya.exchange_timestamp_ns is None
    assert isinstance(angel.received_at_monotonic_ns, int)
    assert isinstance(shoonya.received_at_monotonic_ns, int)
    assert angel.received_at_monotonic_ns > 0
    assert shoonya.received_at_monotonic_ns > 0
    assert angel.received_at_monotonic_ns <= __import__("time").monotonic_ns()
    assert shoonya.received_at_monotonic_ns <= __import__("time").monotonic_ns()


def test_market_data_record_rejects_invalid_monotonic_receive_timestamp():
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
    import pytest

    for value in (True, -1, 1.5, "123"):
        with pytest.raises(ValueError, match="received_at_monotonic_ns"):
            MarketDataRecord(
                instrument=InstrumentKey("NSE", "EQ", "101"),
                symbol="ABC",
                instrument_type=InstrumentType.EQUITY,
                timestamp_ns=1,
                received_at_monotonic_ns=value,
            )
def test_provider_exchange_timestamps_are_preserved_without_wall_clock_fallback():
    from app.market_data.shoonya_normalizer import ShoonyaTickNormalizer

    angel_ms = 1_780_000_000_123
    angel = AngelOneTickNormalizer().normalize(
        descriptor(), {"token": "101", "exchange_timestamp": angel_ms}
    )
    shoonya_seconds = 1_780_000_000
    shoonya = ShoonyaTickNormalizer().normalize(
        descriptor(), {"tk": "101", "e": "NSE", "ft": str(shoonya_seconds)}
    )

    assert angel.exchange_timestamp_ns == angel_ms * 1_000_000
    assert shoonya.exchange_timestamp_ns == shoonya_seconds * 1_000_000_000
    assert angel.received_at_monotonic_ns is not None
    assert shoonya.received_at_monotonic_ns is not None


def test_market_data_record_rejects_invalid_wall_receive_timestamp():
    import pytest

    for value in (True, 0, -1, 1.5, "123"):
        with pytest.raises(ValueError, match="received_at_wall_ns"):
            MarketDataRecord(
                instrument=InstrumentKey("NSE", "EQ", "101"),
                symbol="ABC",
                instrument_type=InstrumentType.EQUITY,
                timestamp_ns=1,
                received_at_wall_ns=value,
            )


def test_market_data_record_rejects_invalid_exchange_timestamp():
    import pytest
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord

    for value in (True, -1, 1.5, "123"):
        with pytest.raises(ValueError, match="exchange_timestamp_ns"):
            MarketDataRecord(
                instrument=InstrumentKey("NSE", "EQ", "101"),
                symbol="ABC",
                instrument_type=InstrumentType.EQUITY,
                timestamp_ns=1,
                exchange_timestamp_ns=value,
            )



def test_angel_normalizer_preserves_positive_provider_sequence_number():
    record = AngelOneTickNormalizer().normalize(
        descriptor("202", "NFO", "DERIVATIVES", "future"),
        {
            "token": "202",
            "exchange_timestamp": 1_780_000_000_123,
            "sequence_number": 987654321,
            "last_traded_price": 12345,
        },
    )
    assert record.provider_sequence_number == 987654321
    assert record.as_dict()["provider_sequence_number"] == 987654321


def test_angel_normalizer_does_not_invent_provider_sequence_for_index_or_zero():
    index = InstrumentDescriptor(
        key=InstrumentKey("NSE", "INDICES", "999"),
        symbol="NIFTY",
        instrument_type="index",
        exchange="NSE",
        segment="INDICES",
        lot_size=1,
        tick_size=0.05,
    )
    index_record = AngelOneTickNormalizer().normalize(
        index,
        {"token": "999", "sequence_number": 0, "last_traded_price": 2500000},
    )
    derivative_record = AngelOneTickNormalizer().normalize(
        descriptor("203", "NFO", "DERIVATIVES", "future"),
        {"token": "203", "sequence_number": 0, "last_traded_price": 12345},
    )
    assert index_record.provider_sequence_number is None
    assert derivative_record.provider_sequence_number is None


def test_journal_admit_is_atomic_and_deduplicates_provider_sequence_by_session(tmp_path):
    journal = SharedIndexObservationJournal(str(tmp_path / "observations.sqlite"))
    base = MarketDataRecord(
        instrument=InstrumentKey("NFO", "DERIVATIVES", "101"),
        symbol="ABC",
        instrument_type=InstrumentType.EQUITY,
        timestamp_ns=1_730_000_000_000_000_000,
        ltp=100.0,
        provider_session_id="proc:1:0:1",
        provider_sequence_number=42,
    )
    assert journal.admit(base) is True
    assert journal.admit(base) is False
    reconnect = __import__("dataclasses").replace(
        base, provider_session_id="proc:1:0:2"
    )
    assert journal.admit(reconnect) is True
    events = journal.replay(instrument="NFO:DERIVATIVES:101")
    assert len(events) == 2
    assert [event.payload["provider_session_id"] for event in events] == [
        "proc:1:0:1", "proc:1:0:2"
    ]
    journal.close()


def test_journal_admit_keeps_session_tagged_sequence_less_index_ticks_distinct(tmp_path):
    journal = SharedIndexObservationJournal(str(tmp_path / "index-observations.sqlite"))
    # CommonWebSocketManager adds a socket session to every normalized record,
    # while Angel One index packets legitimately have no provider sequence.
    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "INDICES", "999"),
        symbol="NIFTY",
        instrument_type=InstrumentType.INDEX,
        timestamp_ns=1_730_000_000_000_000_000,
        ltp=25000.0,
        provider_session_id="angel-process:spot:0:1",
        provider_sequence_number=None,
    )
    assert journal.admit(record) is True
    # Repeated source timestamps are distinct callbacks without provider
    # sequence identity and must use the local receive identity fallback.
    assert journal.admit(record) is True
    events = journal.replay(instrument="NSE:INDICES:999")
    assert len(events) == 2
    assert [event.payload["provider_session_id"] for event in events] == [
        "angel-process:spot:0:1", "angel-process:spot:0:1"
    ]
    assert all(event.payload["provider_sequence_number"] is None for event in events)
    journal.close()


def test_shared_index_state_rejects_before_publication_when_durable_admission_rejects():
    from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState

    published = []
    observed = []
    state = SharedIndexMarketDataState(
        publish=lambda record: published.append(record),
        observe=lambda record: observed.append(record),
        admit=lambda record: False,
    )
    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "INDEX", "999"),
        symbol="NIFTY",
        instrument_type=InstrumentType.INDEX,
        timestamp_ns=1_730_000_000_000_000_000,
        ltp=25000.0,
    )
    assert state.on_record(record) is False
    assert published == []
    assert observed == []
    assert state.latest_records_for_instruments("index", ["NIFTY"]) == ()
    assert state.snapshot()["accepted_ticks"] == 0
    assert state.snapshot()["durable_admission_rejected"] == 1


def test_shared_index_state_fails_closed_when_durable_admission_raises():
    from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState

    published = []
    def fail_admission(_record):
        raise OSError("journal unavailable")

    state = SharedIndexMarketDataState(
        publish=lambda record: published.append(record),
        admit=fail_admission,
    )
    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "INDEX", "999"),
        symbol="NIFTY",
        instrument_type=InstrumentType.INDEX,
        timestamp_ns=1_730_000_000_000_000_000,
        ltp=25000.0,
    )
    assert state.on_record(record) is False
    assert published == []
    snapshot = state.snapshot()
    assert snapshot["accepted_ticks"] == 0
    assert snapshot["durable_admission_errors"] == 1


def test_shared_index_state_keeps_delayed_valid_ticks_eligible_after_durable_admission():
    from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState

    admitted = []
    observed = []
    state = SharedIndexMarketDataState(
        observe=lambda record: observed.append(record),
        admit=lambda record: admitted.append(record) or True,
    )
    instrument = InstrumentKey("NFO", "DERIVATIVES", "101")
    latest = MarketDataRecord(
        instrument=instrument, symbol="ABC", instrument_type=InstrumentType.EQUITY,
        timestamp_ns=1_730_000_000_000_000_100, ltp=101.0,
    )
    delayed = MarketDataRecord(
        instrument=instrument, symbol="ABC", instrument_type=InstrumentType.EQUITY,
        timestamp_ns=1_730_000_000_000_000_000, ltp=100.0,
    )
    assert state.on_record(latest) is True
    assert state.on_record(delayed) is True
    # A duplicate delayed timestamp must be rejected before another durable write.
    assert state.on_record(delayed) is False
    assert admitted == [latest, delayed]
    assert observed == [latest, delayed]
    assert state.snapshot()["out_of_order_ticks_dropped"] == 1
    assert state.latest_records_for_tokens(["101"], exchange="NFO", segment="DERIVATIVES")[0]["ltp"] == 101.0
    assert state.snapshot()["delayed_ticks_processed"] == 1


def test_journal_admit_concurrent_duplicate_provider_callbacks_commit_once(tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    journal = SharedIndexObservationJournal(str(tmp_path / "concurrent-observations.sqlite"))
    record = MarketDataRecord(
        instrument=InstrumentKey("NFO", "DERIVATIVES", "101"),
        symbol="ABC",
        instrument_type=InstrumentType.EQUITY,
        timestamp_ns=1_730_000_000_000_000_000,
        ltp=100.0,
        provider_session_id="proc:1:0:1",
        provider_sequence_number=777,
    )
    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = list(pool.map(lambda _index: journal.admit(record), range(32)))
    assert sum(outcomes) == 1
    assert len(journal.replay(instrument="NFO:DERIVATIVES:101")) == 1
    journal.close()



def test_shared_index_durable_admission_does_not_hold_state_lock_or_publish_early():
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState

    admission_entered = Event()
    release_admission = Event()
    published = []
    observed = []

    def admit(record):
        admission_entered.set()
        assert release_admission.wait(timeout=2)
        return True

    state = SharedIndexMarketDataState(
        publish=lambda record: published.append(record),
        observe=lambda record: observed.append(record),
        admit=admit,
    )
    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "INDEX", "999"),
        symbol="NIFTY",
        instrument_type=InstrumentType.INDEX,
        underlying="NIFTY",
        timestamp_ns=1_730_000_000_000_000_000,
        ltp=25000.0,
    )

    with ThreadPoolExecutor(max_workers=2) as pool:
        callback = pool.submit(state.on_record, record)
        assert admission_entered.wait(timeout=2)
        # A blocked durable write must not hold the state lock or stall readers.
        snapshot = pool.submit(state.snapshot)
        assert snapshot.result(timeout=1)["instrument_count"] == 0
        assert published == []
        assert observed == []
        release_admission.set()
        assert callback.result(timeout=2) is True

    assert published == [record]
    assert observed == [record]
    assert state.latest_records_for_instruments("index", ["NIFTY"])[0]["ltp"] == 25000.0



def test_shared_index_rotation_during_durable_admission_cannot_resurrect_retired_instrument():
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from app.market_data.contracts import OptionType
    from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState

    admission_entered = Event()
    release_admission = Event()
    admitted = []
    published = []
    observed = []

    def admit(record):
        admitted.append(record)
        admission_entered.set()
        assert release_admission.wait(timeout=2)
        return True

    state = SharedIndexMarketDataState(
        publish=lambda record: published.append(record),
        observe=lambda record: observed.append(record),
        admit=admit,
    )
    record = MarketDataRecord(
        instrument=InstrumentKey("NFO", "DERIVATIVES", "101"),
        symbol="NIFTY26DEC25000CE",
        instrument_type=InstrumentType.OPTION,
        strike=25000.0,
        option_type=OptionType.CALL,
        timestamp_ns=1_730_000_000_000_000_000,
        ltp=100.0,
    )
    # Establish the old universe before the callback starts its durable write.
    state.retain_instruments([record.instrument])

    with ThreadPoolExecutor(max_workers=1) as pool:
        callback = pool.submit(state.on_record, record)
        assert admission_entered.wait(timeout=2)
        # A completed rotation retires this contract while SQLite admission waits.
        state.retain_instruments([])
        release_admission.set()
        assert callback.result(timeout=2) is False

    assert admitted == [record]
    assert published == []
    assert observed == []
    assert state.latest_records_for_tokens(["101"], exchange="NFO", segment="DERIVATIVES") == ()
    assert state.snapshot()["instrument_count"] == 0
    assert state.snapshot()["accepted_ticks"] == 0
    assert state.snapshot()["retired_contract_ticks_dropped"] == 1



def test_journal_replay_page_cursor_survives_restart_for_same_source_timestamp(tmp_path):
    from dataclasses import replace

    db_path = str(tmp_path / "restart-replay.sqlite")
    journal = SharedIndexObservationJournal(db_path)
    base = MarketDataRecord(
        instrument=InstrumentKey("NFO", "DERIVATIVES", "101"),
        symbol="ABC",
        instrument_type=InstrumentType.EQUITY,
        timestamp_ns=1_730_000_000_000_000_000,
        ltp=100.0,
        provider_session_id="proc:1:0:1",
        provider_sequence_number=1,
    )
    for provider_sequence in (1, 2, 3):
        assert journal.admit(replace(base, provider_sequence_number=provider_sequence)) is True

    first_page = journal.replay_page(instrument="NFO:DERIVATIVES:101", limit=1)
    assert [event.payload["provider_sequence_number"] for event in first_page["events"]] == [1]
    cursor = first_page["next_cursor"]
    journal.close()

    # A new process-local journal instance must continue from the persisted
    # composite cursor, not depend on its reset in-memory sequence counter.
    restarted = SharedIndexObservationJournal(db_path)
    second_page = restarted.replay_page(
        instrument="NFO:DERIVATIVES:101",
        after_timestamp_ns=cursor["timestamp_ns"],
        after_sequence=cursor["sequence"],
        limit=2,
    )
    assert [event.payload["provider_sequence_number"] for event in second_page["events"]] == [2, 3]
    assert second_page["next_cursor"]["timestamp_ns"] == cursor["timestamp_ns"]
    assert second_page["next_cursor"]["sequence"] > cursor["sequence"]
    restarted.close()



def test_journal_arrival_replay_finds_late_ticks_and_continues_after_restart(tmp_path):
    from dataclasses import replace

    db_path = str(tmp_path / "arrival-replay.sqlite")
    journal = SharedIndexObservationJournal(db_path)
    base = MarketDataRecord(
        instrument=InstrumentKey("NFO", "DERIVATIVES", "101"),
        symbol="ABC",
        instrument_type=InstrumentType.EQUITY,
        timestamp_ns=1_730_000_000_000_000_200,
        ltp=100.0,
        provider_session_id="proc:arrival:1",
        provider_sequence_number=1,
    )
    assert journal.admit(base) is True
    first = journal.replay_arrivals_page(instrument="NFO:DERIVATIVES:101", limit=1)
    assert len(first["events"]) == 1
    first_cursor = first["next_cursor"]

    # This event arrives later but carries an older source timestamp. A
    # source-time cursor would leave it behind; arrival-order replay must find it.
    delayed = replace(
        base,
        timestamp_ns=1_730_000_000_000_000_100,
        provider_sequence_number=2,
        ltp=99.0,
    )
    assert journal.admit(delayed) is True
    late_page = journal.replay_arrivals_page(
        instrument="NFO:DERIVATIVES:101",
        after_sequence=first_cursor,
        limit=10,
    )
    assert [event.timestamp_ns for event in late_page["events"]] == [delayed.timestamp_ns]
    late_cursor = late_page["next_cursor"]
    journal.close()

    restarted = SharedIndexObservationJournal(db_path)
    after_restart = replace(
        base,
        timestamp_ns=1_730_000_000_000_000_150,
        provider_sequence_number=3,
        ltp=100.5,
    )
    assert restarted.admit(after_restart) is True
    resumed = restarted.replay_arrivals_page(
        instrument="NFO:DERIVATIVES:101",
        after_sequence=late_cursor,
        limit=10,
    )
    assert [event.timestamp_ns for event in resumed["events"]] == [after_restart.timestamp_ns]
    assert resumed["next_cursor"] > late_cursor
    restarted.close()



def test_journal_arrival_sequence_commit_is_serialized_against_concurrent_callbacks(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    journal = SharedIndexObservationJournal(
        str(tmp_path / "arrival-order-race.sqlite"),
        admission_batch_wait_seconds=0.0,
    )
    first_write_entered = Event()
    release_first_write = Event()
    second_write_entered = Event()
    original_write = journal._serialized_repository.write_observations_if_identity_absent_batch
    calls = 0

    def controlled_write(observations):
        nonlocal calls
        calls += 1
        if calls == 1:
            first_write_entered.set()
            assert release_first_write.wait(timeout=2)
        else:
            second_write_entered.set()
        return original_write(observations)

    journal._serialized_repository.write_observations_if_identity_absent_batch = controlled_write

    base = MarketDataRecord(
        instrument=InstrumentKey("NFO", "DERIVATIVES", "101"),
        symbol="ABC",
        instrument_type=InstrumentType.EQUITY,
        timestamp_ns=1_730_000_000_000_000_000,
        ltp=100.0,
        provider_session_id="proc:ordered:1",
        provider_sequence_number=1,
    )
    from dataclasses import replace

    second_attempting = Event()

    def submit_second():
        second_attempting.set()
        return journal.admit(
            replace(base, provider_sequence_number=2, ltp=101.0),
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(journal.admit, base)
        assert first_write_entered.wait(timeout=2)
        second = pool.submit(submit_second)
        assert second_attempting.wait(timeout=2)
        # The second callback cannot reserve/commit a later arrival sequence
        # while the first callback has reserved one but not durably committed.
        assert second_write_entered.wait(timeout=0.1) is False
        release_first_write.set()
        assert first.result(timeout=2) is True
        assert second.result(timeout=2) is True

    events = journal.replay_arrivals_page(
        instrument="NFO:DERIVATIVES:101", limit=10,
    )["events"]
    assert [event.payload["provider_sequence_number"] for event in events] == [1, 2]
    assert events[0].sequence < events[1].sequence
    journal.close()



def test_journal_rejects_mixing_queued_and_synchronous_write_modes(tmp_path):
    journal = SharedIndexObservationJournal(str(tmp_path / "writer-mode.sqlite"))
    record = MarketDataRecord(
        instrument=InstrumentKey("NFO", "DERIVATIVES", "101"),
        symbol="ABC",
        instrument_type=InstrumentType.EQUITY,
        timestamp_ns=1_730_000_000_000_000_000,
        ltp=100.0,
        provider_session_id="proc:mode:1",
        provider_sequence_number=1,
    )
    try:
        assert journal.admit(record) is True
        try:
            journal.submit(record)
        except RuntimeError as exc:
            assert "cannot switch to queued" in str(exc)
        else:
            raise AssertionError("mixed journal writer modes must be rejected")
    finally:
        journal.close()


def test_journal_queued_submit_allocates_sequence_in_enqueue_order(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from dataclasses import replace
    from threading import Event

    journal = SharedIndexObservationJournal(str(tmp_path / "queued-order.sqlite"))
    first_entered = Event()
    release_first = Event()
    second_entered = Event()
    submitted = []

    def controlled_submit(event, *, priority):
        if not submitted:
            first_entered.set()
            assert release_first.wait(timeout=2)
        else:
            second_entered.set()
        submitted.append(event)
        return True

    monkeypatch.setattr(journal.ingestor, "submit_historical", controlled_submit)
    base = MarketDataRecord(
        instrument=InstrumentKey("NFO", "DERIVATIVES", "101"),
        symbol="ABC",
        instrument_type=InstrumentType.EQUITY,
        timestamp_ns=1_730_000_000_000_000_000,
        ltp=100.0,
    )
    second_attempting = Event()

    def submit_second():
        second_attempting.set()
        return journal.submit(replace(base, ltp=101.0))

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(journal.submit, base)
        assert first_entered.wait(timeout=2)
        second = pool.submit(submit_second)
        assert second_attempting.wait(timeout=2)
        assert second_entered.wait(timeout=0.1) is False
        release_first.set()
        assert first.result(timeout=2) is True
        assert second.result(timeout=2) is True

    assert len(submitted) == 2
    assert submitted[0].sequence < submitted[1].sequence
    journal.close()
