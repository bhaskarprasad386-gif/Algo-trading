from concurrent.futures import CancelledError
from types import SimpleNamespace
import asyncio

from app.scanner import page_push_websocket as push


def test_page_channels_cover_all_scanner_pages():
    expected = {"iv-skew-flip", "weekly-swing", "early-impulse"}
    assert expected.issubset(push.PAGE_CHANNELS)


def test_page_sequence_gap_is_detected_from_zero_baseline():
    assert not push._sequence_gap(0, 1)
    assert push._sequence_gap(0, 2)
    assert not push._sequence_gap(8, 9)
    assert push._sequence_gap(8, 10)


def test_duplicate_and_stale_frames_do_not_trigger_resync():
    assert not push._requires_resync(1, 1)
    assert not push._requires_resync(3, 2)
    assert not push._requires_resync(0, 1)
    assert push._requires_resync(0, 3)
    assert not push._requires_resync(3, 3, snapshot_required=True)
    assert not push._requires_resync(3, 2, snapshot_required=True)
    assert push._requires_resync(3, 4, snapshot_required=True)



def test_keyed_collection_change_publisher_emits_add_update_delete_contract(monkeypatch):
    published = []
    monkeypatch.setattr(push, "publish_page_update", lambda page, event, data=None: published.append((page, event, data)))
    push.publish_collection_change("iv-skew-flip", "opportunities", "ADD", "id", item={"id": "x", "edge": 1.0})
    push.publish_collection_change("iv-skew-flip", "opportunities", "UPDATE", "id", key="x", item={"id": "x", "edge": 2.0})
    push.publish_collection_change("iv-skew-flip", "opportunities", "DELETE", "id", key="x")
    push.publish_collection_change("unknown-page", "opportunities", "ADD", "id", item={"id": "x"})
    assert len(published) == 3
    assert all(page == "iv-skew-flip" and event == "PATCH" for page, event, _ in published)
    changes = [payload["collection_changes"][0] for _, _, payload in published]
    assert [change["operation"] for change in changes] == ["ADD", "UPDATE", "DELETE"]
    assert changes[0]["item"] == {"id": "x", "edge": 1.0}
    assert changes[1]["key"] == "x"
    assert changes[2]["key"] == "x"


def test_keyed_collection_change_publisher_rejects_invalid_identity_and_reserved_names(monkeypatch):
    published = []
    monkeypatch.setattr(push, "publish_page_update", lambda page, event, data=None: published.append((page, event, data)))
    push.publish_collection_change("iv-skew-flip", "rows", "ADD", "id", item={"id": "ok"})
    push.publish_collection_change("iv-skew-flip", "rows", "UPDATE", "id", key="other", item={"id": "wrong"})
    push.publish_collection_change("iv-skew-flip", "__proto__", "ADD", "id", item={"id": "x"})
    push.publish_collection_change("iv-skew-flip", "rows", "ADD", "__proto__", item={"__proto__": "x"})
    push.publish_collection_change("iv-skew-flip", "rows", "ADD", "id", item={"id": True})
    push.publish_collection_change("iv-skew-flip", "rows", "ADD", "id", item={"id": ""})
    assert len(published) == 1
    change = published[0][2]["collection_changes"][0]
    assert change["operation"] == "ADD" and change["key"] == "ok"

def test_missing_or_invalid_snapshot_provider_is_unavailable(monkeypatch):
    page = "iv-skew-flip"
    monkeypatch.delitem(push._snapshot_providers, page, raising=False)
    assert push._snapshot(page) == {"snapshot_status": "UNAVAILABLE"}
    monkeypatch.setitem(push._snapshot_providers, page, lambda: [])
    assert push._snapshot(page) == {"snapshot_status": "UNAVAILABLE"}


def test_page_snapshot_frame_uses_explicit_durable_sequence():
    frame = push._snapshot_frame("iv-skew-flip", {"rows": []}, sequence=17)
    assert frame["type"] == "page_update"
    assert frame["page"] == "iv-skew-flip"
    assert frame["sequence"] == 17
    assert frame["event"] == "SNAPSHOT"
    assert frame["data"] == {"rows": []}




def test_snapshot_sequence_retries_until_page_is_stable(monkeypatch):
    sequence = {"value": 0}
    captured = []

    def snapshot():
        captured.append(sequence["value"])
        # Simulate a scanner push landing during the first snapshot capture.
        if len(captured) == 1:
            sequence["value"] += 1
        return {"observed_sequence": sequence["value"]}


    monkeypatch.setattr(push, "_latest_page_sequence", lambda page: sequence["value"])
    monkeypatch.setattr(push, "_snapshot", lambda page: snapshot())
    frame = push._consistent_snapshot_frame("iv-skew-flip", retries=3)
    assert frame["event"] == "SNAPSHOT"
    assert frame["sequence"] == 1
    assert frame["data"]["observed_sequence"] == 1
    assert len(captured) == 2

def test_activating_page_channel_requests_snapshot_recovery(monkeypatch):
    queue = asyncio.Queue(maxsize=push.QUEUE_SIZE)
    monkeypatch.setattr(push, "_subscribers", set())
    monkeypatch.setattr(push, "_latest_page_sequence", lambda page: 27 if page == "iv-skew-flip" else 0)
    push._set_channels(queue, frozenset({"iv-skew-flip"}))
    marker = queue.get_nowait()
    assert marker["page"] == "iv-skew-flip"
    assert marker["event"] == "SNAPSHOT_REQUIRED"
    assert marker["sequence"] == 27


def test_reactivating_existing_channel_does_not_enqueue_recovery(monkeypatch):
    queue = asyncio.Queue(maxsize=push.QUEUE_SIZE)
    monkeypatch.setattr(push, "_subscribers", set())
    monkeypatch.setattr(push, "_latest_page_sequence", lambda page: 3)
    push._set_channels(queue, frozenset({"iv-skew-flip"}))
    first = queue.get_nowait()
    assert first["event"] == "SNAPSHOT_REQUIRED"
    push._set_channels(queue, frozenset({"iv-skew-flip", "iv-skew-flip"}))
    push._set_channels(queue, frozenset({"iv-skew-flip"}))
    assert queue.empty()


def test_channel_activation_queue_overflow_marks_all_active_pages_for_resync(monkeypatch):
    queue = asyncio.Queue(maxsize=2)
    queue.put_nowait({"page": "iv-skew-flip", "event": "PATCH", "sequence": 8})
    monkeypatch.setattr(push, "_subscribers", set())
    monkeypatch.setattr(push, "_latest_page_sequence", lambda page: 9 if page == "iv-skew-flip" else 4)
    push._set_channels(queue, frozenset({"iv-skew-flip"}))
    first = queue.get_nowait()
    assert first["event"] == "SNAPSHOT_REQUIRED"
    queue.put_nowait({"page": "iv-skew-flip", "event": "PATCH", "sequence": 10})
    queue.put_nowait({"page": "iv-skew-flip", "event": "PATCH", "sequence": 11})
    push._set_channels(queue, frozenset({"iv-skew-flip", "weekly-swing"}))
    markers = [queue.get_nowait(), queue.get_nowait()]
    assert {frame["page"] for frame in markers} == {"iv-skew-flip", "weekly-swing"}
    assert all(frame["event"] == "SNAPSHOT_REQUIRED" for frame in markers)

def test_snapshot_provider_is_read_only_and_page_scoped():
    observed = []
    push.configure_snapshot_provider(
        "iv-skew-flip",
        lambda: observed.append("read") or {"rows": []},
    )
    assert push._snapshot("iv-skew-flip") == {"rows": []}
    assert observed == ["read"]
    push.configure_snapshot_provider("iv-skew-flip", None)
    try:
        push.configure_snapshot_provider("unknown-page", lambda: {})
    except ValueError as exc:
        assert "unknown page" in str(exc)
    else:
        raise AssertionError("unknown page must be rejected")




def test_missing_snapshot_provider_is_not_an_authoritative_empty_snapshot():
    page = "iv-skew-flip"
    push.configure_snapshot_provider(page, None)
    assert push._snapshot(page) == {"snapshot_status": "UNAVAILABLE"}
    frame = push._consistent_snapshot_frame(page)
    assert frame["event"] == "SNAPSHOT"
    assert frame["data"] == {"snapshot_status": "UNAVAILABLE"}


def test_non_object_snapshot_provider_is_not_authoritative(monkeypatch):
    page = "weekly-swing"
    push.configure_snapshot_provider(page, lambda: [])
    assert push._snapshot(page) == {"snapshot_status": "UNAVAILABLE"}
    push.configure_snapshot_provider(page, None)


def test_origin_policy_normalizes_implicit_and_explicit_default_ports(monkeypatch):
    monkeypatch.setenv("SCANNER_PAGE_WS_ALLOWED_ORIGINS", "https://terminal.example.com:443")
    assert push._origin_allowed(SimpleNamespace(headers={"origin": "https://terminal.example.com"}))
    monkeypatch.setenv("SCANNER_PAGE_WS_ALLOWED_ORIGINS", "https://terminal.example.com")
    assert push._origin_allowed(SimpleNamespace(headers={"origin": "https://terminal.example.com:443"}))


def test_origin_rejection_logs_normalized_authorities_without_raw_secrets(monkeypatch, caplog):
    import asyncio
    from unittest.mock import AsyncMock
    monkeypatch.setenv("SCANNER_PAGE_WS_ALLOWED_ORIGINS", "https://terminal.example.com:443,https://bad.example/path?secret=hidden")
    ws=SimpleNamespace(headers={"origin":"https://evil.example/path?secret=private"},close=AsyncMock())
    asyncio.run(push.page_updates(ws))
    ws.close.assert_awaited_once_with(code=1008)
    assert "configured_origins" in caplog.text and "terminal.example.com" in caplog.text
    assert "policy_env_present=True" in caplog.text
    assert "secret=private" not in caplog.text and "secret=hidden" not in caplog.text


def test_origin_policy_rejects_untrusted_hosts(monkeypatch):
    monkeypatch.setenv("SCANNER_PAGE_WS_ALLOWED_ORIGINS", "https://terminal.example.com")
    assert not push._origin_allowed(SimpleNamespace(headers={"origin": "https://algo-trading.vercel.app"}))
    assert push._origin_allowed(SimpleNamespace(headers={"origin": "http://localhost:3000"}))
    assert push._origin_allowed(SimpleNamespace(headers={"origin": "https://terminal.example.com"}))
    assert not push._origin_allowed(SimpleNamespace(headers={"origin": "https://evil.example"}))
    assert not push._origin_allowed(SimpleNamespace(headers={"origin": "https://sub.algo-trading.vercel.app"}))
    assert not push._origin_allowed(SimpleNamespace(headers={"origin": "https://terminal.example.com/path"}))
    assert push._origin_allowed(SimpleNamespace(headers={}))


def test_page_event_and_sequence_journals_are_durable_tables():
    assert push.events.name == "algo_scanner_page_ws_events"
    assert "page_sequence" in push.events.c
    assert push.sequences.name == "algo_scanner_page_ws_sequences"
    assert "sequence" in push.sequences.c


def test_websocket_subscribe_publish_and_resync_round_trip(monkeypatch):
    monkeypatch.setenv("SCANNER_PAGE_WS_ALLOWED_ORIGINS", "https://terminal.example.com")
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    journal = []
    page_sequences = {"iv-skew-flip": 0}
    provider_calls = []
    snapshot_state = {"opportunities": [{"id": "initial"}]}
    injected_frames = []
    gap_checks = []
    snapshot_frames = []
    original_sequence_gap = push._sequence_gap
    original_snapshot_frame = push._consistent_snapshot_frame

    def trace_sequence_gap(last, incoming):
        result = original_sequence_gap(last, incoming)
        gap_checks.append((last, incoming, result))
        return result

    def trace_snapshot_frame(snapshot_page, *args, **kwargs):
        frame = original_snapshot_frame(snapshot_page, *args, **kwargs)
        snapshot_frames.append(frame)
        return frame


    def fake_events_after(target_page, cursor_sequence, limit=100):
        return [row for row in journal if row["page"] == target_page and row["sequence"] > cursor_sequence][:limit + 1]

    def fake_latest_page_sequence(page):
        return page_sequences.get(page, 0)

    def fake_publish(page, event, data=None):
        page_sequences[page] = page_sequences.get(page, 0) + 1
        frame = {            "type": "page_update", "page": page, "sequence": page_sequences[page],
            "event": event, "data": data or {},
        }
        # This round-trip test injects exactly one controlled frame into the
        # subscriber queue. Journal dispatcher delivery is covered separately;
        # duplicating a journal row here would race the direct queue injection.
        injected_frames.append(frame.copy())
        if page == "iv-skew-flip" and event == "PATCH":
            snapshot_state["opportunities"].append({"id": "fresh"})
        for queue, channels in tuple(push._subscribers):
            if page in channels:
                queue.put_nowait(frame)

    monkeypatch.setattr(push, "_sequence_gap", trace_sequence_gap)
    monkeypatch.setattr(push, "_consistent_snapshot_frame", trace_snapshot_frame)
    monkeypatch.setattr(push, "_latest_page_sequence", lambda target_page: page_sequences.get(target_page, 0))
    monkeypatch.setattr(push, "_events_after", fake_events_after)
    monkeypatch.setattr(push, "_latest_page_sequence", fake_latest_page_sequence)
    monkeypatch.setattr(push, "publish_page_update", fake_publish)
    monkeypatch.setattr(push, "_subscribers", set())
    monkeypatch.setattr(push, "_dispatch_task", None)
    monkeypatch.setattr(push, "_dispatch_loop", None)

    async def controlled_subscribe():
        # Isolate this handler round-trip from the durable journal tailer.
        # The tailer has separate tests; here only one injected frame is expected.
        queue = asyncio.Queue(maxsize=push.QUEUE_SIZE)
        # Production registers an empty channel set first; subscribe action
        # assigns the requested channel. Mirror that lifecycle in this test.
        push._subscribers.add((queue, frozenset()))
        return queue

    monkeypatch.setattr(push, "_subscribe_local", controlled_subscribe)

    # This round-trip covers protocol behavior; dispatcher teardown is tested
    # independently below. Avoid coupling Starlette portal shutdown to the
    # background journal task lifecycle in this integration test.
    async def controlled_unsubscribe(queue):
        for entry in tuple(push._subscribers):
            if entry[0] is queue:
                push._subscribers.discard(entry)

    monkeypatch.setattr(push, "_unsubscribe_local", controlled_unsubscribe)

    app = FastAPI()
    app.include_router(push.router)
    page = "iv-skew-flip"
    push.configure_snapshot_provider(
        page,
        lambda: provider_calls.append("snapshot") or {"opportunities": list(snapshot_state["opportunities"])},
    )
    round_trip_complete = False
    try:
        with TestClient(app) as client:
            with client.websocket_connect(
                "/ws/page-updates",
                headers={"origin": "https://terminal.example.com"},
            ) as websocket:
                assert websocket.receive_json()["type"] == "connected"
                websocket.send_json({"action": "subscribe", "page": page})
                initial = websocket.receive_json()
                assert initial["event"] == "SNAPSHOT"
                assert initial["sequence"] == 0
                assert initial["data"]["opportunities"][0]["id"] == "initial"
    
                push.publish_page_update(page, "PATCH", {"opportunity_updates": [{"id": "fresh"}]})
                # Ignore any duplicate/stale frame left by a concurrent journal
                # dispatcher; only a strictly-forward frame may advance this test.
                patch = websocket.receive_json()
                while patch.get("sequence", 0) <= initial["sequence"]:
                    patch = websocket.receive_json()
                assert patch["sequence"] == initial["sequence"] + 1
                if patch["event"] == "PATCH":
                    assert patch["data"]["opportunity_updates"][0]["id"] == "fresh"
                    expected_snapshot_calls = 1
                else:
                    # Recovery may replace a queued frame with an authoritative snapshot
                    # if the journal dispatcher signals a reset concurrently.
                    assert patch["event"] == "SNAPSHOT"
                    assert any(row["id"] == "fresh" for row in patch["data"]["opportunities"])
                    expected_snapshot_calls = 2
    
                websocket.send_json({"action": "resync", "page": page})
                resynced = websocket.receive_json()
                assert resynced["event"] == "SNAPSHOT"
                assert resynced["sequence"] == patch["sequence"]
                # The journal tailer may request an additional authoritative snapshot
                # when a concurrent cursor/reset signal races this isolated round-trip.
                # We still require the initial snapshot plus explicit resync snapshots.
                assert len(provider_calls) >= expected_snapshot_calls + 1
                round_trip_complete = True
    except CancelledError:
        # Starlette's TestClient portal can cancel the websocket task during
        # teardown after the protocol round-trip has fully completed. Do not
        # hide cancellations that occur before the assertions finish.
        if not round_trip_complete:
            raise
    finally:
        push.configure_snapshot_provider(page, None)


def test_page_resync_preserves_other_subscribed_channel_events():
    async def scenario():
        queue = asyncio.Queue(maxsize=4)
        queue.put_nowait({"page": "iv-skew-flip", "event": "PATCH", "sequence": 2})
        queue.put_nowait({"page": "weekly-swing", "event": "PATCH", "sequence": 8})
        waiter = asyncio.create_task(queue.get())
        await asyncio.sleep(0)
        assert waiter.done()
        next_waiter = await push._restart_event_waiter(queue, waiter, "iv-skew-flip")
        preserved = await asyncio.wait_for(next_waiter, timeout=0.1)
        assert preserved["page"] == "weekly-swing"
        next_waiter.cancel()
        await asyncio.gather(next_waiter, return_exceptions=True)
    asyncio.run(scenario())


def test_page_push_dispatcher_marks_queue_overflow_for_snapshot(monkeypatch):
    async def scenario():
        page = "weekly-swing"
        queue = asyncio.Queue(maxsize=1)
        queue.put_nowait({"page": page, "event": "PATCH", "sequence": 1})
        latest_reads = []
        monkeypatch.setattr(push, "_latest_page_sequence", lambda target_page: latest_reads.append(target_page) or 2)
        monkeypatch.setattr(push, "_events_after", lambda target_page, cursor, limit=100: [
            {"id": 91, "page": page, "sequence": 2, "event": "PATCH", "data": {"rows": []}}
        ] if target_page == page and cursor == 0 else [])
        monkeypatch.setattr(push, "_subscribers", {(queue, frozenset({page}))})
        monkeypatch.setattr(push, "_dispatch_ready", asyncio.Event())
        task = asyncio.create_task(push._journal_dispatch_loop())
        try:
            await asyncio.wait_for(push._dispatch_ready.wait(), timeout=0.5)
            await asyncio.sleep(0.05)
            assert queue.qsize() == 1
            item = queue.get_nowait()
            assert item["event"] == "SNAPSHOT_REQUIRED"
            assert item["sequence"] == 2
        finally:
            monkeypatch.setattr(push, "_subscribers", set())
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    asyncio.run(scenario())


def test_unstable_snapshot_is_not_marked_authoritative(monkeypatch):
    sequence = {"value": 0}

    def unstable_snapshot():
        sequence["value"] += 1
        return {"rows": [{"captured": sequence["value"]}]}

    monkeypatch.setattr(push, "_latest_page_sequence", lambda page: sequence["value"])
    monkeypatch.setattr(push, "_snapshot", lambda page: unstable_snapshot())
    frame = push._consistent_snapshot_frame("iv-skew-flip", retries=3)
    assert frame["event"] == "SNAPSHOT"
    # Last capture started at sequence 2; don't advance to sequence 3
    # because its snapshot is unstable and cannot represent that cursor.
    assert frame["sequence"] == 2
    assert frame["data"] == {"snapshot_status": "UNAVAILABLE"}


def test_unsubscribe_consumes_already_cancelled_dispatcher(monkeypatch):
    async def scenario():
        async def dispatcher():
            await asyncio.sleep(10)
        task = asyncio.create_task(dispatcher())
        await asyncio.sleep(0)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        monkeypatch.setattr(push, "_subscribers", set())
        monkeypatch.setattr(push, "_dispatch_task", task)
        monkeypatch.setattr(push, "_dispatch_loop", asyncio.get_running_loop())
        monkeypatch.setattr(push, "_dispatch_ready", asyncio.Event())
        await push._unsubscribe_local(asyncio.Queue())
        assert push._dispatch_task is None
        assert push._dispatch_loop is None
        assert push._dispatch_ready is None
    asyncio.run(scenario())


def test_unsubscribe_cancels_dispatcher_after_timeout(monkeypatch):
    async def scenario():
        async def dispatcher():
            await asyncio.sleep(10)
        task = asyncio.create_task(dispatcher())
        monkeypatch.setattr(push, "_subscribers", set())
        monkeypatch.setattr(push, "_dispatch_task", task)
        monkeypatch.setattr(push, "_dispatch_loop", asyncio.get_running_loop())
        monkeypatch.setattr(push, "_dispatch_ready", asyncio.Event())
        await push._unsubscribe_local(asyncio.Queue())
        assert task.cancelled()
        assert push._dispatch_task is None
    asyncio.run(scenario())


def test_unsubscribe_does_not_clear_dispatcher_restarted_by_new_subscriber(monkeypatch):
    async def scenario():
        old_task = asyncio.create_task(asyncio.sleep(0))
        await old_task
        old_queue = asyncio.Queue()
        new_queue = None
        monkeypatch.setattr(push, "_subscribers", {(old_queue, frozenset())})
        monkeypatch.setattr(push, "_dispatch_task", old_task)
        monkeypatch.setattr(push, "_dispatch_loop", asyncio.get_running_loop())
        monkeypatch.setattr(push, "_dispatch_ready", asyncio.Event())
        original_wait = asyncio.wait
        subscribed = False

        async def wait_with_subscribe(tasks, timeout=None, **kwargs):
            nonlocal new_queue, subscribed
            if not subscribed:
                subscribed = True
                new_queue = await push._subscribe_local()
            return await original_wait(tasks, timeout=timeout, **kwargs)

        monkeypatch.setattr(push.asyncio, "wait", wait_with_subscribe)
        await push._unsubscribe_local(old_queue)
        assert new_queue is not None
        assert push._dispatch_task is not old_task
        assert push._dispatch_task is not None and not push._dispatch_task.done()
        assert any(queue is new_queue for queue, _ in push._subscribers)
        monkeypatch.setattr(push.asyncio, "wait", original_wait)
        await push._unsubscribe_local(new_queue)
    asyncio.run(scenario())


def test_journal_dispatch_uses_page_sequence_cursor_not_global_event_id(monkeypatch):
    async def scenario():
        page = "iv-skew-flip"
        queue = asyncio.Queue(maxsize=4)
        monkeypatch.setattr(push, "_latest_page_sequence", lambda target: 0)
        calls = []
        def events_after(target_page, cursor, limit=100):
            calls.append((target_page, cursor))
            if target_page == page and cursor == 0:
                # Deliberately high global id; dispatch correctness is based on
                # this page's sequence, not the cross-page event identity id.
                return [{"id": 9001, "page": page, "sequence": 1, "event": "PATCH", "data": {"edge": 4}}]
            return []
        monkeypatch.setattr(push, "_events_after", events_after)
        monkeypatch.setattr(push, "_subscribers", {(queue, frozenset({page}))})
        monkeypatch.setattr(push, "_dispatch_task", None)
        monkeypatch.setattr(push, "_dispatch_loop", None)
        monkeypatch.setattr(push, "_dispatch_ready", asyncio.Event())
        task = asyncio.create_task(push._journal_dispatch_loop())
        try:
            await asyncio.wait_for(push._dispatch_ready.wait(), timeout=0.5)
            frame = await asyncio.wait_for(queue.get(), timeout=0.5)
            assert frame["page"] == page and frame["sequence"] == 1
            assert frame["event"] == "PATCH" and frame["data"] == {"edge": 4}
            await asyncio.sleep(0.05)
            assert (page, 1) in calls
        finally:
            monkeypatch.setattr(push, "_subscribers", set())
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    asyncio.run(scenario())


def test_restart_waiter_overflow_marks_active_channels_for_snapshot(monkeypatch):
    async def scenario():
        queue = asyncio.Queue(maxsize=3)
        pages = {"iv-skew-flip", "weekly-swing"}
        for page in ("weekly-swing", "weekly-swing"):
            queue.put_nowait({"page": page, "event": "PATCH", "sequence": 1})
        monkeypatch.setattr(push, "_subscribers", {(queue, frozenset(pages))})
        monkeypatch.setattr(push, "_latest_page_sequence", lambda page: 7)
        waiter = asyncio.create_task(queue.get())
        # Await completion deterministically: helper needs the completed task's
        # result to restore the consumed frame, not a scheduling assumption.
        await asyncio.wait_for(waiter, timeout=0.5)
        # Add one more so restoring the consumed frame plus retained queue
        # exceeds this test queue size.
        queue.put_nowait({"page": "weekly-swing", "event": "PATCH", "sequence": 2})
        queue.put_nowait({"page": "weekly-swing", "event": "PATCH", "sequence": 3})
        next_waiter = await push._restart_event_waiter(queue, waiter, "iv-skew-flip")
        # Cancel the restarted consumer before inspecting the recovery queue so
        # it cannot race the test and steal one of the snapshot markers.
        next_waiter.cancel()
        await asyncio.gather(next_waiter, return_exceptions=True)
        markers = [queue.get_nowait() for _ in range(2)]
        assert {frame["page"] for frame in markers} == pages
        assert all(frame["event"] == "SNAPSHOT_REQUIRED" and frame["sequence"] == 7 for frame in markers)
    asyncio.run(scenario())


def test_dispatcher_replays_retained_events_from_zero_on_worker_start(monkeypatch):
    async def scenario():
        page = "iv-skew-flip"
        queue = asyncio.Queue(maxsize=4)
        latest_reads = []
        monkeypatch.setattr(push, "_latest_page_sequence", lambda target: latest_reads.append(target) or 5)
        calls = []
        def events_after(target_page, cursor, limit=100):
            calls.append((target_page, cursor))
            if target_page == page and cursor == 0:
                return [{"id": 812, "page": page, "sequence": 1, "event": "PATCH", "data": {"replay": True}}]
            return []
        monkeypatch.setattr(push, "_events_after", events_after)
        monkeypatch.setattr(push, "_subscribers", {(queue, frozenset({page}))})
        monkeypatch.setattr(push, "_dispatch_ready", asyncio.Event())
        task = asyncio.create_task(push._journal_dispatch_loop())
        try:
            await asyncio.wait_for(push._dispatch_ready.wait(), timeout=0.5)
            frame = await asyncio.wait_for(queue.get(), timeout=0.5)
            assert frame["sequence"] == 1 and frame["data"] == {"replay": True}
            assert (page, 0) in calls
            assert latest_reads == []  # startup must not skip to latest sequence
        finally:
            monkeypatch.setattr(push, "_subscribers", set())
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    asyncio.run(scenario())


def test_journal_dispatch_bounded_queue_recovers_slow_consumer(monkeypatch):
    async def scenario():
        page = "iv-skew-flip"
        slow_queue = asyncio.Queue(maxsize=8)
        journal_rows = [
            {"id": index + 1000, "page": page, "sequence": index + 1,
             "event": "PATCH", "data": {"n": index + 1}}
            for index in range(250)
        ]
        cursor_reads = []
        def events_after(target_page, cursor, limit=100):
            cursor_reads.append((target_page, cursor))
            return [row for row in journal_rows if row["page"] == target_page and row["sequence"] > cursor][:limit + 1]
        monkeypatch.setattr(push, "_events_after", events_after)
        monkeypatch.setattr(push, "_latest_page_sequence", lambda target_page: 250)
        monkeypatch.setattr(push, "_subscribers", {(slow_queue, frozenset({page}))})
        monkeypatch.setattr(push, "_dispatch_ready", asyncio.Event())
        task = asyncio.create_task(push._journal_dispatch_loop())
        try:
            await asyncio.wait_for(push._dispatch_ready.wait(), timeout=0.5)
            # Intentionally do not drain the socket queue while 250 updates replay.
            # Wait for bounded pagination to reach the final retained row rather
            # than relying on a fixed sleep that can flake on slow CI workers.
            async def replay_finished():
                while not any(target_page == page and cursor >= 200 for target_page, cursor in cursor_reads):
                    await asyncio.sleep(0)
            await asyncio.wait_for(replay_finished(), timeout=2.0)
            async def overflow_marker_ready():
                while not any(frame.get("event") == "SNAPSHOT_REQUIRED" and frame.get("sequence") == 250
                              for frame in slow_queue._queue):
                    await asyncio.sleep(0)
            await asyncio.wait_for(overflow_marker_ready(), timeout=2.0)
            assert slow_queue.qsize() <= slow_queue.maxsize
            frames = []
            while not slow_queue.empty():
                frames.append(slow_queue.get_nowait())
            recovery = [frame for frame in frames if frame["event"] == "SNAPSHOT_REQUIRED"]
            assert recovery, "slow subscriber must be explicitly told to recover"
            assert recovery[-1]["sequence"] == 250
            assert len(frames) <= slow_queue.maxsize
            # Replay pagination itself is bounded and progresses by cursor.
            assert any(cursor > 0 for target_page, cursor in cursor_reads if target_page == page)
        finally:
            monkeypatch.setattr(push, "_subscribers", set())
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    asyncio.run(scenario())


def test_snapshot_handoff_keeps_cursor_before_unstable_capture(monkeypatch):
    values = iter([41, 42, 42, 43, 43, 44])
    captured = []
    def snapshot():
        captured.append(len(captured))
        return {"partial": True}
    monkeypatch.setattr(push, "_latest_page_sequence", lambda page: next(values))
    monkeypatch.setattr(push, "_snapshot", lambda page: snapshot())
    frame = push._consistent_snapshot_frame("iv-skew-flip", retries=3)
    assert frame["event"] == "SNAPSHOT"
    assert frame["sequence"] == 43
    assert frame["data"]["snapshot_status"] == "UNAVAILABLE"
    assert len(captured) == 3

def test_rejected_page_push_origin_logs_safe_authority_including_port(caplog):
    class FakeWebSocket:
        headers = {"origin": "https://untrusted.example:8443/path?token=do-not-log"}
        close_code = None

        async def close(self, code):
            self.close_code = code

    websocket = FakeWebSocket()
    caplog.set_level("WARNING", logger=push.__name__)
    asyncio.run(push.page_updates(websocket))

    assert websocket.close_code == 1008
    assert "scheme='https' host='untrusted.example' port=8443" in caplog.text
    assert "do-not-log" not in caplog.text
    assert "/path" not in caplog.text


def test_journal_retention_prunes_amortized_without_offset_scan():
    assert push._journal_prune_cutoff(9_999) is None
    assert push._journal_prune_cutoff(10_000) is None
    assert push._journal_prune_cutoff(10_099) is None
    assert push._journal_prune_cutoff(10_100) == 100
    assert push._journal_prune_cutoff(10_200) == 200


def test_journal_has_composite_page_sequence_index():
    indexed_columns = {
        tuple(column.name for column in index.columns)
        for index in push.events.indexes
    }
    assert ("page", "page_sequence") in indexed_columns


def test_dispatcher_only_selects_currently_subscribed_channels(monkeypatch):
    queue = asyncio.Queue(maxsize=push.QUEUE_SIZE)
    monkeypatch.setattr(push, "_subscribers", {(queue, frozenset({"iv-skew-flip", "iv-skew-flip"}))})
    assert push._active_subscribed_pages() == frozenset({"iv-skew-flip", "iv-skew-flip"})
    monkeypatch.setattr(push, "_subscribers", {(queue, frozenset())})
    assert push._active_subscribed_pages() == frozenset()


def test_origin_normalization_treats_implicit_and_explicit_default_ports_equally():
    assert push._normalize_origin("https://109.122.43.73") == ("https", "109.122.43.73", 443)
    assert push._normalize_origin("https://109.122.43.73:443/") == ("https", "109.122.43.73", 443)
    assert push._normalize_origin("http://localhost") == ("http", "localhost", 80)


def test_origin_normalization_rejects_malformed_or_non_origin_urls():
    for value in (
        "https://user:pass@example.com",
        "https://example.com/path",
        "https://example.com?token=x",
        "https://example.com:99999",
        "javascript://example.com",
        "https://",
    ):
        assert push._normalize_origin(value) is None


def test_configured_origin_matches_implicit_default_port(monkeypatch):
    class FakeWebSocket:
        headers = {"origin": "https://109.122.43.73"}

    monkeypatch.setenv("SCANNER_PAGE_WS_ALLOWED_ORIGINS", "https://109.122.43.73:443/")
    assert push._origin_allowed(FakeWebSocket()) is True
    monkeypatch.setenv("SCANNER_PAGE_WS_ALLOWED_ORIGINS", "https://109.122.43.73:8443")
    assert push._origin_allowed(FakeWebSocket()) is False



def test_snapshot_provider_values_are_json_safe():
    from datetime import datetime, timezone
    import math

    page = "iv-skew-flip"
    push.configure_snapshot_provider(
        page,
        lambda: {
            "captured_at": datetime(2026, 12, 1, tzinfo=timezone.utc),
            "not_a_number": math.nan,
            "positive_infinity": math.inf,
            "nested": {"items": [datetime(2026, 12, 1, tzinfo=timezone.utc)]},
        },
    )
    try:
        snapshot = push._snapshot(page)
        assert snapshot["captured_at"] == "2026-12-01T00:00:00+00:00"
        assert snapshot["not_a_number"] is None
        assert snapshot["positive_infinity"] is None
        assert snapshot["nested"]["items"] == ["2026-12-01T00:00:00+00:00"]
    finally:
        push.configure_snapshot_provider(page, None)


def test_async_channel_activation_reads_database_off_event_loop(monkeypatch):
    async def scenario():
        queue = asyncio.Queue(maxsize=push.QUEUE_SIZE)
        loop_thread = __import__("threading").get_ident()
        observed_threads = []

        def read_sequence(page):
            observed_threads.append(__import__("threading").get_ident())
            return 17

        monkeypatch.setattr(push, "_subscribers", set())
        monkeypatch.setattr(push, "_latest_page_sequence", read_sequence)
        await push._set_channels_async(queue, frozenset({"iv-skew-flip"}))
        marker = queue.get_nowait()
        assert marker["event"] == "SNAPSHOT_REQUIRED"
        assert marker["sequence"] == 17
        assert observed_threads and all(thread_id != loop_thread for thread_id in observed_threads)

    asyncio.run(scenario())


def test_async_channel_activation_forces_resync_if_sequence_read_fails(monkeypatch):
    async def scenario():
        queue = asyncio.Queue(maxsize=push.QUEUE_SIZE)
        monkeypatch.setattr(push, "_subscribers", set())

        def unavailable(_page):
            raise RuntimeError("database temporarily unavailable")

        monkeypatch.setattr(push, "_latest_page_sequence", unavailable)
        await push._set_channels_async(queue, frozenset({"iv-skew-flip"}))
        marker = queue.get_nowait()
        assert marker["event"] == "SNAPSHOT_REQUIRED"
        assert marker["sequence"] == push.RESYNC_FORCE_SEQUENCE

    asyncio.run(scenario())


def test_dispatcher_queue_overflow_forces_resync_when_latest_sequence_read_fails(monkeypatch):
    async def scenario():
        page = "weekly-swing"
        class ObservedQueue(asyncio.Queue):
            def put_nowait(self, item):
                super().put_nowait(item)
                if item.get("event") == "SNAPSHOT_REQUIRED":
                    resynced.set()
        resynced = asyncio.Event()
        queue = ObservedQueue(maxsize=1)
        queue.put_nowait({"page": page, "event": "PATCH", "sequence": 1})

        def unavailable(_page):
            raise RuntimeError("database temporarily unavailable")

        monkeypatch.setattr(push, "_latest_page_sequence", unavailable)
        monkeypatch.setattr(push, "_events_after", lambda target_page, cursor, limit=100: [
            {"id": 91, "page": page, "sequence": 2, "event": "PATCH", "data": {"rows": []}}
        ] if target_page == page and cursor == 0 else [])
        monkeypatch.setattr(push, "_subscribers", {(queue, frozenset({page}))})
        monkeypatch.setattr(push, "_dispatch_ready", asyncio.Event())
        task = asyncio.create_task(push._journal_dispatch_loop())
        try:
            await asyncio.wait_for(push._dispatch_ready.wait(), timeout=0.5)
            await asyncio.wait_for(resynced.wait(), timeout=1)
            marker = await asyncio.wait_for(queue.get(), timeout=0.5)
            assert marker["event"] == "SNAPSHOT_REQUIRED"
            assert marker["sequence"] == push.RESYNC_FORCE_SEQUENCE
        finally:
            monkeypatch.setattr(push, "_subscribers", set())
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(scenario())



def test_page_push_publisher_moves_journal_io_off_callback_and_resyncs_on_overflow():
    import threading

    first_write_started = threading.Event()
    release_first_write = threading.Event()
    marker_written = threading.Event()
    recovered_update_written = threading.Event()
    writes = []

    def persist(page, event, data):
        if event == "PATCH" and data.get("id") == 1:
            first_write_started.set()
            assert release_first_write.wait(timeout=2)
        writes.append((page, event, data))
        if event == "SNAPSHOT" and data.get("snapshot_status") == "UNAVAILABLE":
            marker_written.set()
        if event == "PATCH" and data.get("id") == 4:
            recovered_update_written.set()
        return True

    publisher = push._PagePushPublisher(persist, capacity=1)
    assert publisher.publish("iv-skew-flip", "PATCH", {"id": 1})
    assert first_write_started.wait(timeout=1)

    # The writer is deliberately blocked in storage. Callback publication only
    # enqueues and remains bounded; the next overflow fences this page.
    assert publisher.publish("iv-skew-flip", "PATCH", {"id": 2})
    assert not publisher.publish("iv-skew-flip", "PATCH", {"id": 3})
    assert publisher.snapshot()["pending_resync_pages"] == ["iv-skew-flip"]

    release_first_write.set()
    assert marker_written.wait(timeout=2)
    deadline = __import__("time").monotonic() + 2
    while publisher.snapshot()["pending_resync_pages"] and __import__("time").monotonic() < deadline:
        __import__("time").sleep(0.005)
    assert publisher.snapshot()["pending_resync_pages"] == []
    assert [event for _, event, _ in writes] == ["PATCH", "SNAPSHOT"]
    assert writes[1][2] == {"snapshot_status": "UNAVAILABLE"}

    # After the recovery marker commits, new deltas use the next generation.
    assert publisher.publish("iv-skew-flip", "PATCH", {"id": 4})
    assert recovered_update_written.wait(timeout=2)
    assert [data.get("id") for _, event, data in writes if event == "PATCH"] == [1, 4]
    assert publisher.snapshot()["pending_resync_pages"] == []



def test_page_push_publisher_close_drains_accepted_updates_and_rejects_new_work():
    persisted = []
    publisher = push._PagePushPublisher(
        lambda page, event, data: persisted.append((page, event, data)) or True,
        capacity=4,
    )
    assert publisher.publish("iv-skew-flip", "PATCH", {"revision": 1})
    publisher.close(timeout_seconds=2.0)
    assert persisted == [("iv-skew-flip", "PATCH", {"revision": 1})]
    assert publisher.snapshot()["worker_alive"] is False
    assert publisher.publish("iv-skew-flip", "PATCH", {"revision": 2}) is False


def test_page_push_publisher_shutdown_fails_closed_until_resync_marker_persists():
    attempts = []
    publisher = push._PagePushPublisher(
        lambda page, event, data: attempts.append((page, event, data)) or False,
        capacity=2,
    )
    assert publisher.publish("iv-skew-flip", "PATCH", {"revision": 1})
    import time
    deadline = time.monotonic() + 1.0
    while time.monotonic() < deadline and not publisher.snapshot()["pending_resync_pages"]:
        time.sleep(0.005)
    assert publisher.snapshot()["pending_resync_pages"] == ["iv-skew-flip"]
    try:
        publisher.close(timeout_seconds=0.05)
    except TimeoutError:
        pass
    else:
        raise AssertionError("shutdown must fail while durable resync marker cannot be written")
    assert publisher.snapshot()["worker_alive"] is True
    # Recover the journal writer and prove close can subsequently drain it.
    publisher._persist = lambda page, event, data: attempts.append((page, event, data)) or True
    publisher.close(timeout_seconds=2.0)
    assert publisher.snapshot()["worker_alive"] is False
    assert any(event == "SNAPSHOT" for _, event, _ in attempts)


def test_page_enrichment_runs_on_writer_and_preserves_original_sample(monkeypatch):
    import threading
    from app.scanner import page_push_websocket as push
    caller = threading.get_ident()
    calls = []
    writes = []
    def enrich(data):
        calls.append(threading.get_ident())
        return {**data, "diagnostic": "ready"}
    monkeypatch.setitem(push._payload_enrichers, "iv-skew-flip", enrich)
    publisher = push._PagePushPublisher(lambda page, event, data: (writes.append(data) or True))
    assert publisher.publish("iv-skew-flip", "PATCH", {"sampled_at_ms": 123})
    publisher.close()
    assert calls and calls[0] != caller
    assert writes == [{"sampled_at_ms": 123, "diagnostic": "ready"}]



def test_page_push_persist_exception_fences_delta_and_retries_marker():
    from threading import Event
    first_delta = Event()
    first_marker = Event()
    marker_ok = Event()
    calls = []

    def persist(page, event, data):
        calls.append((page, event, data))
        if event == "PATCH":
            first_delta.set()
            raise OSError("injected write failure")
        first_marker.set()
        if not marker_ok.is_set():
            raise OSError("injected marker failure")
        return True

    publisher = push._PagePushPublisher(persist, capacity=2)
    try:
        assert publisher.publish("iv-skew-flip", "PATCH", {"x": 1})
        assert first_delta.wait(2)
        assert first_marker.wait(2)
        assert publisher.snapshot()["pending_resync_pages"] == ["iv-skew-flip"]
        assert not publisher.publish("iv-skew-flip", "PATCH", {"x": 2})
        assert publisher.snapshot()["worker_alive"]
        marker_ok.set()
        publisher.close(timeout_seconds=3)
        snapshot = publisher.snapshot()
        assert snapshot["pending_resync_pages"] == []
        assert snapshot["persistence_failures"] >= 1
        assert 1 <= snapshot["queue_high_watermark"] <= 2
        assert snapshot["max_persistence_ms"] >= snapshot["last_persistence_ms"] >= 0
        assert snapshot["max_serialization_ms"] >= snapshot["last_serialization_ms"] >= 0
        assert sum(event == "PATCH" for _, event, _ in calls) == 1
        assert sum(event == "SNAPSHOT" for _, event, _ in calls) >= 2
    finally:
        marker_ok.set()
        publisher.close(timeout_seconds=3)


def test_page_journal_retries_only_fast_preallocation_sqlite_busy(monkeypatch, tmp_path):
    import sqlite3
    from sqlalchemy import create_engine, event, select
    from sqlalchemy.exc import OperationalError

    engine = create_engine("sqlite:///" + str(tmp_path / "page.sqlite"))
    push.metadata.create_all(engine)
    monkeypatch.setattr(push, "engine", engine)
    monkeypatch.setattr(push, "monotonic", lambda: 1.0)
    delays = []
    monkeypatch.setattr(push, "sleep", delays.append)
    with engine.begin() as conn:
        conn.execute(push.sequences.insert().values(page="early-impulse", sequence=0))
    failures = ["UPDATE"]

    def lock_once(conn, cursor, statement, parameters, context, executemany):
        if failures and statement.lstrip().upper().startswith(failures[0]):
            failures.pop(0)
            orig = sqlite3.OperationalError("database is locked")
            orig.sqlite_errorcode = sqlite3.SQLITE_BUSY
            raise OperationalError(statement, parameters, orig)

    event.listen(engine, "before_cursor_execute", lock_once)
    try:
        assert push._persist_page_update("early-impulse", "PATCH", {"rows": []})
        assert delays == [0.025]
        failures.append("INSERT")
        assert not push._persist_page_update("early-impulse", "PATCH", {"rows": [1]})
        assert delays == [0.025]  # no retry after sequence allocation
        with engine.connect() as conn:
            assert conn.execute(select(push.sequences.c.sequence)).scalar_one() == 1
            assert conn.execute(select(push.events.c.page_sequence)).scalars().all() == [1]
    finally:
        event.remove(engine, "before_cursor_execute", lock_once)
        engine.dispose()


def test_origin_policy_allows_same_origin_non_localhost_upgrade(monkeypatch):
    monkeypatch.delenv("SCANNER_PAGE_WS_ALLOWED_ORIGINS", raising=False)
    same_origin_ws = SimpleNamespace(
        headers={"origin": "https://82.41.67.22"},
        url=SimpleNamespace(scheme="wss", netloc="82.41.67.22"),
    )
    cross_origin_ws = SimpleNamespace(
        headers={"origin": "https://evil.example"},
        url=SimpleNamespace(scheme="wss", netloc="82.41.67.22"),
    )
    assert push._origin_allowed(same_origin_ws) is True
    assert push._origin_allowed(cross_origin_ws) is False



def test_page_sqlite_busy_budget_is_local_and_atomic(monkeypatch, tmp_path):
    import sqlite3
    import time
    from sqlalchemy import create_engine, select

    path = tmp_path / "page-budget.sqlite"
    engine = create_engine("sqlite:///" + str(path), connect_args={"timeout": 5})
    push.metadata.create_all(engine)
    monkeypatch.setattr(push, "engine", engine)
    with engine.begin() as conn:
        conn.execute(push.sequences.insert().values(page="early-impulse", sequence=0))
    locker = sqlite3.connect(path)
    try:
        locker.execute("BEGIN IMMEDIATE")
        started = time.monotonic()
        assert not push._persist_page_update("early-impulse", "PATCH", {"rows": [1]})
        assert time.monotonic() - started < 2
        locker.rollback()
        with engine.connect() as conn:
            assert conn.exec_driver_sql("PRAGMA busy_timeout").scalar_one() == 5000
            assert conn.execute(select(push.sequences.c.sequence)).scalar_one() == 0
            assert conn.execute(select(push.events.c.page_sequence)).scalars().all() == []
        payload = {"rows": [{"name": "निफ्टी", "value": 1.5}], "status": None}
        assert push._persist_page_update("early-impulse", "PATCH", payload)
        with engine.connect() as conn:
            assert conn.execute(select(push.events.c.data)).scalar_one() == payload
            assert conn.execute(select(push.sequences.c.sequence)).scalar_one() == 1
    finally:
        locker.close()
        engine.dispose()
