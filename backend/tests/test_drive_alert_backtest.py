import hashlib
import io
import json
import os

import pytest

import app.backtesting.drive_alert_backtest as module
from app.backtesting.archive_integrity import ArchiveIntegrityError
from app.backtesting.verified_replay_cache import CacheBusy
from app.backtesting.historical_timeline import SessionSource
from app.backtesting.multi_session_prepare import PreparationReport, PreparedSession


def test_fetch_only_facade_returns_verified_local_sessions(monkeypatch, tmp_path):
    day = "2026-12-16"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 2, 4096)
    report = PreparationReport((ready,), (), day)
    seen = {}

    def prepare(inventory, **kwargs):
        seen["sessions"] = tuple(item.session for item in inventory)
        seen.update(kwargs)
        return report

    monkeypatch.setattr(module, "prepare_historical_replay", prepare)
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
        instrument="BANKNIFTY", start=day, end=day,
    )

    assert result.complete
    assert result.instrument == "BANKNIFTY"
    assert result.discovered_sessions == (day,)
    assert result.fetched_sessions == (ready,)
    assert result.failed_sessions == ()
    manifest = {"version": 1, "session": day, "parts": [
        {"name": "ticks-01.bin", "bytes": 4, "sha256": hashlib.sha256(b"data").hexdigest()},
        {"name": "ticks-02.bin", "bytes": 3, "sha256": hashlib.sha256(b"xyz").hexdigest()},
    ]}
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps(manifest))
    (ready.path / "ticks-01.bin").write_bytes(b"data")
    (ready.path / "ticks-02.bin").write_bytes(b"xyz")
    files = result.files
    assert [(item.name, item.bytes) for item in files] == [("ticks-01.bin", 4), ("ticks-02.bin", 3)]
    assert files[0].sha256 == hashlib.sha256(b"data").hexdigest()
    assert files[0].local_path == ready.path / "ticks-01.bin"
    receipt = result.to_receipt()
    # Receipt is plain JSON data and re-verifies the files before hand-off.
    encoded_receipt = json.dumps(receipt, sort_keys=True)
    decoded_receipt = json.loads(encoded_receipt)
    assert decoded_receipt["schema_version"] == 1
    assert decoded_receipt["kind"] == "drive_historical_data_fetch"
    assert decoded_receipt["complete"] is True
    assert decoded_receipt["fetched_sessions"][0]["session"] == day
    assert decoded_receipt["files"][0]["sha256"] == hashlib.sha256(b"data").hexdigest()
    assert decoded_receipt["files"][0]["local_path"] == str(ready.path / "ticks-01.bin")
    assert decoded_receipt["failed_sessions"] == []
    assert decoded_receipt["retryable_sessions"] == []
    assert seen["sessions"] == (day,)
    assert seen["stop_on_error"] is False


def test_fetch_only_reports_gaps_without_running_replay(monkeypatch, tmp_path):
    day1, day2 = "2026-12-15", "2026-12-16"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day1, "drive", False, False),
        SessionSource(day2, "drive", False, False),
    ))
    ready = PreparedSession(day1, "drive", tmp_path / "verified", 1, 100)
    report = PreparationReport((ready,), ((day2, "drive: ArchiveIntegrityError"),), day1)
    monkeypatch.setattr(module, "prepare_historical_replay", lambda *a, **k: report)

    # The facade has no replay/scanner dependency or execution hook.
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    assert not result.complete
    assert result.fetched_sessions == (ready,)
    assert result.failed_sessions == ((day2, "drive: ArchiveIntegrityError"),)


def test_fetch_only_rejects_unsafe_instrument_before_drive_access(monkeypatch, tmp_path):
    def forbidden(**kwargs):
        raise AssertionError("Drive discovery must not run")

    monkeypatch.setattr(module, "discover_drive_sessions", forbidden)
    with pytest.raises(ValueError, match="instrument"):
        module.fetch_drive_historical_data(
            cache_root=tmp_path / "cache", guard=lambda: True,
            instrument="../SENSEX",
        )


def test_fetch_only_accepts_operator_selected_instrument(monkeypatch, tmp_path):
    day = "2026-12-16"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, 128)
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
        instrument="FINNIFTY", start=day, end=day,
    )
    assert result.complete
    assert result.instrument == "FINNIFTY"


def test_file_inventory_rechecks_bytes_and_rejects_post_fetch_tampering(monkeypatch, tmp_path):
    day = "2026-12-16"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, 4)
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    payload = b"good"
    manifest = {"version": 1, "session": day, "parts": [
        {"name": "ticks.bin", "bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest()},
    ]}
    (ready.path / "manifest.json").write_text(json.dumps(manifest))
    (ready.path / "ticks.bin").write_bytes(payload)
    assert len(result.files) == 1
    with result._cache._lock():
        with pytest.raises(CacheBusy):
            _ = result.files
    (ready.path / "ticks.bin").write_bytes(b"evil")
    with pytest.raises(ValueError, match="size|checksum"):
        _ = result.files



def test_file_inventory_rejects_unlisted_files_and_non_regular_entries(monkeypatch, tmp_path):
    day = "2026-12-16"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, 4)
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    payload = b"good"
    manifest = {"version": 1, "session": day, "parts": [
        {"name": "ticks.bin", "bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest()},
    ]}
    (ready.path / "manifest.json").write_text(json.dumps(manifest))
    (ready.path / "ticks.bin").write_bytes(payload)

    (ready.path / "unlisted.bin").write_bytes(b"not in manifest")
    with pytest.raises(ValueError, match="inventory mismatch"):
        _ = result.files

    (ready.path / "unlisted.bin").unlink()
    (ready.path / "nested").mkdir()
    with pytest.raises(ValueError, match="inventory mismatch|regular file"):
        _ = result.files



def test_file_inventory_rejects_oversized_manifest_before_reading_parts(monkeypatch, tmp_path):
    day = "2026-12-16"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, 4)
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_bytes(b" " * (1024 * 1024 + 1))
    with pytest.raises(ValueError, match="too large"):
        _ = result.files



def test_fetch_only_accepts_operator_selected_non_contiguous_sessions(monkeypatch, tmp_path):
    day1, day2, day3 = "2026-12-15", "2026-12-16", "2026-12-18"
    inventory = (
        SessionSource(day1, "drive", False, False),
        SessionSource(day2, "drive", False, False),
        SessionSource(day3, "drive", False, False),
    )
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: inventory)
    seen = {}

    def prepare(selected, **kwargs):
        seen["sessions"] = tuple(item.session for item in selected)
        return PreparationReport((), (), None)

    monkeypatch.setattr(module, "prepare_historical_replay", prepare)
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
        sessions=[day3, day1],
    )
    assert result.discovered_sessions == (day1, day2, day3)
    assert seen["sessions"] == (day1, day3)
    assert not result.complete


def test_fetch_only_rejects_ambiguous_or_invalid_session_selection(monkeypatch, tmp_path):
    def forbidden(**kwargs):
        raise AssertionError("validation must happen before Drive discovery")

    monkeypatch.setattr(module, "discover_drive_sessions", forbidden)
    common = {"cache_root": tmp_path / "cache", "guard": lambda: True}
    with pytest.raises(ValueError, match="either sessions"):
        module.fetch_drive_historical_data(**common, start="2026-12-15", sessions=["2026-12-16"])
    with pytest.raises(ValueError, match="duplicate"):
        module.fetch_drive_historical_data(**common, sessions=["2026-12-16", "2026-12-16"])
    with pytest.raises(ValueError):
        module.fetch_drive_historical_data(**common, sessions=["2026-02-30"])
    with pytest.raises(ValueError, match="start must be an ISO date"):
        module.fetch_drive_historical_data(**common, start="2026-02-30")
    with pytest.raises(ValueError, match="end must be an ISO date"):
        module.fetch_drive_historical_data(**common, end="2026/12/18")
    with pytest.raises(ValueError, match="start is after end"):
        module.fetch_drive_historical_data(
            **common, start="2026-12-18", end="2026-12-15"
        )



def test_fetch_only_reports_requested_dates_missing_from_drive(monkeypatch, tmp_path):
    present = "2026-12-15"
    requested_missing = "2026-12-18"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(present, "drive", False, False),
    ))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((), (), None),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
        sessions=[present, requested_missing],
    )
    assert not result.complete
    assert result.failed_sessions == (
        (requested_missing, "drive: requested session not discovered"),
    )
    assert result.retryable_sessions == ()
    receipt = result.to_receipt()
    assert receipt["retryable_sessions"] == []

def test_retryable_sessions_include_only_discovered_failures(monkeypatch, tmp_path):
    present_ok = "2026-12-15"
    present_failed = "2026-12-16"
    absent = "2026-12-18"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(present_ok, "drive", False, False),
        SessionSource(present_failed, "drive", False, False),
    ))
    ready = PreparedSession(present_ok, "drive", tmp_path / "verified", 1, 4)
    ready.path.mkdir()
    payload = b"data"
    manifest = {"version": 1, "session": present_ok, "parts": [
        {"name": "ticks.bin", "bytes": len(payload),
         "sha256": hashlib.sha256(payload).hexdigest()},
    ]}
    (ready.path / "manifest.json").write_text(json.dumps(manifest))
    (ready.path / "ticks.bin").write_bytes(payload)
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport(
            (ready,), ((present_failed, "drive: ArchiveIntegrityError"),), present_ok
        ),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
        sessions=[present_ok, present_failed, absent],
    )
    assert result.retryable_sessions == (present_failed,)
    receipt = result.to_receipt()
    assert receipt["retryable_sessions"] == [present_failed]
    # The absent date is reported as a gap but is not falsely advertised as retryable.
    assert receipt["failed_sessions"][-1] == {
        "session": absent, "reason": "drive: requested session not discovered"
    }




def test_batched_fetch_exposes_durable_continuation_sessions(monkeypatch, tmp_path):
    days = ("2026-12-14", "2026-12-15", "2026-12-16", "2026-12-17")
    inventory = tuple(SessionSource(day, "drive", False, False) for day in days)
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: inventory)
    # This test isolates batch-cursor semantics from the separately tested
    # on-disk checksum inventory implementation.
    monkeypatch.setattr(module.DriveDataFetchResult, "files", property(lambda self: ()))
    calls = []

    def prepare(selected, **kwargs):
        selected_days = tuple(item.session for item in selected)
        calls.append(selected_days)
        ready = tuple(
            PreparedSession(day, "drive", tmp_path / f"verified-{day}", 1, 100)
            for day in selected_days
        )
        return PreparationReport(ready, (), selected_days[-1] if selected_days else None)

    monkeypatch.setattr(module, "prepare_historical_replay", prepare)
    first = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True, batch_size=2,
    )
    assert calls[0] == days[:2]
    assert first.pending_sessions == days[2:]
    assert first.to_receipt()["pending_sessions"] == list(days[2:])
    assert first.complete is False

    # Persist the receipt cursor externally and feed it back as the next
    # explicit selection; no strategy or scanner behavior is involved.
    second = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
        sessions=first.to_receipt()["pending_sessions"], batch_size=2,
    )
    assert calls[1] == days[2:]
    assert second.pending_sessions == ()
    assert second.complete is True


def test_batch_size_must_be_positive_integer_before_drive_access(monkeypatch, tmp_path):
    def forbidden(**kwargs):
        raise AssertionError("invalid batch size must fail before Drive access")

    monkeypatch.setattr(module, "discover_drive_sessions", forbidden)
    common = {"cache_root": tmp_path / "cache", "guard": lambda: True}
    for invalid in (0, -1, True, 1.5):
        with pytest.raises(ValueError, match="batch_size"):
            module.fetch_drive_historical_data(**common, batch_size=invalid)


def test_receipt_has_per_session_progress_for_verified_failed_pending_and_missing(
    monkeypatch, tmp_path
):
    day1, day2, day3, absent = (
        "2026-12-14", "2026-12-15", "2026-12-16", "2026-12-18"
    )
    inventory = tuple(
        SessionSource(day, "drive", False, False) for day in (day1, day2, day3)
    )
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: inventory)
    monkeypatch.setattr(module.DriveDataFetchResult, "files", property(lambda self: ()))
    ready = PreparedSession(day1, "drive", tmp_path / "verified", 1, 10)
    monkeypatch.setattr(
        module,
        "prepare_historical_replay",
        lambda *a, **k: PreparationReport(
            (ready,), ((day2, "drive: ArchiveIntegrityError"),), day1
        ),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache",
        guard=lambda: True,
        sessions=[day1, day2, day3, absent],
        batch_size=2,
    )
    progress = result.to_receipt()["session_progress"]
    assert progress == [
        {"session": day1, "status": "verified", "retryable": False, "reason": None},
        {
            "session": day2,
            "status": "failed",
            "retryable": True,
            "reason": "drive: ArchiveIntegrityError",
        },
        {"session": day3, "status": "pending", "retryable": False, "reason": None},
        {
            "session": absent,
            "status": "unavailable",
            "retryable": False,
            "reason": "drive: requested session not discovered",
        },
    ]


def _seal_resume_receipt(receipt):
    unsigned = dict(receipt)
    unsigned.pop("receipt_sha256", None)
    receipt["receipt_sha256"] = hashlib.sha256(
        json.dumps(unsigned, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return receipt


def test_resume_receipt_returns_only_valid_pending_sessions():
    receipt = {
        "schema_version": 1,
        "kind": "drive_historical_data_fetch",
        "discovered_sessions": ["2026-12-14", "2026-12-15", "2026-12-16"],
        "pending_sessions": ["2026-12-15", "2026-12-16"],
        "session_progress": [
            {"session": "2026-12-14", "status": "verified", "retryable": False, "reason": None},
            {"session": "2026-12-15", "status": "failed", "retryable": True, "reason": "checksum"},
            {"session": "2026-12-16", "status": "pending", "retryable": False, "reason": None},
        ],
    }
    _seal_resume_receipt(receipt)
    assert module.resume_sessions_from_receipt(
        receipt, discovered_sessions=["2026-12-14", "2026-12-15", "2026-12-16", "2026-12-17"]
    ) == ("2026-12-15", "2026-12-16")


@pytest.mark.parametrize("mutation, message", [
    (lambda r: r.update(schema_version=99), "unsupported"),
    (lambda r: r.update(pending_sessions=["2026-12-14"]), "do not match"),
    (lambda r: r.update(pending_sessions=["2026-12-17"]), "not in its discovered"),
    (lambda r: r.update(pending_sessions=["2026-12-15", "2026-12-15"]), "duplicate"),
])
def test_resume_receipt_rejects_modified_or_inconsistent_cursor(mutation, message):
    receipt = {
        "schema_version": 1,
        "kind": "drive_historical_data_fetch",
        "discovered_sessions": ["2026-12-14", "2026-12-15"],
        "pending_sessions": ["2026-12-15"],
        "session_progress": [
            {"session": "2026-12-14", "status": "verified"},
            {"session": "2026-12-15", "status": "failed"},
        ],
    }
    _seal_resume_receipt(receipt)
    mutation(receipt)
    with pytest.raises(ValueError, match=message):
        module.resume_sessions_from_receipt(
            receipt, discovered_sessions=["2026-12-14", "2026-12-15", "2026-12-17"]
        )


def test_resume_receipt_rejects_progress_inventory_status_contradictions():
    base = {
        "schema_version": 1,
        "kind": "drive_historical_data_fetch",
        "discovered_sessions": ["2026-12-14"],
        "pending_sessions": [],
        "session_progress": [
            {"session": "2026-12-14", "status": "unavailable"},
        ],
    }
    _seal_resume_receipt(base)
    with pytest.raises(ValueError, match="discovered Drive date as unavailable"):
        module.resume_sessions_from_receipt(
            base, discovered_sessions=["2026-12-14"]
        )

    outside = {
        "schema_version": 1,
        "kind": "drive_historical_data_fetch",
        "discovered_sessions": ["2026-12-14"],
        "pending_sessions": [],
        "session_progress": [
            {"session": "2026-12-15", "status": "verified"},
        ],
    }
    _seal_resume_receipt(outside)
    with pytest.raises(ValueError, match="outside discovered inventory"):
        module.resume_sessions_from_receipt(
            outside, discovered_sessions=["2026-12-14"]
        )


def test_resume_receipt_rejects_pending_date_missing_from_current_drive():
    receipt = {
        "schema_version": 1,
        "kind": "drive_historical_data_fetch",
        "discovered_sessions": ["2026-12-14", "2026-12-15"],
        "pending_sessions": ["2026-12-15"],
        "session_progress": [
            {"session": "2026-12-14", "status": "verified"},
            {"session": "2026-12-15", "status": "pending"},
        ],
    }
    _seal_resume_receipt(receipt)
    with pytest.raises(ValueError, match="no longer present in Drive"):
        module.resume_sessions_from_receipt(
            receipt, discovered_sessions=["2026-12-14"]
        )


def test_resume_receipt_rejects_invalid_or_duplicate_progress_entries():
    receipt = {
        "schema_version": 1,
        "kind": "drive_historical_data_fetch",
        "discovered_sessions": ["2026-12-14"],
        "pending_sessions": [],
        "session_progress": [
            {"session": "2026-12-14", "status": "verified"},
            {"session": "2026-12-14", "status": "verified"},
        ],
    }
    _seal_resume_receipt(receipt)
    with pytest.raises(ValueError, match="duplicate"):
        module.resume_sessions_from_receipt(
            receipt, discovered_sessions=["2026-12-14"]
        )


def test_read_file_returns_opaque_verified_bytes_with_explicit_limit(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"operator-defined,opaque\\nbytes\\n"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    manifest = {"version": 1, "session": day, "parts": [{
        "name": "opaque.bin", "bytes": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
    }]}
    (ready.path / "manifest.json").write_text(json.dumps(manifest))
    (ready.path / "opaque.bin").write_bytes(payload)

    assert result.read_file(session=day, name="opaque.bin", max_bytes=len(payload)) == payload
    with pytest.raises(ValueError, match="max_bytes"):
        result.read_file(session=day, name="opaque.bin", max_bytes=0)
    with pytest.raises(ValueError, match="caller limit"):
        result.read_file(session=day, name="opaque.bin", max_bytes=len(payload) - 1)
    with pytest.raises(ArchiveIntegrityError, match="not listed"):
        result.read_file(session=day, name="invented.csv", max_bytes=1024)


def test_read_file_rejects_tampered_bytes_and_path_traversal(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"original"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    manifest = {"version": 1, "session": day, "parts": [{
        "name": "opaque.bin", "bytes": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
    }]}
    (ready.path / "manifest.json").write_text(json.dumps(manifest))
    (ready.path / "opaque.bin").write_bytes(payload)

    with pytest.raises(ValueError, match="manifest-listed"):
        result.read_file(session=day, name="../opaque.bin", max_bytes=1024)
    (ready.path / "opaque.bin").write_bytes(b"tampered")
    with pytest.raises(ValueError, match="checksum|size"):
        result.read_file(session=day, name="opaque.bin", max_bytes=1024)


def test_read_files_returns_operator_selected_verified_payloads_in_order(monkeypatch, tmp_path):
    day1, day2 = "2026-12-16", "2026-12-17"
    payloads = {(day1, "a.bin"): b"alpha", (day2, "b.bin"): b"bravo!!"}
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day1, "drive", False, False),
        SessionSource(day2, "drive", False, False),
    ))
    ready = tuple(
        PreparedSession(day, "drive", tmp_path / day, 1, len(payload))
        for (day, _), payload in payloads.items()
    )
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport(ready, (), day2),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    for session in ready:
        session.path.mkdir()
        parts = []
        for (day, name), payload in payloads.items():
            if day != session.session:
                continue
            (session.path / name).write_bytes(payload)
            parts.append({
                "name": name, "bytes": len(payload),
                "sha256": hashlib.sha256(payload).hexdigest(),
            })
        (session.path / "manifest.json").write_text(json.dumps({
            "version": 1, "session": session.session, "parts": parts,
        }))

    selected = [(day2, "b.bin"), (day1, "a.bin")]
    output = result.read_files(
        selections=selected, max_file_bytes=16, max_total_bytes=12,
    )
    assert [(item.session, item.name, data) for item, data in output] == [
        (day2, "b.bin", b"bravo!!"), (day1, "a.bin", b"alpha"),
    ]


def test_read_files_rejects_duplicates_unknown_files_and_size_budgets(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"payload"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": [{
            "name": "data.bin", "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }],
    }))
    (ready.path / "data.bin").write_bytes(payload)

    with pytest.raises(ValueError, match="duplicate"):
        result.read_files(
            selections=[(day, "data.bin"), (day, "data.bin")],
            max_file_bytes=10, max_total_bytes=20,
        )
    with pytest.raises(KeyError, match="not listed"):
        result.read_files(
            selections=[(day, "missing.bin")],
            max_file_bytes=10, max_total_bytes=20,
        )
    with pytest.raises(ValueError, match="per-file limit"):
        result.read_files(
            selections=[(day, "data.bin")],
            max_file_bytes=3, max_total_bytes=20,
        )
    with pytest.raises(ValueError, match="aggregate limit"):
        result.read_files(
            selections=[(day, "data.bin")],
            max_file_bytes=10, max_total_bytes=3,
        )


def test_read_files_requires_explicit_positive_limits(monkeypatch, tmp_path):
    day = "2026-12-16"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 0, 0)
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    for kwargs in (
        {"max_file_bytes": 0, "max_total_bytes": 10},
        {"max_file_bytes": 10, "max_total_bytes": 0},
        {"max_file_bytes": True, "max_total_bytes": 10},
    ):
        with pytest.raises(ValueError):
            result.read_files(selections=[(day, "x.bin")], **kwargs)


def test_stream_file_to_writes_bounded_chunks_and_returns_verified_size(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"0123456789abcdef"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": [{
            "name": "ticks.bin", "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }],
    }))
    (ready.path / "ticks.bin").write_bytes(payload)

    destination = io.BytesIO()
    written = result.stream_file_to(
        session=day, name="ticks.bin", destination=destination,
        max_bytes=32, chunk_bytes=3,
    )
    assert written == len(payload)
    assert destination.getvalue() == payload


def test_stream_file_to_rejects_limits_and_short_writes(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"stream-me"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": [{
            "name": "ticks.bin", "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }],
    }))
    (ready.path / "ticks.bin").write_bytes(payload)

    with pytest.raises(ValueError, match="caller limit"):
        result.stream_file_to(
            session=day, name="ticks.bin", destination=io.BytesIO(),
            max_bytes=3, chunk_bytes=2,
        )
    # chunk_bytes is a per-read upper bound, independent of the caller's
    # total-file max_bytes cap. A larger chunk setting is still bounded by
    # the actual remaining file length.
    destination = io.BytesIO()
    assert result.stream_file_to(
        session=day, name="ticks.bin", destination=destination,
        max_bytes=16, chunk_bytes=17,
    ) == len(payload)
    assert destination.getvalue() == payload
    with pytest.raises(ValueError, match="chunk_bytes"):
        result.stream_file_to(
            session=day, name="ticks.bin", destination=io.BytesIO(),
            max_bytes=16, chunk_bytes=0,
        )
    with pytest.raises(OSError, match="short binary write"):
        result.stream_file_to(
            session=day, name="ticks.bin", destination=type("ShortWriter", (), {
                "write": lambda self, data: 0,
            })(),
            max_bytes=16, chunk_bytes=2,
        )


def test_resume_stream_file_to_verifies_prefix_and_completes_transfer(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"0123456789abcdef"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": [{
            "name": "ticks.bin", "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }],
    }))
    (ready.path / "ticks.bin").write_bytes(payload)

    destination = io.BytesIO(payload[:7])
    copied = result.resume_stream_file_to(
        session=day, name="ticks.bin", destination=destination,
        max_bytes=32, chunk_bytes=3,
    )
    assert copied == len(payload)
    assert destination.getvalue() == payload


def test_resume_stream_file_to_rejects_corrupt_or_oversized_partial(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"resume-safely"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": [{
            "name": "ticks.bin", "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }],
    }))
    (ready.path / "ticks.bin").write_bytes(payload)

    corrupt = io.BytesIO(b"wrong")
    with pytest.raises(ValueError, match="does not match"):
        result.resume_stream_file_to(
            session=day, name="ticks.bin", destination=corrupt,
            max_bytes=32, chunk_bytes=2,
        )
    assert corrupt.getvalue() == b"wrong"

    oversized = io.BytesIO(payload + b"x")
    with pytest.raises(ValueError, match="length"):
        result.resume_stream_file_to(
            session=day, name="ticks.bin", destination=oversized,
            max_bytes=32, chunk_bytes=2,
        )


def test_transfer_plan_is_portable_ordered_and_validated_against_inventory(monkeypatch, tmp_path):
    day1, day2 = "2026-12-16", "2026-12-17"
    payloads = {(day1, "a.bin"): b"alpha", (day2, "b.bin"): b"bravo"}
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: tuple(
        SessionSource(day, "drive", False, False) for day in (day1, day2)
    ))
    ready = tuple(
        PreparedSession(day, "drive", tmp_path / day, 1, len(payload))
        for (day, _), payload in payloads.items()
    )
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport(ready, (), day2),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    for session in ready:
        session.path.mkdir()
        parts = []
        for (day, name), payload in payloads.items():
            if day == session.session:
                (session.path / name).write_bytes(payload)
                parts.append({
                    "name": name, "bytes": len(payload),
                    "sha256": hashlib.sha256(payload).hexdigest(),
                })
        (session.path / "manifest.json").write_text(json.dumps({
            "version": 1, "session": session.session, "parts": parts,
        }))

    selections = [(day2, "b.bin"), (day1, "a.bin")]
    plan = result.create_transfer_plan(
        selections=selections, max_file_bytes=10, max_total_bytes=10,
    )
    resolved = result.validate_transfer_plan(plan)
    assert [(item.session, item.name) for item in resolved] == selections
    assert plan["total_bytes"] == 10
    assert plan["plan_sha256"] == result.create_transfer_plan(
        selections=selections, max_file_bytes=10, max_total_bytes=10,
    )["plan_sha256"]


def test_transfer_plan_rejects_tampering_and_changed_inventory(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"original"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    manifest_path = ready.path / "manifest.json"
    data_path = ready.path / "ticks.bin"
    def publish(data):
        data_path.write_bytes(data)
        manifest_path.write_text(json.dumps({
            "version": 1, "session": day, "parts": [{
                "name": "ticks.bin", "bytes": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
            }],
        }))
    publish(payload)
    plan = result.create_transfer_plan(
        selections=[(day, "ticks.bin")],
        max_file_bytes=32, max_total_bytes=32,
    )

    edited = dict(plan)
    edited["total_bytes"] = 1
    with pytest.raises(ValueError, match="digest"):
        result.validate_transfer_plan(edited)

    publish(b"changed")
    with pytest.raises(ValueError, match="fingerprint changed"):
        result.validate_transfer_plan(plan)


def test_execute_transfer_plan_streams_in_plan_order_and_returns_receipt(monkeypatch, tmp_path):
    day1, day2 = "2026-12-16", "2026-12-17"
    payloads = {(day1, "a.bin"): b"alpha", (day2, "b.bin"): b"bravo"}
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: tuple(
        SessionSource(day, "drive", False, False) for day in (day1, day2)
    ))
    ready = tuple(
        PreparedSession(day, "drive", tmp_path / day, 1, len(payload))
        for (day, _), payload in payloads.items()
    )
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport(ready, (), day2),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    for session in ready:
        session.path.mkdir()
        parts = []
        for (day, name), payload in payloads.items():
            if day == session.session:
                (session.path / name).write_bytes(payload)
                parts.append({
                    "name": name, "bytes": len(payload),
                    "sha256": hashlib.sha256(payload).hexdigest(),
                })
        (session.path / "manifest.json").write_text(json.dumps({
            "version": 1, "session": session.session, "parts": parts,
        }))

    selections = [(day2, "b.bin"), (day1, "a.bin")]
    plan = result.create_transfer_plan(
        selections=selections, max_file_bytes=16, max_total_bytes=16,
    )
    destinations = {key: io.BytesIO() for key in selections}
    receipt = result.execute_transfer_plan(
        plan=plan, destinations=destinations, chunk_bytes=2,
        lock_root=tmp_path / "transfer-locks",
    )

    assert receipt["complete"] is True
    assert receipt["plan_sha256"] == plan["plan_sha256"]
    assert [entry["status"] for entry in receipt["files"]] == ["verified", "verified"]
    assert [destinations[key].getvalue() for key in selections] == [b"bravo", b"alpha"]


def test_execute_transfer_plan_stops_on_failure_and_marks_remaining_pending(monkeypatch, tmp_path):
    day1, day2 = "2026-12-16", "2026-12-17"
    payloads = {(day1, "a.bin"): b"alpha", (day2, "b.bin"): b"bravo"}
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: tuple(
        SessionSource(day, "drive", False, False) for day in (day1, day2)
    ))
    ready = tuple(
        PreparedSession(day, "drive", tmp_path / day, 1, len(payload))
        for (day, _), payload in payloads.items()
    )
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport(ready, (), day2),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    for session in ready:
        session.path.mkdir()
        parts = []
        for (day, name), payload in payloads.items():
            if day == session.session:
                (session.path / name).write_bytes(payload)
                parts.append({
                    "name": name, "bytes": len(payload),
                    "sha256": hashlib.sha256(payload).hexdigest(),
                })
        (session.path / "manifest.json").write_text(json.dumps({
            "version": 1, "session": session.session, "parts": parts,
        }))

    selections = [(day1, "a.bin"), (day2, "b.bin")]
    plan = result.create_transfer_plan(
        selections=selections, max_file_bytes=16, max_total_bytes=16,
    )
    class BrokenTarget(io.BytesIO):
        def write(self, data):
            raise OSError("destination unavailable")

    destinations = {
        selections[0]: BrokenTarget(),
        selections[1]: io.BytesIO(),
    }
    receipt = result.execute_transfer_plan(
        plan=plan, destinations=destinations, chunk_bytes=2,
        lock_root=tmp_path / "transfer-locks",
    )

    assert receipt["complete"] is False
    assert [entry["status"] for entry in receipt["files"]] == ["failed", "pending"]
    assert destinations[selections[1]].getvalue() == b""


def test_execute_transfer_plan_requires_exact_destination_mapping(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"payload"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": [{
            "name": "data.bin", "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }],
    }))
    (ready.path / "data.bin").write_bytes(payload)
    plan = result.create_transfer_plan(
        selections=[(day, "data.bin")], max_file_bytes=16, max_total_bytes=16,
    )

    with pytest.raises(ValueError, match="destination mapping mismatch"):
        result.execute_transfer_plan(plan=plan, destinations={}, lock_root=tmp_path / "transfer-locks")


def test_saved_execution_receipt_validates_and_resumes_partial_transfer(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"alpha-payload"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": [{
            "name": "data.bin", "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }],
    }))
    (ready.path / "data.bin").write_bytes(payload)
    key = (day, "data.bin")
    plan = result.create_transfer_plan(
        selections=[key], max_file_bytes=32, max_total_bytes=32,
    )

    class InterruptAfterPrefix(io.BytesIO):
        def __init__(self):
            super().__init__()
            self.calls = 0

        def write(self, data):
            self.calls += 1
            if self.calls > 1:
                raise OSError("simulated interruption")
            return super().write(data)

    interrupted = InterruptAfterPrefix()
    failed = result.execute_transfer_plan(
        plan=plan, destinations={key: interrupted}, chunk_bytes=3,
        lock_root=tmp_path / "transfer-locks",
    )
    assert failed["complete"] is False
    assert failed["files"][0]["status"] == "failed"
    assert failed["files"][0]["bytes_present"] == 3
    assert result.validate_transfer_execution_receipt(
        plan=plan, receipt=failed,
    )[0]["status"] == "failed"

    resumed_target = io.BytesIO(interrupted.getvalue())
    resumed = result.execute_transfer_plan(
        plan=plan, destinations={key: resumed_target}, chunk_bytes=2,
        lock_root=tmp_path / "transfer-locks",
        prior_receipt=failed,
    )
    assert resumed["complete"] is True
    assert resumed["files"][0]["status"] == "verified"
    assert resumed_target.getvalue() == payload


def test_execution_receipt_rejects_tampering_and_wrong_plan(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"receipt-check"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": [{
            "name": "data.bin", "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }],
    }))
    (ready.path / "data.bin").write_bytes(payload)
    key = (day, "data.bin")
    plan = result.create_transfer_plan(
        selections=[key], max_file_bytes=32, max_total_bytes=32,
    )
    receipt = result.execute_transfer_plan(
        plan=plan, destinations={key: io.BytesIO()}, chunk_bytes=4,
        lock_root=tmp_path / "transfer-locks",
    )

    edited = json.loads(json.dumps(receipt))
    edited["files"][0]["bytes_present"] = 1
    with pytest.raises(ValueError, match="invalid verified"):
        result.validate_transfer_execution_receipt(plan=plan, receipt=edited)

    other_plan = result.create_transfer_plan(
        selections=[key], max_file_bytes=64, max_total_bytes=64,
    )
    with pytest.raises(ValueError, match="different transfer plan"):
        result.validate_transfer_execution_receipt(plan=other_plan, receipt=receipt)



def test_transfer_target_locks_are_exclusive_and_released_after_exit(tmp_path):
    key = ("2026-12-16", "ticks.bin")
    lock_root = tmp_path / "transfer-locks"

    target = io.BytesIO()
    with module._locked_transfer_targets(lock_root, [(key[0], key[1], target)]):
        with pytest.raises(BlockingIOError):
            with module._locked_transfer_targets(lock_root, [(key[0], key[1], target)]):
                pass

    # The OS lock is released when the owning scope closes its descriptor;
    # the persistent lock file is intentionally reused, never unlinked.
    with module._locked_transfer_targets(lock_root, [(key[0], key[1], target)]):
        assert list(lock_root.glob("*.lock"))

    # Independently opened handles for one path resolve to the same inode lock.
    shared_path = tmp_path / "shared-target.bin"
    shared_path.write_bytes(b"")
    with shared_path.open("r+b") as first:
        with module._locked_transfer_targets(lock_root, [(key[0], key[1], first)]):
            with shared_path.open("r+b") as second:
                with pytest.raises(BlockingIOError):
                    with module._locked_transfer_targets(lock_root, [(key[0], key[1], second)]):
                        pass

    # Atomic publishers lock the final path; a normal file-handle transfer
    # opened on that path must contend on the same path identity.
    with module._locked_transfer_targets(lock_root, [(key[0], key[1], shared_path)]):
        with shared_path.open("r+b") as handle:
            with pytest.raises(BlockingIOError):
                with module._locked_transfer_targets(lock_root, [(key[0], key[1], handle)]):
                    pass



def test_publish_verified_file_atomically_publishes_only_manifest_match(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"atomic-publish-payload"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": [{
            "name": "ticks.bin", "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }],
    }))
    (ready.path / "ticks.bin").write_bytes(payload)

    output_dir = tmp_path / "output"
    output_dir.mkdir()
    staged = output_dir / ".ticks.bin.partial"
    destination = output_dir / "ticks.bin"
    staged.write_bytes(payload)

    published = result.publish_verified_file(
        session=day, name="ticks.bin", staged_path=staged,
        destination_path=destination, lock_root=tmp_path / "publish-locks",
        max_bytes=64, chunk_bytes=4,
    )
    assert published == destination
    assert destination.read_bytes() == payload
    assert not staged.exists()


def test_publish_verified_file_rejects_bad_stage_and_preserves_existing(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"expected-payload"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": [{
            "name": "ticks.bin", "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }],
    }))
    (ready.path / "ticks.bin").write_bytes(payload)

    output_dir = tmp_path / "output"
    output_dir.mkdir()
    staged = output_dir / ".ticks.bin.partial"
    destination = output_dir / "ticks.bin"
    staged.write_bytes(b"tampered-payload")
    destination.write_bytes(b"keep-existing")

    with pytest.raises(FileExistsError):
        result.publish_verified_file(
            session=day, name="ticks.bin", staged_path=staged,
            destination_path=destination, lock_root=tmp_path / "publish-locks",
            max_bytes=64,
        )
    assert destination.read_bytes() == b"keep-existing"
    assert staged.read_bytes() == b"tampered-payload"

    with pytest.raises(ValueError, match="checksum"):
        result.publish_verified_file(
            session=day, name="ticks.bin", staged_path=staged,
            destination_path=destination, lock_root=tmp_path / "publish-locks",
            max_bytes=64, replace=True,
        )
    assert destination.read_bytes() == b"keep-existing"


def test_publish_verified_file_explicit_replace_is_atomic_after_verification(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"new-verified-content"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": [{
            "name": "ticks.bin", "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }],
    }))
    (ready.path / "ticks.bin").write_bytes(payload)

    output_dir = tmp_path / "output"
    output_dir.mkdir()
    staged = output_dir / ".ticks.bin.partial"
    destination = output_dir / "ticks.bin"
    staged.write_bytes(payload)
    destination.write_bytes(b"old-content")

    result.publish_verified_file(
        session=day, name="ticks.bin", staged_path=staged,
        destination_path=destination, lock_root=tmp_path / "publish-locks",
        max_bytes=64, replace=True,
    )
    assert destination.read_bytes() == payload
    assert not staged.exists()



def test_reconcile_published_files_reports_verified_missing_and_mismatch(monkeypatch, tmp_path):
    day = "2026-12-16"
    payloads = {"good.bin": b"verified-bytes", "bad.bin": b"expected-bad"}
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    total = sum(map(len, payloads.values()))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 2, total)
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    parts = []
    for name, payload in payloads.items():
        (ready.path / name).write_bytes(payload)
        parts.append({
            "name": name, "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        })
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": parts,
    }))
    keys = [(day, name) for name in payloads]
    plan = result.create_transfer_plan(
        selections=keys, max_file_bytes=64, max_total_bytes=128,
    )
    output = tmp_path / "published"
    output.mkdir()
    good = output / "good.bin"
    bad = output / "bad.bin"
    absent = output / "absent.bin"
    good.write_bytes(payloads["good.bin"])
    bad.write_bytes(b"tampered")
    destinations = {keys[0]: good, keys[1]: bad}
    receipt = result.reconcile_published_files(
        plan=plan, destinations=destinations,
        lock_root=tmp_path / "reconcile-locks", chunk_bytes=3,
    )
    assert receipt["complete"] is False
    assert [entry["status"] for entry in receipt["files"]] == ["verified", "mismatch"]
    assert receipt["files"][0]["bytes_present"] == len(payloads["good.bin"])
    assert "SHA-256" in receipt["files"][1]["error"]

    destinations[keys[1]] = absent
    missing = result.reconcile_published_files(
        plan=plan, destinations=destinations,
        lock_root=tmp_path / "reconcile-locks",
    )
    assert [entry["status"] for entry in missing["files"]] == ["verified", "missing"]


def test_reconcile_published_files_rejects_wrong_mapping_and_symlink(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"symlink-target"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": [{
            "name": "data.bin", "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }],
    }))
    (ready.path / "data.bin").write_bytes(payload)
    key = (day, "data.bin")
    plan = result.create_transfer_plan(
        selections=[key], max_file_bytes=64, max_total_bytes=64,
    )
    with pytest.raises(ValueError, match="destination mapping mismatch"):
        result.reconcile_published_files(
            plan=plan, destinations={}, lock_root=tmp_path / "locks",
        )

    target = tmp_path / "actual.bin"
    target.write_bytes(payload)
    link = tmp_path / "linked.bin"
    link.symlink_to(target)
    receipt = result.reconcile_published_files(
        plan=plan, destinations={key: link}, lock_root=tmp_path / "locks",
    )
    assert receipt["complete"] is False
    assert receipt["files"][0]["status"] == "mismatch"
    assert "symlink" in receipt["files"][0]["error"]




def test_publication_batch_commit_is_atomic_and_requires_complete_audit(monkeypatch, tmp_path):
    day = "2026-12-16"
    payloads = {"one.bin": b"first-batch-part", "two.bin": b"second-batch-part"}
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 2,
                            sum(len(value) for value in payloads.values()))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    parts = []
    for name, payload in payloads.items():
        (ready.path / name).write_bytes(payload)
        parts.append({"name": name, "bytes": len(payload),
                      "sha256": hashlib.sha256(payload).hexdigest()})
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": parts,
    }))
    keys = [(day, name) for name in payloads]
    plan = result.create_transfer_plan(
        selections=keys, max_file_bytes=64, max_total_bytes=128,
    )
    output = tmp_path / "published"
    output.mkdir()
    destinations = {}
    for name, payload in payloads.items():
        path = output / name
        path.write_bytes(payload)
        destinations[(day, name)] = path

    marker = output / "BATCH-COMMITTED.json"
    committed = result.commit_publication_batch(
        plan=plan, destinations=destinations, receipt_path=marker,
        lock_root=tmp_path / "locks", chunk_bytes=3,
    )
    assert marker.exists()
    assert committed["committed_files"] == 2
    assert committed["total_bytes"] == sum(map(len, payloads.values()))
    assert result.validate_publication_batch_commit(
        plan=plan, receipt=json.loads(marker.read_text()),
    )["plan_sha256"] == plan["plan_sha256"]
    with pytest.raises(FileExistsError):
        result.commit_publication_batch(
            plan=plan, destinations=destinations, receipt_path=marker,
            lock_root=tmp_path / "locks",
        )

    # A changed output cannot produce or replace a commit marker.
    marker.unlink()
    destinations[keys[1]].write_bytes(b"tampered")
    with pytest.raises(ValueError, match="incomplete publication batch"):
        result.commit_publication_batch(
            plan=plan, destinations=destinations, receipt_path=marker,
            lock_root=tmp_path / "locks",
        )
    assert not marker.exists()



def test_publication_batch_no_replace_is_race_safe(monkeypatch, tmp_path):
    # Simulate a non-cooperating process creating the marker after the
    # preflight exists() check but before publication.
    target = tmp_path / "COMMITTED.json"
    original_link = module.os.link

    def competing_create(source, destination, *, follow_symlinks=True):
        target.write_text("external-writer")
        return original_link(source, destination, follow_symlinks=follow_symlinks)

    monkeypatch.setattr(module.os, "link", competing_create)
    # Exercise the publication primitive in isolation with a minimal fake
    # result whose reconciliation is already complete.
    class CompleteResult:
        def reconcile_published_files(self, **kwargs):
            return {
                "complete": True,
                "plan_sha256": "a" * 64,
                "files": [{
                    "session": "2026-12-16", "name": "ticks.bin",
                    "bytes": 4, "sha256": "b" * 64,
                    "destination_path": str(tmp_path / "ticks.bin"),
                    "status": "verified", "bytes_present": 4, "error": None,
                }],
            }

    result = CompleteResult()
    # Bind the real method so the test isolates no-clobber publication.
    result.commit_publication_batch = module.DriveDataFetchResult.commit_publication_batch.__get__(
        result, CompleteResult,
    )
    # Supply the plan validator expected by the method's receipt validation
    # only after publication; here the race must fail before that point.
    with pytest.raises(FileExistsError):
        result.commit_publication_batch(
            plan={}, destinations={}, receipt_path=target,
            lock_root=tmp_path / "locks",
        )
    assert target.read_text() == "external-writer"


def test_publication_batch_commit_receipt_rejects_wrong_plan(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"batch-plan-binding"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": [{
            "name": "data.bin", "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }],
    }))
    (ready.path / "data.bin").write_bytes(payload)
    key = (day, "data.bin")
    plan = result.create_transfer_plan(
        selections=[key], max_file_bytes=64, max_total_bytes=64,
    )
    output = tmp_path / "data.bin"
    output.write_bytes(payload)
    receipt = result.commit_publication_batch(
        plan=plan, destinations={key: output},
        receipt_path=tmp_path / "COMMITTED.json",
        lock_root=tmp_path / "locks",
    )
    other_plan = result.create_transfer_plan(
        selections=[key], max_file_bytes=128, max_total_bytes=128,
    )
    with pytest.raises(ValueError, match="different transfer plan"):
        result.validate_publication_batch_commit(plan=other_plan, receipt=receipt)



def test_publication_snapshot_verification_rechecks_live_files_and_paths(monkeypatch, tmp_path):
    day = "2026-12-16"
    payloads = {"part-a.bin": b"snapshot-part-a", "part-b.bin": b"snapshot-part-b"}
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 2,
                            sum(len(data) for data in payloads.values()))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    parts = []
    for name, data in payloads.items():
        (ready.path / name).write_bytes(data)
        parts.append({"name": name, "bytes": len(data),
                      "sha256": hashlib.sha256(data).hexdigest()})
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": parts,
    }))
    keys = [(day, name) for name in payloads]
    plan = result.create_transfer_plan(
        selections=keys, max_file_bytes=64, max_total_bytes=128,
    )
    output = tmp_path / "snapshot-output"
    output.mkdir()
    destinations = {}
    for name, data in payloads.items():
        path = output / name
        path.write_bytes(data)
        destinations[(day, name)] = path

    snapshot = result.commit_publication_batch(
        plan=plan, destinations=destinations,
        receipt_path=output / "SNAPSHOT.json",
        lock_root=tmp_path / "locks",
    )
    verified = result.verify_publication_batch_snapshot(
        plan=plan, snapshot=snapshot, destinations=destinations,
        lock_root=tmp_path / "locks", chunk_bytes=2,
    )
    assert verified["matches_snapshot"] is True
    assert all(row["status"] == "verified"
               for row in verified["reconciliation"]["files"])

    # A persisted commit is historical evidence only; current bytes are hashed again.
    destinations[keys[1]].write_bytes(b"modified-after-snapshot")
    changed = result.verify_publication_batch_snapshot(
        plan=plan, snapshot=snapshot, destinations=destinations,
        lock_root=tmp_path / "locks", chunk_bytes=2,
    )
    assert changed["matches_snapshot"] is False
    assert changed["reconciliation"]["files"][1]["status"] == "mismatch"

    redirected = dict(destinations)
    redirected[keys[0]] = output / "renamed-destination.bin"
    with pytest.raises(ValueError, match="differs from committed snapshot"):
        result.verify_publication_batch_snapshot(
            plan=plan, snapshot=snapshot, destinations=redirected,
            lock_root=tmp_path / "locks",
        )


def test_publication_receipt_validation_and_restart_reconciliation(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"durable-publication-receipt"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": [{
            "name": "ticks.bin", "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }],
    }))
    (ready.path / "ticks.bin").write_bytes(payload)
    key = (day, "ticks.bin")
    plan = result.create_transfer_plan(
        selections=[key], max_file_bytes=64, max_total_bytes=64,
    )
    output = tmp_path / "published.bin"
    output.write_bytes(payload)
    destinations = {key: output}

    first = result.reconcile_published_files(
        plan=plan, destinations=destinations, lock_root=tmp_path / "locks",
    )
    assert first["complete"] is True
    validated = result.validate_publication_reconciliation_receipt(
        plan=plan, receipt=first,
    )
    assert validated[0]["status"] == "verified"

    # A persisted receipt is checked structurally, but the actual file is
    # re-opened and hashed again; the old "verified" claim is not trusted.
    output.write_bytes(b"changed-after-receipt")
    second = result.reconcile_published_files(
        plan=plan, destinations=destinations, lock_root=tmp_path / "locks",
        prior_receipt=first,
    )
    assert second["complete"] is False
    assert second["files"][0]["status"] == "mismatch"

    edited = json.loads(json.dumps(first))
    edited["files"][0]["destination_path"] = "relative/path.bin"
    with pytest.raises(ValueError, match="absolute path"):
        result.validate_publication_reconciliation_receipt(plan=plan, receipt=edited)

    other_plan = result.create_transfer_plan(
        selections=[key], max_file_bytes=128, max_total_bytes=128,
    )
    with pytest.raises(ValueError, match="different plan"):
        result.validate_publication_reconciliation_receipt(plan=other_plan, receipt=first)


def test_reconciliation_rejects_symlinked_parent_and_aliased_destinations(monkeypatch, tmp_path):
    day = "2026-12-16"
    payloads = {"one.bin": b"one", "two.bin": b"two"}
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 2, 6)
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    parts = []
    for name, data in payloads.items():
        (ready.path / name).write_bytes(data)
        parts.append({"name": name, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()})
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": parts,
    }))
    keys = [(day, name) for name in payloads]
    plan = result.create_transfer_plan(
        selections=keys, max_file_bytes=16, max_total_bytes=32,
    )

    actual_dir = tmp_path / "actual"
    actual_dir.mkdir()
    for name, data in payloads.items():
        (actual_dir / name).write_bytes(data)
    alias = tmp_path / "alias"
    alias.symlink_to(actual_dir, target_is_directory=True)
    symlink_result = result.reconcile_published_files(
        plan=plan,
        destinations={keys[0]: alias / "one.bin", keys[1]: actual_dir / "two.bin"},
        lock_root=tmp_path / "locks",
    )
    assert symlink_result["files"][0]["status"] == "mismatch"
    assert "symlink component" in symlink_result["files"][0]["error"]

    with pytest.raises(ValueError, match="distinct destination"):
        result.reconcile_published_files(
            plan=plan,
            destinations={keys[0]: actual_dir / "one.bin", keys[1]: actual_dir / "one.bin"},
            lock_root=tmp_path / "locks",
        )


def test_publication_snapshot_comparison_reports_added_removed_changed_unchanged(
    monkeypatch, tmp_path,
):
    day = "2026-12-16"
    payloads = {
        "a.bin": b"snapshot-a",
        "b.bin": b"snapshot-b",
        "c.bin": b"snapshot-c",
        "d.bin": b"snapshot-d",
    }
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(
        day, "drive", tmp_path / "verified", len(payloads),
        sum(len(data) for data in payloads.values()),
    )
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    parts = []
    for name, data in payloads.items():
        (ready.path / name).write_bytes(data)
        parts.append({
            "name": name, "bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
        })
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": parts,
    }))

    old_keys = [(day, name) for name in ("a.bin", "b.bin", "c.bin")]
    new_keys = [(day, name) for name in ("b.bin", "c.bin", "d.bin")]
    old_plan = result.create_transfer_plan(
        selections=old_keys, max_file_bytes=64, max_total_bytes=128,
    )
    new_plan = result.create_transfer_plan(
        selections=new_keys, max_file_bytes=64, max_total_bytes=128,
    )
    old_dir, new_dir = tmp_path / "old", tmp_path / "new"
    old_dir.mkdir()
    new_dir.mkdir()
    old_destinations = {}
    new_destinations = {}
    for key in old_keys:
        path = old_dir / key[1]
        path.write_bytes(payloads[key[1]])
        old_destinations[key] = path
    for key in new_keys:
        # b.bin moves to a different destination; c.bin remains unchanged.
        path = (new_dir if key[1] == "b.bin" else old_dir) / key[1]
        if not path.exists():
            path.write_bytes(payloads[key[1]])
        new_destinations[key] = path

    old_receipt = result.commit_publication_batch(
        plan=old_plan, destinations=old_destinations,
        receipt_path=old_dir / "COMMITTED.json",
        lock_root=tmp_path / "locks",
    )
    new_receipt = result.commit_publication_batch(
        plan=new_plan, destinations=new_destinations,
        receipt_path=new_dir / "COMMITTED.json",
        lock_root=tmp_path / "locks",
    )
    compared = result.compare_publication_snapshots(
        older_plan=old_plan, older_snapshot=old_receipt,
        newer_plan=new_plan, newer_snapshot=new_receipt,
    )
    assert compared["counts"] == {
        "added": 1, "removed": 1, "changed": 1, "unchanged": 1,
    }
    statuses = {entry["name"]: entry["status"] for entry in compared["changes"]}
    assert statuses == {
        "a.bin": "removed", "b.bin": "changed",
        "c.bin": "unchanged", "d.bin": "added",
    }
    assert compared["live_files_verified"] is False
    assert len(compared["comparison_sha256"]) == 64
    saved = json.loads(json.dumps(compared))
    validated = result.validate_publication_snapshot_comparison(
        older_plan=old_plan, older_snapshot=old_receipt,
        newer_plan=new_plan, newer_snapshot=new_receipt,
        comparison=saved,
    )
    assert validated == compared

    tampered = json.loads(json.dumps(compared))
    tampered["counts"]["added"] = 99
    with pytest.raises(ValueError, match="digest mismatch"):
        result.validate_publication_snapshot_comparison(
            older_plan=old_plan, older_snapshot=old_receipt,
            newer_plan=new_plan, newer_snapshot=new_receipt,
            comparison=tampered,
        )

    wrong_sources = dict(compared)
    wrong_sources["comparison_sha256"] = compared["comparison_sha256"]
    with pytest.raises(ValueError, match="different transfer plan|does not match"):
        result.validate_publication_snapshot_comparison(
            older_plan=new_plan, older_snapshot=old_receipt,
            newer_plan=new_plan, newer_snapshot=new_receipt,
            comparison=wrong_sources,
        )



def test_persisted_fetch_receipt_digest_and_live_result_binding(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"receipt-bound-data"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": [{
            "name": "data.bin", "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }],
    }))
    (ready.path / "data.bin").write_bytes(payload)

    receipt = json.loads(json.dumps(result.to_receipt()))
    assert len(receipt["receipt_sha256"]) == 64
    assert result.validate_fetch_receipt(receipt) == receipt

    tampered = json.loads(json.dumps(receipt))
    tampered["files"][0]["bytes"] += 1
    with pytest.raises(ValueError, match="digest mismatch"):
        result.validate_fetch_receipt(tampered)

    rehashed_edit = json.loads(json.dumps(receipt))
    rehashed_edit["instrument_cache_namespace"] = "OTHER"
    unsigned = {key: value for key, value in rehashed_edit.items()
                if key != "receipt_sha256"}
    rehashed_edit["receipt_sha256"] = hashlib.sha256(
        json.dumps(unsigned, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    with pytest.raises(ValueError, match="does not match current"):
        result.validate_fetch_receipt(rehashed_edit)

    (ready.path / "data.bin").write_bytes(b"changed-payload")
    with pytest.raises(ValueError, match="size|checksum"):
        result.validate_fetch_receipt(receipt)



def test_write_fetch_receipt_is_atomic_no_clobber_and_validated(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"persisted-receipt-payload"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": [{
            "name": "data.bin", "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }],
    }))
    (ready.path / "data.bin").write_bytes(payload)

    target = tmp_path / "handoff" / "fetch-receipt.json"
    target.parent.mkdir()
    written = result.write_fetch_receipt(target)
    saved = json.loads(target.read_text())
    assert saved == written
    assert result.validate_fetch_receipt(saved) == saved
    with pytest.raises(FileExistsError):
        result.write_fetch_receipt(target)

    changed = dict(saved)
    changed["complete"] = False
    with pytest.raises(ValueError, match="does not match current"):
        result.validate_fetch_receipt({
            **changed,
            "receipt_sha256": hashlib.sha256(
                json.dumps(
                    {key: value for key, value in changed.items()
                     if key != "receipt_sha256"},
                    sort_keys=True, separators=(",", ":"),
                ).encode("utf-8")
            ).hexdigest(),
        })

    replacement = result.write_fetch_receipt(target, replace=True)
    assert json.loads(target.read_text()) == replacement


def test_write_fetch_receipt_rejects_symlinked_path_and_invalid_replace(monkeypatch, tmp_path):
    day = "2026-12-16"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: ())
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((), (), None),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    with pytest.raises(TypeError, match="replace"):
        result.write_fetch_receipt(tmp_path / "receipt.json", replace=1)

    actual = tmp_path / "actual"
    actual.mkdir()
    link = tmp_path / "linked"
    link.symlink_to(actual, target_is_directory=True)
    with pytest.raises(ValueError, match="symlink component"):
        result.write_fetch_receipt(link / "receipt.json")



def test_load_fetch_receipt_bounded_duplicate_safe_and_live_bound(monkeypatch, tmp_path):
    day = "2026-12-16"
    payload = b"load-receipt-payload"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    ready = PreparedSession(day, "drive", tmp_path / "verified", 1, len(payload))
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((ready,), (), day),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    ready.path.mkdir()
    (ready.path / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day, "parts": [{
            "name": "data.bin", "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }],
    }))
    (ready.path / "data.bin").write_bytes(payload)

    target = tmp_path / "receipt.json"
    result.write_fetch_receipt(target)
    assert result.load_fetch_receipt(target) == result.to_receipt()
    with pytest.raises(ValueError, match="max_bytes"):
        result.load_fetch_receipt(target, max_bytes=8)

    target.write_text('{"a":1,"a":2}')
    with pytest.raises(ValueError, match="duplicate JSON keys"):
        result.load_fetch_receipt(target)

    actual = tmp_path / "actual.json"
    result.write_fetch_receipt(actual)
    link = tmp_path / "receipt-link.json"
    link.symlink_to(actual)
    with pytest.raises(ValueError, match="symlink component"):
        result.load_fetch_receipt(link)



def test_load_fetch_receipt_rejects_nonstandard_and_deep_json(tmp_path, monkeypatch):
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: ())
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((), (), None),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    target = tmp_path / "receipt.json"
    target.write_text('{"value":NaN}')
    with pytest.raises(ValueError, match="non-standard JSON constant"):
        result.load_fetch_receipt(target)

    target.write_text("[" * 2000 + "0" + "]" * 2000)
    with pytest.raises(ValueError, match="bounded UTF-8 JSON"):
        result.load_fetch_receipt(target)


def test_load_fetch_receipt_rejects_symlinked_ancestor(tmp_path, monkeypatch):
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: ())
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((), (), None),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    actual = tmp_path / "actual"
    actual.mkdir()
    receipt = actual / "receipt.json"
    result.write_fetch_receipt(receipt)
    alias = tmp_path / "alias"
    alias.symlink_to(actual, target_is_directory=True)
    with pytest.raises(ValueError, match="symlink component"):
        result.load_fetch_receipt(alias / "receipt.json")



def test_load_fetch_receipt_rejects_fifo_without_blocking(tmp_path, monkeypatch):
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: ())
    monkeypatch.setattr(
        module, "prepare_historical_replay",
        lambda *a, **k: PreparationReport((), (), None),
    )
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: True,
    )
    fifo = tmp_path / "receipt.fifo"
    os.mkfifo(fifo)
    with pytest.raises(ValueError, match="regular file"):
        result.load_fetch_receipt(fifo)


def test_fetch_result_exposes_descriptor_pinned_session_handoff(tmp_path):
    from app.backtesting.verified_replay_cache import VerifiedReplayCache

    day = "2026-12-16"
    cache = VerifiedReplayCache(tmp_path / "cache", min_free_bytes=0)

    def fetch(stage):
        payload = b"ticks"
        (stage / "ticks.bin").write_bytes(payload)
        (stage / "manifest.json").write_text(json.dumps({
            "version": 1,
            "session": day,
            "parts": [{
                "name": "ticks.bin",
                "bytes": len(payload),
                "sha256": hashlib.sha256(payload).hexdigest(),
            }],
        }))

    entry = cache.resolve("NIFTY-" + day, day, fetch)
    prepared = PreparedSession(day, "drive", entry.path, entry.part_count, entry.total_bytes)
    result = module.DriveDataFetchResult(
        instrument="NIFTY",
        discovered_sessions=(day,),
        preparation=PreparationReport((prepared,), (), day),
        _cache=cache,
    )

    with result.open_session(session=day) as verified:
        assert verified.read_part("ticks.bin", max_bytes=16) == b"ticks"
        # The exclusive cache lock remains held for the complete hand-off.
        with pytest.raises(CacheBusy):
            cache.resolve("another-key", day, fetch)
    assert result.read_file(session=day, name="ticks.bin", max_bytes=16) == b"ticks"


def test_fetch_result_session_handoff_rejects_unfetched_session(tmp_path):
    from app.backtesting.verified_replay_cache import VerifiedReplayCache

    cache = VerifiedReplayCache(tmp_path / "cache", min_free_bytes=0)
    result = module.DriveDataFetchResult(
        instrument="NIFTY",
        discovered_sessions=(),
        preparation=PreparationReport((), (), None),
        _cache=cache,
    )
    with pytest.raises(KeyError, match="not verified"):
        with result.open_session(session="2026-12-16"):
            pass


def test_backup_busy_defers_drive_discovery_without_running_any_fetch(monkeypatch, tmp_path):
    def forbidden(**kwargs):
        raise AssertionError("busy backup must prevent remote inventory access")

    monkeypatch.setattr(module, "discover_drive_sessions", forbidden)
    monkeypatch.setattr(module, "prepare_historical_replay", forbidden)
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=lambda: False,
        sessions=["2026-12-16"],
    )
    assert not result.complete
    assert result.fetched_sessions == ()
    assert result.discovered_sessions == ()
    assert "backup guard deferred" in result.error


def test_backup_starting_during_discovery_defers_cache_and_transfer(monkeypatch, tmp_path):
    day = "2026-12-16"
    guard_calls = iter((True, False))
    def guard():
        return next(guard_calls)
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    def forbidden(*args, **kwargs):
        raise AssertionError("cache preparation must not start after backup becomes busy")
    monkeypatch.setattr(module, "prepare_historical_replay", forbidden)
    result = module.fetch_drive_historical_data(
        cache_root=tmp_path / "cache", guard=guard,
        sessions=[day],
    )
    assert not result.complete
    assert result.fetched_sessions == ()
    assert "backup guard deferred historical data preparation" == result.error
    assert not (tmp_path / "cache").exists()
