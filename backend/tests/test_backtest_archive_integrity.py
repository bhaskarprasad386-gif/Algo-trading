"""Regression tests for fail-closed replay archive integrity."""
import hashlib
import json
import os

import pytest

from app.backtesting.archive_integrity import (
    ArchiveIntegrityError, parse_manifest, verify_parts, write_manifest_atomic,
)


def manifest(name="000001.gz", content=b"replay", session="2026-12-16"):
    return {"version": 1, "session": session, "parts": [
        {"name": name, "bytes": len(content),
         "sha256": hashlib.sha256(content).hexdigest()}]}


def test_verified_part(tmp_path):
    data = b"real historical events"
    (tmp_path / "000001.gz").write_bytes(data)
    m = parse_manifest(json.dumps(manifest(content=data)).encode())
    verify_parts(tmp_path, m)


def test_corruption_rejected(tmp_path):
    data = b"correct"
    (tmp_path / "000001.gz").write_bytes(b"changed")
    m = parse_manifest(json.dumps(manifest(content=data)).encode())
    with pytest.raises(ArchiveIntegrityError, match="size|checksum"):
        verify_parts(tmp_path, m)


@pytest.mark.parametrize("name", ["../escape", "/etc/passwd", "..", "sub/file", ""])
def test_path_traversal_rejected(name):
    with pytest.raises(ArchiveIntegrityError):
        parse_manifest(json.dumps(manifest(name=name)).encode())


def test_symlink_rejected(tmp_path):
    real = tmp_path / "real"
    real.write_bytes(b"replay")
    (tmp_path / "000001.gz").symlink_to(real)
    m = parse_manifest(json.dumps(manifest()).encode())
    with pytest.raises(ArchiveIntegrityError):
        verify_parts(tmp_path, m)


def test_duplicate_parts_rejected():
    x = manifest()
    x["parts"].append(dict(x["parts"][0]))
    with pytest.raises(ArchiveIntegrityError):
        parse_manifest(json.dumps(x).encode())


def test_invalid_date_rejected():
    with pytest.raises(ArchiveIntegrityError):
        parse_manifest(json.dumps(manifest(session="2026-02-30")).encode())


def test_manifest_atomic_publish(tmp_path):
    path = tmp_path / "manifest.json"
    x = manifest()
    write_manifest_atomic(path, x)
    assert parse_manifest(path.read_bytes()).session == x["session"]


def test_bool_size_rejected():
    x = manifest()
    x["parts"][0]["bytes"] = True
    with pytest.raises(ArchiveIntegrityError):
        parse_manifest(json.dumps(x).encode())



def test_fifo_part_rejected_without_blocking(tmp_path):
    fifo = tmp_path / "000001.gz"
    os.mkfifo(fifo)
    m = parse_manifest(json.dumps(manifest()).encode())
    with pytest.raises(ArchiveIntegrityError, match="invalid file size/type"):
        verify_parts(tmp_path, m)



def test_duplicate_manifest_json_key_rejected():
    payload = (
        b'{"version":1,"version":1,"session":"2026-12-16",'
        b'"parts":[{"name":"000001.gz","bytes":6,'
        b'"sha256":"' + hashlib.sha256(b"replay").hexdigest().encode()
        + b'"}]}'
    )
    with pytest.raises(ArchiveIntegrityError, match="invalid JSON manifest"):
        parse_manifest(payload)


def test_nonstandard_manifest_constant_rejected():
    payload = (
        b'{"version":1,"session":"2026-12-16","parts":[],'
        b'"extra":NaN}'
    )
    with pytest.raises(ArchiveIntegrityError, match="invalid JSON manifest"):
        parse_manifest(payload)


def test_unknown_manifest_fields_rejected():
    x = manifest()
    x["unexpected"] = "ignored-before"
    with pytest.raises(ArchiveIntegrityError, match="schema"):
        parse_manifest(json.dumps(x).encode())


def test_unknown_part_fields_rejected():
    x = manifest()
    x["parts"][0]["unexpected"] = "ignored-before"
    with pytest.raises(ArchiveIntegrityError, match="part schema"):
        parse_manifest(json.dumps(x).encode())


@pytest.mark.parametrize("kwargs", [
    {"max_parts": 0},
    {"max_parts": True},
    {"max_part_bytes": 0},
    {"max_part_bytes": True},
])
def test_invalid_manifest_resource_limits_rejected(kwargs):
    with pytest.raises(ArchiveIntegrityError):
        parse_manifest(json.dumps(manifest()).encode(), **kwargs)



def test_symlinked_archive_root_rejected(tmp_path):
    real_root = tmp_path / "real-archive"
    real_root.mkdir()
    (real_root / "000001.gz").write_bytes(b"replay")
    alias = tmp_path / "archive-alias"
    alias.symlink_to(real_root, target_is_directory=True)
    m = parse_manifest(json.dumps(manifest()).encode())
    with pytest.raises(ArchiveIntegrityError, match="unsafe directory component"):
        verify_parts(alias, m)


def test_symlinked_ancestor_of_archive_root_rejected(tmp_path):
    real_parent = tmp_path / "real-parent"
    real_parent.mkdir()
    archive = real_parent / "archive"
    archive.mkdir()
    (archive / "000001.gz").write_bytes(b"replay")
    alias_parent = tmp_path / "parent-alias"
    alias_parent.symlink_to(real_parent, target_is_directory=True)
    m = parse_manifest(json.dumps(manifest()).encode())
    with pytest.raises(ArchiveIntegrityError, match="unsafe directory component"):
        verify_parts(alias_parent / "archive", m)



def test_requested_session_mismatch_rejected_before_part_open(tmp_path):
    m = parse_manifest(json.dumps(manifest(session="2026-12-16")).encode())
    with pytest.raises(ArchiveIntegrityError, match="does not match requested session"):
        verify_parts(tmp_path, m, expected_session="2026-12-17")


def test_requested_session_match_is_verified(tmp_path):
    data = b"replay"
    (tmp_path / "000001.gz").write_bytes(data)
    m = parse_manifest(json.dumps(manifest(content=data, session="2026-12-16")).encode())
    verify_parts(tmp_path, m, expected_session="2026-12-16")


@pytest.mark.parametrize("expected_session", ["2026-2-16", "2026-02-30", "", 20261216, True])
def test_requested_session_must_be_canonical_iso_date(tmp_path, expected_session):
    m = parse_manifest(json.dumps(manifest()).encode())
    with pytest.raises(ArchiveIntegrityError, match="does not match requested session"):
        verify_parts(tmp_path, m, expected_session=expected_session)
