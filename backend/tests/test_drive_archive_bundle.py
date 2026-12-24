from unittest.mock import patch
import hashlib
from app.market_data import drive_archive_bundle as m
from app.market_data import drive_archive_compression as compression
from app.market_data.drive_archive_catalog import ArchiveCatalog

def test_compressed_enrollment(tmp_path):
    source=tmp_path/"journal_2020_01_01.sqlite3.archive.sqlite3"
    source.write_bytes(b"observations"*1000)
    source.with_suffix(source.suffix+".seal.json").write_bytes(b"seal")
    stage=tmp_path/"stage"
    stage.mkdir()
    catalog=ArchiveCatalog(tmp_path/"catalog")
    seal={"source":"journal_2020_01_01.sqlite3","roster_verified":True,"sha256":hashlib.sha256(source.read_bytes()).hexdigest(),"size":source.stat().st_size}
    with patch.object(m,"_guard"),patch.object(compression,"_guard"),patch.object(m,"verify_archive",return_value=seal):
        assert m.enroll_compressed(catalog,tmp_path,stage)==1
        assert m.enroll_compressed(catalog,tmp_path,stage)==0
    assert (stage/(source.name+".gz")).stat().st_size<source.stat().st_size
    assert source.exists()


def test_enroll_compressed_replaces_corrupt_staged_gzip(tmp_path):
    source = tmp_path / "journal_2020_01_02.sqlite3.archive.sqlite3"
    source.write_bytes(b"observations" * 1000)
    source.with_suffix(source.suffix + ".seal.json").write_bytes(b"seal")
    stage = tmp_path / "stage"
    stage.mkdir()
    corrupt_gz = stage / (source.name + ".gz")
    corrupt_gz.write_bytes(b"corrupt-partial-gzip")
    catalog = ArchiveCatalog(tmp_path / "catalog")
    seal = {
        "source": "journal_2020_01_02.sqlite3",
        "roster_verified": True,
        "sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
        "size": source.stat().st_size,
    }
    with patch.object(m, "_guard"), patch.object(compression, "_guard"), patch.object(m, "verify_archive", return_value=seal):
        assert m.enroll_compressed(catalog, tmp_path, stage) == 1
    assert corrupt_gz.read_bytes() != b"corrupt-partial-gzip"


def test_restore_compressed_decompressed_once_and_atomically_copied(tmp_path):
    import json
    import sqlite3

    source = tmp_path / "journal_2020_01_03.sqlite3.archive.sqlite3"
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE t (x INT)")
        db.execute("INSERT INTO t VALUES (42)")
        db.commit()
    raw = source.read_bytes()
    gz_path = tmp_path / (source.name + ".gz")
    seal_path = tmp_path / (source.name + ".seal.json")
    with patch.object(compression, "_guard"):
        compression.transform(source, gz_path, expected_sha256=hashlib.sha256(raw).hexdigest(), expected_size=len(raw), max_output_bytes=len(raw) + 65536)
    seal = {"source": "journal_2020_01_03.sqlite3", "roster_verified": True, "sha256": hashlib.sha256(raw).hexdigest(), "size": len(raw)}
    seal_path.write_text(json.dumps(seal), encoding="utf-8")

    class FakeCatalog:
        def fetch(self, _remote, _day, fname, dest):
            dest.write_bytes((tmp_path / fname).read_bytes())

    calls = []
    real_transform = m.transform

    def spy_transform(*args, **kwargs):
        calls.append(kwargs.get("decompress", False))
        return real_transform(*args, **kwargs)

    dest = tmp_path / "out" / source.name
    import app.market_data.shared_replay_archive as replay_archive
    with patch.object(m, "_guard"), patch.object(compression, "_guard"), patch.object(replay_archive, "verify_archive", return_value=seal), patch.object(m, "transform", side_effect=spy_transform):
        info = m.restore_compressed(FakeCatalog(), "gdrive", "2020-01-03", source.name, dest, tmp_path, max_bytes=len(raw) + 1024)
    assert calls == [True]
    assert dest.read_bytes() == raw
    assert info["original_size"] == len(raw)


def test_sync_drive_archive_missing_sealed_directory_raises_system_exit_not_name_error(tmp_path):
    from types import SimpleNamespace
    import pytest
    from scripts import sync_drive_archive

    args = SimpleNamespace(
        catalog=str(tmp_path / "catalog"),
        remote="gdrive:test",
        scratch=str(tmp_path),
        sealed_directory=None,
        publish_manifest=False,
        journal="/tmp/j.sqlite3",
        compressed_staging=None,
        check_quota=False,
    )
    with patch.object(ArchiveCatalog, "bind_remote"):
        with pytest.raises(SystemExit):
            sync_drive_archive.run(args)
