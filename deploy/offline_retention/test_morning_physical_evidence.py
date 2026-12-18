"""Production-format physical evidence with real SQLite main/WAL and compression."""
from contextlib import closing, contextmanager
from functools import partial
import gzip
import hashlib
import importlib.util
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("morning_physical_evidence", Path(__file__).with_name("morning_physical_evidence.py"))
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

@contextmanager
def fixture(version):
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        source = root / "shared_index_observations_2026_12_16.sqlite3"
        evidence = root / "evidence.sqlite3"
        remote = root / "objects"
        remote.mkdir()
        ext = "gz" if version == 1 else "zst"
        parent = f"{mod.PREFIX}{version}/{source.name}/" + "a"*32
        key = parent + "/manifest.json"
        with closing(sqlite3.connect(source)) as db:
            db.execute("pragma journal_mode=wal")
            db.execute("pragma wal_autocheckpoint=0")
            db.execute("create table data_catalog (sequence integer, source text, timeframe text)")
            db.executemany("insert into data_catalog values (?, 'shared-index-runner', 'tick')",
                           [(i,) for i in range(1, 101)])
            db.commit()
            stamp = mod.physical_identity(source)
            assert stamp["-wal"][2] > 0
            files = {}
            for suffix, identity in stamp.items():
                local = Path(str(source) + suffix)
                data = local.read_bytes()
                name = local.name + "." + ext
                blob = gzip.compress(data) if ext == "gz" else subprocess.run(
                    ["/usr/bin/zstd", "-q", "-c"], input=data, capture_output=True, check=True).stdout
                (remote / name).write_bytes(blob)
                files[local.name] = {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest(),
                                     "remote": parent + "/" + name}
            manifest = {"format": f"sqlite-physical-v{version}", "database": source.name,
                        "records": 100, "files": files, "source_quick_check": "ok"}
            if version == 2:
                manifest["compression"] = "zstd"
            (remote / "manifest.json").write_text(json.dumps(manifest))
            with closing(sqlite3.connect(evidence)) as proof:
                proof.execute("create table physical_copies(name,stamp,records,manifest,verified_at,primary key(name,stamp))")
                proof.execute("insert into physical_copies values(?,?,?,?,?)",
                              (source.name, json.dumps(stamp, sort_keys=True), 100, key, "2026-12-16T21:00:00+05:30"))
                proof.commit()
            executable = root / "fake-rclone"
            executable.write_text("#!/usr/bin/python3" + chr(10) +
                                  "import sys,pathlib" + chr(10) +
                                  "sys.stdout.buffer.write((pathlib.Path(" + repr(str(remote)) +
                                  ") / sys.argv[-1].rsplit('/',1)[-1]).read_bytes())" + chr(10))
            executable.chmod(0o700)
            kwargs = {"manifest_reader": partial(mod._read_manifest, rclone=str(executable)),
                      "reader": partial(mod.readback_component, rclone=str(executable)),
                      "timeout": 15, "expected_rows": 100}
            yield source, evidence, remote, manifest, kwargs

class PhysicalEvidenceTests(unittest.TestCase):
    def test_actual_main_and_wal_archive_gzip_and_zstd(self):
        for version in (1, 2):
            with self.subTest(version=version), fixture(version) as (source, evidence, remote, manifest, kwargs):
                result = mod.verify_physical_evidence(source, evidence, **kwargs)
                self.assertTrue(result["ok"], result)
                self.assertFalse(result["deletion_authorized"])
                self.assertEqual(set(result["verified"]), {"main", "-wal"})
                self.assertEqual(result["records"], 100)
                # Reconstruct into an isolated test directory to prove recoverability,
                # including records present only in the WAL.
                restored = remote / "restore"
                restored.mkdir()
                for name, component in manifest["files"].items():
                    blob = (remote / component["remote"].rsplit("/", 1)[-1]).read_bytes()
                    data = gzip.decompress(blob) if version == 1 else subprocess.run(
                        ["/usr/bin/zstd", "-q", "-d", "-c"], input=blob,
                        capture_output=True, check=True).stdout
                    (restored / name).write_bytes(data)
                with closing(sqlite3.connect(restored / source.name)) as db:
                    self.assertEqual(db.execute("pragma integrity_check").fetchone(), ("ok",))
                    self.assertEqual(db.execute("select count(*),max(sequence) from data_catalog").fetchone(), (100, 100))

    def test_reject_stale_producer_stamp(self):
        with fixture(1) as (source, evidence, remote, manifest, kwargs):
            with source.open("ab") as dst:
                dst.write(b"changed")
            result = mod.verify_physical_evidence(source, evidence, **kwargs)
            self.assertEqual(result["reason"], "NO_EXACT_PHYSICAL_RECEIPT")

    def test_missing_wal_archive_blocks(self):
        with fixture(2) as (source, evidence, remote, manifest, kwargs):
            del manifest["files"][source.name + "-wal"]
            (remote / "manifest.json").write_text(json.dumps(manifest))
            result = mod.verify_physical_evidence(source, evidence, **kwargs)
            self.assertEqual(result["reason"], "SOURCE_ARCHIVE_COMPONENT_MISMATCH")

    def test_same_size_wrong_hash_blocks(self):
        with fixture(1) as (source, evidence, remote, manifest, kwargs):
            manifest["files"][source.name]["sha256"] = "0"*64
            (remote / "manifest.json").write_text(json.dumps(manifest))
            result = mod.verify_physical_evidence(source, evidence, **kwargs)
            self.assertEqual(result["reason"], "LOCAL_COMPONENT_HASH_MISMATCH")

    def test_remote_corrupt_wal_blocks(self):
        with fixture(2) as (source, evidence, remote, manifest, kwargs):
            (remote / (source.name + "-wal.zst")).write_bytes(b"invalid zstd")
            result = mod.verify_physical_evidence(source, evidence, **kwargs)
            self.assertEqual(result["reason"], "REMOTE_COMPONENT_READBACK_FAILED:-wal")

    def test_mismatched_manifest_records(self):
        with fixture(1) as (source, evidence, remote, manifest, kwargs):
            manifest["records"] = 101
            (remote / "manifest.json").write_text(json.dumps(manifest))
            self.assertEqual(mod.verify_physical_evidence(source, evidence, **kwargs)["reason"],
                             "MANIFEST_RECORD_COUNT_MISMATCH")

    def test_alternate_snapshot_parent_rejected(self):
        with fixture(1) as (source, evidence, remote, manifest, kwargs):
            for entry in manifest["files"].values():
                entry["remote"] = entry["remote"].replace("a"*32, "b"*32)
            (remote / "manifest.json").write_text(json.dumps(manifest))
            self.assertEqual(mod.verify_physical_evidence(source, evidence, **kwargs)["reason"],
                             "MANIFEST_COMPONENT_PARENT_MISMATCH")

    def test_manifest_duplicate_key_rejected(self):
        with fixture(1) as (source, evidence, remote, manifest, kwargs):
            (remote / "manifest.json").write_text('{"records":100,"records":100}')
            self.assertEqual(mod.verify_physical_evidence(source, evidence, **kwargs)["reason"],
                             "DUPLICATE_MANIFEST_KEY")

    def test_manifest_size_bound(self):
        with fixture(1) as (source, evidence, remote, manifest, kwargs):
            (remote / "manifest.json").write_bytes(b"x" * (mod.MAX_MANIFEST + 1))
            self.assertEqual(mod.verify_physical_evidence(source, evidence, **kwargs)["reason"],
                             "MANIFEST_OVERSIZED")

    def test_source_changes_after_verified_remote_blocks(self):
        with fixture(1) as (source, evidence, remote, manifest, kwargs):
            real = kwargs["reader"]
            def changed(*args, **kw):
                result = real(*args, **kw)
                with source.open("ab") as dst:
                    dst.write(b"changed")
                return result
            kwargs["reader"] = changed
            self.assertEqual(mod.verify_physical_evidence(source, evidence, **kwargs)["reason"],
                             "SOURCE_OR_EVIDENCE_CHANGED")

if __name__ == "__main__":
    unittest.main()
