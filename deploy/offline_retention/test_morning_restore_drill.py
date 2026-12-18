from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import unittest
from unittest.mock import patch
import morning_restore_drill as drill
from test_morning_physical_evidence import fixture


def options(source, remote, manifest, kwargs):
    key = manifest["files"][source.name]["remote"].rsplit("/", 1)[0] + "/manifest.json"
    digest = hashlib.sha256((remote / "manifest.json").read_bytes()).hexdigest()
    return dict(key=key, digest=digest, root=source.parent / "private", reader=kwargs["reader"],
                fetch=kwargs["manifest_reader"], timeout=15)


class DrillTests(unittest.TestCase):
    def test_both_formats_recover_wal_into_standalone_copy(self):
        for version in (1,2):
            with self.subTest(version=version), fixture(version) as (src, _, remote, manifest, kwargs):
                settings = options(src,remote,manifest,kwargs)
                before = drill.physical.physical_identity(src)
                report = drill.restore(**settings, keep=True)
                path = Path(report["path"])
                self.assertEqual(report["records"], 100)
                self.assertFalse(report["deletion_authorized"])
                self.assertEqual(path.stat().st_mode & 0o777, 0o400)
                with closing(sqlite3.connect(path.as_uri()+"?immutable=1&mode=ro",uri=True)) as db:
                    self.assertEqual(db.execute("select count(*),max(sequence) from data_catalog").fetchone(),(100,100))
                self.assertEqual(list(settings["root"].iterdir()),[path])
                self.assertEqual(before,drill.physical.physical_identity(src))
                with self.assertRaisesRegex(ValueError,"ALREADY_EXISTS"):
                    drill.restore(**settings, keep=True)

    def test_default_discards_staged_database(self):
        with fixture(1) as (src, _, remote, manifest, kwargs):
            settings = options(src,remote,manifest,kwargs)
            self.assertIsNone(drill.restore(**settings)["path"])
            self.assertEqual(list(settings["root"].iterdir()),[])

    def test_missing_wal_fails_sqlite_recovery(self):
        with fixture(1) as (src, _, remote, manifest, kwargs):
            del manifest["files"][src.name+"-wal"]
            (remote/"manifest.json").write_text(json.dumps(manifest))
            settings = options(src,remote,manifest,kwargs)
            with self.assertRaisesRegex(ValueError, "MISSING_CATALOG"):
                drill.restore(**settings, keep=True)
            self.assertEqual(list(settings["root"].iterdir()),[])

    def test_corrupt_component_not_published(self):
        with fixture(2) as (src, _, remote, manifest, kwargs):
            settings = options(src,remote,manifest,kwargs)
            (remote/(src.name+"-wal.zst")).write_bytes(b"bad")
            with self.assertRaisesRegex(ValueError, "READBACK_FAILED"):
                drill.restore(**settings,keep=True)
            self.assertEqual(list(settings["root"].iterdir()),[])

    def test_wrong_rows_block_publication(self):
        with fixture(1) as (src, _, remote, manifest, kwargs):
            manifest["records"] += 1
            (remote/"manifest.json").write_text(json.dumps(manifest))
            settings = options(src,remote,manifest,kwargs)
            with self.assertRaisesRegex(ValueError,"RECORD_COUNT"):
                drill.restore(**settings,keep=True)
            self.assertEqual(list(settings["root"].iterdir()),[])

    def test_manifest_pin(self):
        with fixture(1) as (src, _, remote, manifest, kwargs):
            settings = options(src,remote,manifest,kwargs)
            settings["digest"] = "0"*64
            with self.assertRaisesRegex(ValueError,"DIGEST_MISMATCH"):
                drill.restore(**settings)
            self.assertFalse(settings["root"].exists())

    def test_insufficient_space(self):
        with fixture(1) as (src, _, remote, manifest, kwargs):
            settings = options(src,remote,manifest,kwargs)
            with patch.object(drill.shutil,"disk_usage") as disk:
                disk.return_value.free=drill.RESERVE
                with self.assertRaisesRegex(ValueError,"INSUFFICIENT"):
                    drill.restore(**settings)
            self.assertEqual(list(settings["root"].iterdir()),[])

    def test_staging_symlink(self):
        with fixture(1) as (src, _, remote, manifest, kwargs):
            settings = options(src,remote,manifest,kwargs)
            settings["root"].symlink_to(src.parent)
            with self.assertRaisesRegex(ValueError,"UNSAFE_STAGING"):
                drill.restore(**settings)
