"""Metadata-only checks, no systemd or production file access."""
import copy
from datetime import date
from hashlib import sha256
from pathlib import Path
import stat
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import prepare_vps_catalog as p


def pin(name, digest="a"*64):
    return {"name": name, "sha256": digest}


def plan():
    return {"contract": "iv-dashboard-detached-input-plan-v1", "sessions": {
        "2026-12-31": {"iv": pin("iv.sqlite3"), "futures": pin("futures.sqlite3"), "move_bps": None}}}


def context():
    host = {"dedicated_uid": 994, "dedicated_gid": 985, "device": "253:1", "io_device": "253:0"}
    c = {"code_sha": p.WORKER_SHA, "machine_sha256": "a"*64, "boot_sha256": "b"*64,
         "kernel_release": "kernel", "runtime": {"python": "3.12", "installed_packages_sha256": "c"*64},
         "controls": {"dedicated_uid": 994, "filesystem_device": "253:1", "device": "253:0"}}
    observed = {k: copy.deepcopy(c[k]) for k in ("machine_sha256", "boot_sha256", "kernel_release", "runtime")}
    observed.update(uids=[994]*3, gids=[985]*3, groups=[], no_new_privs=1, capabilities=[0]*4)
    return c, observed, host


class CatalogTests(unittest.TestCase):
    def compile(self, manifest, **kwargs):
        return p.compile_catalog(manifest, pin("qualification.json"), "/dev/vda1",
                                 today=date(2027, 1, 2), **kwargs)

    def test_only_metadata_and_explicit_pins(self):
        with patch.object(p, "file_metadata", return_value=SimpleNamespace(st_size=1024)) as f:
            catalog, rows = self.compile(plan())
        self.assertEqual(f.call_count, 2)
        self.assertEqual(catalog["worker_sha"], p.WORKER_SHA)
        self.assertEqual(catalog["sessions"], plan()["sessions"])
        self.assertEqual(rows[0]["status"], "PENDING_ISOLATED_PREFLIGHT")
        self.assertFalse(rows[0]["archive_hashes_verified"])
        self.assertFalse(rows[0]["coverage_verified"])

    def test_future_today_empty_and_bad_dates(self):
        for day in ("2027-01-02", "2027-01-03", "2026-02-30", "20261231", None):
            with self.subTest(day=day), patch.object(p, "file_metadata") as f:
                m = plan()
                m["sessions"][day] = m["sessions"].pop("2026-12-31")
                with self.assertRaises((ValueError, TypeError)):
                    self.compile(m)
                f.assert_not_called()
        with self.assertRaises(ValueError):
            self.compile({**plan(), "sessions": {}})

    def test_bad_pin_role_and_threshold(self):
        for change in (
            {"iv": pin("../live.sqlite3")}, {"iv": pin("iv.sqlite3", "bogus")},
            {"futures": pin("iv.sqlite3")}, {"iv": pin("qualification.json")},
            {"move_bps": True}, {"move_bps": 0}, {"move_bps": float("inf")},
        ):
            with self.subTest(change=change), patch.object(p, "file_metadata") as f:
                m = plan()
                m["sessions"]["2026-12-31"].update(change)
                with self.assertRaises(ValueError):
                    self.compile(m)
                f.assert_not_called()
        with self.assertRaises(ValueError):
            self.compile(plan(), reserved=("iv.sqlite3",))

    def test_cross_date_conflicting_pin_rejected(self):
        m = plan()
        m["sessions"]["2026-12-30"] = copy.deepcopy(m["sessions"]["2026-12-31"])
        m["sessions"]["2026-12-30"]["iv"]["sha256"] = "b"*64
        with patch.object(p, "file_metadata", return_value=SimpleNamespace(st_size=1024)):
            with self.assertRaisesRegex(ValueError, "conflicting input role or checksum"):
                self.compile(m)

    def test_duplicate_json(self):
        for raw in (b'{"sessions":{},"sessions":{}}', b'{"value":NaN}'):
            with self.assertRaises(ValueError):
                p.strict_json(raw)

    def test_metadata_rejects_sidecar_and_unsafe_stat(self):
        safe = dict(st_mode=stat.S_IFREG | 0o444, st_nlink=1, st_uid=0, st_dev=17, st_size=1)
        root = Path("/not-a-real-root")
        with patch.object(Path, "stat", return_value=SimpleNamespace(st_dev=17)):
            for change in ({"st_uid": 1000}, {"st_nlink": 2}, {"st_mode": stat.S_IFREG | 0o666},
                           {"st_mode": stat.S_IFLNK | 0o777}, {"st_dev": 18}, {"st_size": 0}):
                with self.subTest(change=change), patch.object(Path, "lstat", return_value=SimpleNamespace(**{**safe, **change})):
                    with self.assertRaisesRegex(ValueError, "unsafe detached file"):
                        p.file_metadata(root, "iv.sqlite3", p.MAX_INPUT)
            with patch.object(Path, "lstat", return_value=SimpleNamespace(**safe)):
                with patch.object(p.os.path, "lexists", side_effect=lambda x: x.endswith("-wal")):
                    with self.assertRaisesRegex(ValueError, "sidecar"):
                        p.file_metadata(root, "iv.sqlite3", p.MAX_INPUT)

    def test_metadata_checksum(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "plan.json"
            raw = b'{}'
            path.write_bytes(raw)
            with patch.object(p, "file_metadata", return_value=path.stat()):
                self.assertEqual(p.read_pinned(root, pin(path.name, sha256(raw).hexdigest())), raw)
                with self.assertRaisesRegex(ValueError, "checksum mismatch"):
                    p.read_pinned(root, pin(path.name))


class QualificationTests(unittest.TestCase):
    def test_same_boot_current_runtime(self):
        p.validate_qualification_context(*context())

    def test_stale_or_privileged_context(self):
        for key, value in (("boot_sha256", "old"), ("machine_sha256", "other"),
                           ("runtime", {}), ("kernel_release", "old"),
                           ("uids", [0]*3), ("groups", [0]), ("gids", [0]*3),
                           ("no_new_privs", 0), ("capabilities", [1, 0, 0, 0])):
            c, observed, host = context()
            observed[key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                p.validate_qualification_context(c, observed, host)

    def test_wrong_disk_or_worker(self):
        for field, value in (("device", "253:1"), ("filesystem_device", "253:0"),
                             ("dedicated_uid", 999)):
            c, observed, host = context()
            c["controls"][field] = value
            with self.assertRaises(ValueError):
                p.validate_qualification_context(c, observed, host)
        c, observed, host = context()
        c["code_sha"] = "d"*40
        with self.assertRaises(ValueError):
            p.validate_qualification_context(c, observed, host)

    def test_exact_unprivileged_validation_command(self):
        import json
        c, observed, host = context()
        evidence = json.dumps({"context": c, "observed": observed}).encode()
        with patch.object(p, "command", return_value=evidence) as run:
            p.validate_qualification(b"{}", host)
        self.assertEqual(run.call_args.args[:11], (
            "/usr/bin/setpriv", "--reuid", "994", "--regid", "985", "--clear-groups",
            "--no-new-privs", "--inh-caps=-all", "--ambient-caps=-all", "--", str(p.PYTHON)))
        self.assertEqual(run.call_args.kwargs["raw"], b"{}")
        self.assertEqual(run.call_args.args[-1], p.WORKER_SHA)


if __name__ == "__main__":
    unittest.main()
