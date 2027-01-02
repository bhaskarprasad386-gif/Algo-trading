"""Synthetic qualification contract; real VPS is not touched."""
import errno
from hashlib import sha256
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch,MagicMock

from app.backtesting import iv_replay_qualification as q
from app.backtesting import iv_full_day as full


def record(context):
    return {"contract":q.CONTRACT,"status":"QUALIFIED_OFFLINE_WORKER","context":context,
            "real_market_data_used":False,"evaluator_executed":False,"live_feed_continuity_certified":False,
            "production_recorder_certified":False,"checks":{"internet_socket_families_denied":{"AF_INET":True,"AF_INET6":True},
              "protected_paths_inaccessible":True,"research_roots_read_only":True,"private_output_roundtrip":True,
                      "private_run_ipc_isolated":True,"io_device_topology_verified":True}}


class QualificationTests(unittest.TestCase):
    def test_same_boot_code_and_resource_controls_required(self):
        context={"boot_sha256":"boot","code_sha":"code","controls":{"memory_max_bytes":768*1024**2}}
        r=record(context)
        q.validate_record(r,context)
        for changed in ({"boot_sha256":"new boot"},{"code_sha":"new code"},{"controls":{"memory_max_bytes":1}}):
            with self.subTest(changed=changed),self.assertRaisesRegex(ValueError,"does not match"):
                q.validate_record(r,{**context,**changed})
        r["live_feed_continuity_certified"]=True
        with self.assertRaises(ValueError): q.validate_record(r,context)

    def test_checksum_and_checks(self):
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp)/"qualification.json"
            ctx={"synthetic":True}
            path.write_text(json.dumps(record(ctx)))
            pin=sha256(path.read_bytes()).hexdigest()
            with patch.object(q,"qualification_context",return_value=ctx):
                self.assertTrue(q.verify_qualification(path,pin,{})["qualified_offline_worker"])
                with self.assertRaisesRegex(ValueError,"synthetic reader load"):
                    q.verify_qualification(path,pin,{},require_load=True)
                with self.assertRaisesRegex(ValueError,"checksum"): q.verify_qualification(path,"0"*64,{})
                bad=record(ctx); bad["checks"]["internet_socket_families_denied"]["AF_INET"]=False
                path.write_text(json.dumps(bad))
                with self.assertRaisesRegex(ValueError,"checks incomplete"):
                    q.verify_qualification(path,sha256(path.read_bytes()).hexdigest(),{})

    def test_socket_probe_denial_and_unrestricted_fails_without_connecting(self):
        with patch.object(q.socket,"socket",side_effect=OSError(errno.EPERM,"synthetic denial")) as sock:
            self.assertEqual(q.socket_fence(),{"AF_INET":True,"AF_INET6":True})
            self.assertEqual(sock.call_count,2)
        obj=MagicMock()
        with patch.object(q.socket,"socket",return_value=obj):
            with self.assertRaisesRegex(ValueError,"not enforced"): q.socket_fence()
        obj.close.assert_called_once()
        obj.connect.assert_not_called()

    def test_qualification_cli_cannot_select_date_or_execute(self):
        with self.assertRaises(SystemExit):
            full.main(["--qualify-isolation","--input-root","/unused","--output","/unused",
                       "--session","2000-01-03","--execute"])

    def test_real_preflight_requires_qualification_before_market_file_access(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)/"input"; root.mkdir()
            out=Path(temp)/"output"; out.mkdir()
            with patch("app.backtesting.iv_replay_isolation.verify_worker",return_value={}), \
                 patch("app.backtesting.iv_replay_isolation.worker_sample",return_value={}), \
                 patch.object(full,"fingerprint") as fingerprint:
                with self.assertRaisesRegex(ValueError,"qualify-isolation"):
                    full.main(["--session","2000-01-03","--input-root",str(root),"--output",str(out),
                               "--iv-db","not-read.sqlite","--iv-sha256","a"*64])
                fingerprint.assert_not_called()


class BootstrapTests(unittest.TestCase):
    def test_explicit_offline_flags_and_launcher_match(self):
        import shlex
        from app.backtesting import iv_replay_bootstrap as b
        env = {"DATABASE_URL": b.MEMORY_URL, **dict.fromkeys(b.OFFLINE_FALSE_FLAGS, "false")}
        b.validate_offline_environment(env)
        for flag in env:
            changed = dict(env); changed.pop(flag)
            with self.subTest(flag=flag), self.assertRaises(ValueError):
                b.validate_offline_environment(changed)
        launcher = Path(__file__).resolve().parents[1]/"scripts/run_iv_full_day_isolated.sh"
        shell = launcher.read_text().replace("\\\n", " ")
        tokens = shlex.split(shell)
        for flag, value in env.items():
            self.assertIn(flag+"="+value, tokens)

    def test_fence_detects_attempts_even_if_dependency_catches_error(self):
        import importlib
        import sqlite3
        import threading
        from app.backtesting import iv_replay_bootstrap as b
        with tempfile.TemporaryDirectory() as temp:
            target = Path(temp)/"forbidden.sqlite"
            with b.bootstrap_fence() as observed:
                db = sqlite3.connect(":memory:")
                db.close()
                for action in (lambda: sqlite3.connect(target),
                               lambda: __import__("sys").audit("socket.connect", None),
                               lambda: __import__("sys").audit("subprocess.Popen", None),
                               lambda: threading.Thread(target=lambda: None).start(),
                               lambda: importlib.import_module("app.main") if "app.main" not in __import__("sys").modules
                               else __import__("sys").meta_path[0].find_spec("app.main")):
                    with self.assertRaisesRegex(RuntimeError, "forbidden operation"):
                        action()
            self.assertFalse(target.exists())
            self.assertEqual(observed["memory_sqlite_connections"], 1)
            for counter in ("file_sqlite_connections", "socket_attempts", "process_spawn_attempts",
                            "background_thread_starts", "live_module_import_attempts"):
                self.assertEqual(observed[counter], 1)
            # Test guards are scoped; a normal local test DB is usable afterward.
            sqlite3.connect(target).close()
            self.assertTrue(target.exists())

    def test_invalid_bootstrap_evidence_fails_closed(self):
        from app.backtesting import iv_replay_bootstrap as b
        from copy import deepcopy
        correct = {"contract": b.CONTRACT, "status": "EMPTY_INPUT_INITIALIZED_AND_REJECTED",
                   **dict.fromkeys(b.ZERO_COUNTS, 0), "memory_sqlite_connections": 1,
                   "bootstrap_seconds": 1.5, "private_database_verified": True,
                   "offline_settings_verified": True, "historical_data_used": False,
                   "live_startup_modules_imported": False}
        b.validate_bootstrap(correct)
        for key in correct:
            bad = deepcopy(correct); bad.pop(key)
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "bootstrap"):
                b.validate_bootstrap(bad)
        for key, invalid in (("memory_sqlite_connections", True), ("memory_sqlite_connections", 0),
                             ("evaluator_frames", 1), ("socket_attempts", False),
                             ("historical_data_used", True), ("bootstrap_seconds", float("nan"))):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "bootstrap"):
                b.validate_bootstrap({**correct,key:invalid})


def test_actual_no_frame_evaluator_bootstrap(tmp_path):
    """Backend pytest with real dependencies; isolated subprocess, no market input."""
    import os
    import subprocess
    import sys
    from app.backtesting import iv_replay_bootstrap as b
    backend = str(Path(__file__).resolve().parents[1])
    env = {"PATH": os.defpath, "PYTHONPATH": backend, "PYTHONDONTWRITEBYTECODE": "1",
           "DATABASE_URL": b.MEMORY_URL, **dict.fromkeys(b.OFFLINE_FALSE_FLAGS, "false")}
    child = subprocess.run([sys.executable, "-B", "-c",
        "import json; from app.backtesting.iv_replay_bootstrap import probe_evaluator_bootstrap;"
        "print(json.dumps(probe_evaluator_bootstrap(),allow_nan=False))"],
        env=env, cwd=tmp_path, capture_output=True, text=True, timeout=60, check=False)
    assert child.returncode == 0, child.stderr
    b.validate_bootstrap(json.loads(child.stdout.strip().splitlines()[-1]))


class LauncherDeviceIdentityTests(unittest.TestCase):
    """Real Bash helpers, stubbed host metadata; never start systemd."""
    def run_shell(self, command, *args):
        import subprocess
        launcher = Path(__file__).resolve().parents[1]/"scripts/run_iv_full_day_isolated.sh"
        return subprocess.run(["bash", "-c", 'source "$1"; shift; ' + command,
                               "launcher-device-test", str(launcher), *args],
                              capture_output=True, text=True, check=False)

    def test_padded_util_linux_output_is_single_verified_identity(self):
        for sample in ("253:1", "253:1  ", " 253:1\t", "\t253:1 "):
            with self.subTest(sample=sample):
                result = self.run_shell('normalize_device_identity "$1"', sample)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout, "253:1\n")

    def test_ambiguous_or_malformed_device_identity_rejected(self):
        for sample in ("", "253: 1", "25 3:1", "253:1 253:2", "253:1\n253:2",
                       "253:1\n253:1", "253:1/root", "253:1\r", "a:1"):
            with self.subTest(sample=sample):
                result = self.run_shell('normalize_device_identity "$1"', sample)
                self.assertNotEqual(result.returncode, 0)

    def test_mount_and_stat_must_both_match_expected_device(self):
        cmd = """
        findmnt() { printf '%s' "$MOUNT_VALUE"; return "$MOUNT_RC"; }
        stat() { printf '%s' "$STAT_VALUE"; return "$STAT_RC"; }
        MOUNT_VALUE=$1 STAT_VALUE=$2 MOUNT_RC=$3 STAT_RC=$4
        verify_research_mount_device /unused 253:1
        """
        for mount, actual, mr, sr, ok in (
                ("253:1  ", "253:1", "0", "0", True),
                ("253:2  ", "253:1", "0", "0", False),
                ("253:1  ", "253:2", "0", "0", False),
                ("253:1\n253:1", "253:1", "0", "0", False),
                ("253:1", "253:1", "1", "0", False),
                ("253:1", "253:1", "0", "1", False)):
            with self.subTest(mount=mount, actual=actual, mr=mr, sr=sr):
                result = self.run_shell(cmd, mount, actual, mr, sr)
                self.assertEqual(result.returncode == 0, ok, result.stderr)

class PrivateRuntimeNamespaceTests(unittest.TestCase):
    """Fail closed on host IPC visibility without starting services or connecting."""
    MOUNT = "123 10 0:99 / /run ro,nosuid,nodev - tmpfs tmpfs ro,size=16384k"
    HOST = "10 1 253:1 / / rw,relatime - ext4 /dev/vda1 rw"

    def test_mount_accepts_only_standalone_bounded_private_runtime(self):
        from app.backtesting.iv_replay_isolation import validate_private_run_mount
        validate_private_run_mount(self.HOST+"\n"+self.MOUNT, "0:99")
        for mount in (
                "", self.MOUNT.replace("ro,nosuid,nodev","rw,nosuid,nodev"),
                self.MOUNT.replace("ro,nosuid,nodev","ro,nodev"),
                self.MOUNT.replace("ro,nosuid,nodev","ro,nosuid"),
                self.MOUNT.replace("tmpfs tmpfs","ext4 /dev/vda1"),
                self.MOUNT.replace("0:99 / /run","0:99 /host-run /run"),
                self.MOUNT.replace("0:99","0:98"),
                self.MOUNT.replace(" - "," shared:12 - "),
                self.MOUNT+"\n"+self.MOUNT,
                self.MOUNT+"\n"+self.MOUNT.replace(" /run "," /run/systemd "),
                self.MOUNT+"\n"+self.MOUNT.replace(" /run "," /var/run "),
                self.MOUNT+"\n"+self.MOUNT.replace(" /run "," /var/run/dbus ")):
            with self.subTest(mount=mount), self.assertRaises(ValueError):
                validate_private_run_mount(self.HOST+"\n"+mount, "0:99")

    def test_real_entry_scan_allows_only_bounded_root_owned_directories(self):
        from app.backtesting import iv_replay_isolation as iso
        from types import SimpleNamespace
        import os
        import stat
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            (root/"systemd").mkdir()
            (root/"systemd"/"unit-root").mkdir()
            # CI runs unprivileged: model root ownership, use real directory scans.
            real_scandir=os.scandir
            class Entry:
                def __init__(self, entry):
                    self.entry=entry
                    self.path=entry.path
                def stat(self, *, follow_symlinks):
                    info=self.entry.stat(follow_symlinks=follow_symlinks)
                    mode=stat.S_IFSOCK|0o777 if self.entry.name=="socket-inode" else info.st_mode
                    return SimpleNamespace(st_mode=mode,st_uid=0)
            from contextlib import contextmanager
            @contextmanager
            def scan(path):
                with real_scandir(path) as entries:
                    yield (Entry(e) for e in entries)
            with patch.object(iso.os,"scandir",side_effect=scan):
                iso.verify_private_run_entries(temp)
                for name in ("systemd/private","systemd/other"):
                    file=root/name
                    file.touch()
                    with self.assertRaisesRegex(ValueError,"unexpected private /run entry"):
                        iso.verify_private_run_entries(temp)
                    file.unlink()
                # Model socket inode metadata without creating any socket.
                sock_path=root/"systemd"/"socket-inode"
                sock_path.touch()
                with self.assertRaisesRegex(ValueError,"unexpected private /run entry"):
                    iso.verify_private_run_entries(temp)
                sock_path.unlink()
                link=root/"host-link"
                link.symlink_to(root/"systemd",target_is_directory=True)
                with self.assertRaisesRegex(ValueError,"unexpected private /run entry"):
                    iso.verify_private_run_entries(temp)
                link.unlink()
                with patch.object(iso,"MAX_PRIVATE_RUN_ENTRIES",1):
                    with self.assertRaisesRegex(ValueError,"bound exceeded"):
                        iso.verify_private_run_entries(temp)
                with patch.object(iso,"MAX_PRIVATE_RUN_DEPTH",1):
                    with self.assertRaisesRegex(ValueError,"bound exceeded"):
                        iso.verify_private_run_entries(temp)

    def test_inaccessible_internal_directory_vs_searchable_uninspectable(self):
        from app.backtesting import iv_replay_isolation as iso
        import os
        with patch.object(iso.os,"access",return_value=False), patch.object(iso.os,"scandir") as scan:
            iso.verify_private_run_entries("/run/systemd/hidden")
            scan.assert_not_called()
        with patch.object(iso.os,"access",side_effect=lambda path,mode: mode==os.X_OK), \
             patch.object(iso.os,"scandir") as scan:
            with self.assertRaisesRegex(ValueError,"uninspectable"):
                iso.verify_private_run_entries("/run/systemd/hidden")
            scan.assert_not_called()

    def test_worker_mount_size_readonly_and_alias_independently_verified(self):
        from app.backtesting import iv_replay_isolation as iso
        from types import SimpleNamespace
        import os
        import stat
        info=SimpleNamespace(st_mode=stat.S_IFDIR|0o755,st_uid=0,
                             st_dev=os.makedev(0,99),st_ino=1)
        fs=SimpleNamespace(f_flag=os.ST_RDONLY,f_blocks=4096,f_frsize=4096)
        def check(*, filesystem=fs, alias=info, realpath="/run", writable=False):
            with patch.object(iso.os,"lstat",return_value=info), \
                 patch.object(iso.os,"stat",return_value=alias), \
                 patch.object(iso.os,"statvfs",return_value=filesystem), \
                 patch.object(iso.os,"access",return_value=writable), \
                 patch.object(iso.os.path,"realpath",return_value=realpath), \
                 patch.object(iso.Path,"read_text",return_value=self.HOST+"\n"+self.MOUNT), \
                 patch.object(iso,"verify_private_run_entries") as entries:
                self.assertTrue(iso.verify_private_run())
                entries.assert_called_once_with("/run")
        check()
        for args in ({"filesystem":SimpleNamespace(f_flag=0,f_blocks=4096,f_frsize=4096)},
                     {"filesystem":SimpleNamespace(f_flag=os.ST_RDONLY,f_blocks=4097,f_frsize=4096)},
                     {"filesystem":SimpleNamespace(f_flag=os.ST_RDONLY,f_blocks=0,f_frsize=4096)},
                     {"alias":SimpleNamespace(st_dev=info.st_dev,st_ino=2)},
                     {"realpath":"/host/run"},{"writable":True}):
            with self.subTest(args=args), self.assertRaises(ValueError):
                check(**args)

    def test_previous_contract_and_missing_false_nonboolean_proof_rejected(self):
        ctx={"synthetic":True}
        for value in (None,False,1,"true"):
            r=record(ctx)
            if value is None:
                r["checks"].pop("private_run_ipc_isolated")
            else:
                r["checks"]["private_run_ipc_isolated"]=value
            with self.assertRaisesRegex(ValueError,"checks incomplete"):
                q.validate_record(r,ctx)
        r=record(ctx); r["contract"]="iv-offline-worker-qualification-v3"
        with self.assertRaisesRegex(ValueError,"does not match"):
            q.validate_record(r,ctx)

    def test_launcher_replaces_only_broken_runtime_mask(self):
        import shlex
        launcher=Path(__file__).resolve().parents[1]/"scripts/run_iv_full_day_isolated.sh"
        tokens=shlex.split(launcher.read_text().replace(chr(92)+chr(10)," "),comments=True)
        for required in ("InaccessiblePaths=-/opt -/var/lib/algo-trading",
                         "TemporaryFileSystem=/run:ro,size=16M /tmp:size=128M",
                         "PrivateNetwork=yes","PrivateDevices=yes","PrivateTmp=yes",
                         "ProtectSystem=strict","ProtectHome=yes","NoNewPrivileges=yes",
                         "RestrictAddressFamilies=AF_UNIX","CPUQuota=25%","MemoryMax=768M",
                         "MemorySwapMax=0","TasksMax=16"):
            self.assertIn(required,tokens)
        self.assertFalse(any(t.startswith("InaccessiblePaths=") and "-/run" in t for t in tokens))


class KernelBlockTopologyTests(unittest.TestCase):
    """Model sysfs metadata only, including real VPS partition-to-disk identity."""
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.sysfs=Path(self.temp.name)
        self.disk=self.sysfs/"devices/pci/virtio/block/vda"
        self.part=self.disk/"vda1"
        self.part.mkdir(parents=True)
        (self.disk/"slaves").mkdir()
        (self.disk/"dev").write_text("253:0\n")
        (self.disk/"uevent").write_text("DEVTYPE=disk\n")
        (self.part/"dev").write_text("253:1\n")
        (self.part/"uevent").write_text("DEVTYPE=partition\n")
        (self.part/"partition").write_text("1\n")
        self.links=self.sysfs/"dev/block"
        self.links.mkdir(parents=True)
        (self.links/"253:0").symlink_to(self.disk)
        (self.links/"253:1").symlink_to(self.part)

    def resolve(self, device):
        from app.backtesting.iv_replay_isolation import resolve_io_device
        return resolve_io_device(device,sysfs=self.sysfs)

    def test_partition_and_direct_disk(self):
        self.assertEqual(self.resolve("253:1"),"253:0")
        self.assertEqual(self.resolve("253:0"),"253:0")

    def test_stacked_or_missing_topology_rejected(self):
        (self.disk/"slaves"/"sda").symlink_to(self.part)
        with self.assertRaisesRegex(ValueError,"underlying I/O disk"):
            self.resolve("253:1")
        (self.disk/"slaves"/"sda").unlink()
        (self.links/"253:0").unlink()
        with self.assertRaises(OSError):
            self.resolve("253:1")

    def test_unrelated_parent_and_mismatched_partition_rejected(self):
        (self.part/"dev").write_text("253:2\n")
        with self.assertRaisesRegex(ValueError,"mismatched"):
            self.resolve("253:1")
        (self.part/"dev").write_text("253:1\n")
        (self.links/"253:0").unlink()
        (self.links/"253:0").symlink_to(self.part)
        with self.assertRaisesRegex(ValueError,"underlying I/O disk"):
            self.resolve("253:1")
        with self.assertRaisesRegex(ValueError,"major:minor"):
            self.resolve("../../etc")

    def test_virtual_storage_is_not_guessed(self):
        virtual=self.sysfs/"devices/virtual/block/loop0"
        virtual.mkdir(parents=True)
        (virtual/"dev").write_text("7:0\n")
        (self.links/"7:0").symlink_to(virtual)
        with self.assertRaisesRegex(ValueError,"unsupported"):
            self.resolve("7:0")

    def test_worker_requires_both_actual_mount_and_parent(self):
        from app.backtesting import iv_replay_isolation as iso
        from types import SimpleNamespace
        import os
        info=SimpleNamespace(st_dev=os.makedev(253,1))
        with patch.object(iso.os,"stat",return_value=info), \
             patch.object(iso,"resolve_io_device",return_value="253:0"):
            self.assertEqual(iso.verify_device_topology(["/input","/output"],"253:1","253:0"),"253:0")
            with self.assertRaisesRegex(ValueError,"parent disk"):
                iso.verify_device_topology(["/input"],"253:1","8:0")
            with self.assertRaisesRegex(ValueError,"filesystem device changed"):
                iso.verify_device_topology(["/input"],"253:2","253:0")

    def test_exact_observed_kernel_row_only_and_no_limit_relaxation(self):
        from app.backtesting.iv_replay_isolation import validate_limits
        controls={"cpu.max":"25000 100000","memory.max":"805306368",
                  "memory.swap.max":"0","pids.max":"16"}
        observed="253:0 rbps=4000000 wbps=1000000 riops=max wiops=max"
        def check(row):
            return validate_limits({**controls,"io.max":row}.__getitem__,device="253:0")
        self.assertEqual(check(observed)["write_bytes_per_second"],1000000)
        for row in (observed.replace("253:0","253:1"),
                    observed.replace("253:0","8:0"),
                    observed.replace("4000000","max"),
                    observed.replace("1000000","1048577"),
                    observed+"\n"+observed, observed+" wbps=1"):
            with self.subTest(row=row), self.assertRaises(ValueError):
                check(row)

    def test_v4_or_missing_topology_evidence_rejected(self):
        ctx={"synthetic":True}
        r=record(ctx); r["contract"]="iv-offline-worker-qualification-v4"
        with self.assertRaisesRegex(ValueError,"does not match"):
            q.validate_record(r,ctx)
        for value in (None,False,1,"true"):
            r=record(ctx)
            if value is None:
                r["checks"].pop("io_device_topology_verified")
            else:
                r["checks"]["io_device_topology_verified"]=value
            with self.assertRaisesRegex(ValueError,"checks incomplete"):
                q.validate_record(r,ctx)
