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
    """Model the successful Ubuntu 24.04/systemd 255 probe, never touch live IPC."""
    HOST = "454 1 253:1 / / rw,relatime - ext4 /dev/vda1 rw"
    MOUNT = "460 454 0:64 / /run ro,nosuid,nodev,noexec - tmpfs tmpfs rw,size=16384k,nr_inodes=409600,mode=000,inode64"
    INCOMING = ("461 460 0:26 /systemd/propagate/algo-iv-offline-replay.service "
                "/run/systemd/incoming ro,nosuid,nodev,noexec,relatime - tmpfs tmpfs "
                "rw,size=1224828k,mode=755,inode64")
    MASK = "462 454 0:26 /systemd/inaccessible/dir /opt ro,nosuid,nodev - tmpfs tmpfs rw"

    def test_observed_systemd_topology_and_no_incoming_supported(self):
        from app.backtesting.iv_replay_isolation import validate_private_run_mount
        self.assertEqual(validate_private_run_mount("\n".join((self.HOST,self.MOUNT)), "0:64"), [])
        self.assertEqual(validate_private_run_mount("\n".join((self.HOST,self.MOUNT,self.INCOMING)), "0:64"), [])
        self.assertEqual(validate_private_run_mount("\n".join((self.HOST,self.MOUNT,self.INCOMING,self.MASK)), "0:64"), ["/opt"])

    def test_mount_rejects_every_unsafe_runtime_root(self):
        from app.backtesting.iv_replay_isolation import validate_private_run_mount
        for mount in (
                "", self.MOUNT.replace("ro,nosuid,nodev,noexec","rw,nosuid,nodev,noexec"),
                self.MOUNT.replace(",nosuid",""), self.MOUNT.replace(",nodev",""),
                self.MOUNT.replace(",noexec",""),
                self.MOUNT.replace("tmpfs tmpfs","ext4 /dev/vda1"),
                self.MOUNT.replace("0:64 / /run","0:64 /host-run /run"),
                self.MOUNT.replace("0:64","0:98"),
                self.MOUNT.replace(" - "," shared:564 - "),
                self.MOUNT.replace(" - "," master:5 - "),
                self.MOUNT.replace(" - "," propagate_from:5 - "),
                self.MOUNT+"\n"+self.MOUNT,
                self.MOUNT+"\n"+self.MOUNT.replace(" /run "," /run/systemd "),
                self.MOUNT+"\n"+self.MOUNT.replace(" /run "," /var/run "),
                self.MOUNT+"\n"+self.MOUNT.replace(" /run "," /var/run/dbus "),
                self.MOUNT+"\n"+self.MOUNT.replace(" /run "," /mnt/runtime-alias ")):
            with self.subTest(mount=mount), self.assertRaises(ValueError):
                validate_private_run_mount(self.HOST+"\n"+mount, "0:64")

    def test_incoming_must_be_exact_private_unit_bind(self):
        from app.backtesting.iv_replay_isolation import validate_private_run_mount
        base=self.HOST+"\n"+self.MOUNT+"\n"
        for nested in (
                self.INCOMING.replace(" - "," master:5 - "),
                self.INCOMING.replace(" - "," shared:5 - "),
                self.INCOMING.replace(" - "," propagate_from:5 - "),
                self.INCOMING.replace("algo-iv-offline-replay.service","other.service"),
                self.INCOMING.replace("/systemd/propagate/algo-iv-offline-replay.service","/"),
                self.INCOMING.replace("461 460 ","461 454 "),
                self.INCOMING.replace("0:26","0:64"),
                self.INCOMING.replace("tmpfs tmpfs","ext4 /dev/vda1"),
                self.INCOMING.replace("ro,nosuid","rw,nosuid"),
                self.INCOMING.replace(",noexec",""),
                self.INCOMING+"\n"+self.INCOMING,
                self.INCOMING+"\n"+self.INCOMING.replace(" /run/systemd/incoming "," /run/systemd/incoming/socket "),
                self.INCOMING+"\n"+self.INCOMING.replace(" /run/systemd/incoming "," /mnt/host-run "),
                self.INCOMING+"\n"+self.MASK.replace("/systemd/inaccessible/dir","/dbus")):
            with self.subTest(nested=nested), self.assertRaises(ValueError):
                validate_private_run_mount(base+nested, "0:64")

    def test_original_failed_vps_mountinfo_and_ancestor_propagation_rejected(self):
        from app.backtesting.iv_replay_isolation import validate_private_run_mount
        old_root=self.MOUNT.replace("ro,nosuid,nodev,noexec -","ro,nodev shared:564 -").replace("mode=000","mode=755")
        old_incoming=self.INCOMING.replace(" - "," master:5 - ")
        for raw in ("\n".join((self.HOST,old_root,old_incoming)),
                    "\n".join((self.HOST.replace(" - "," shared:1 - "),self.MOUNT,self.INCOMING))):
            with self.assertRaisesRegex(ValueError,"propagation"):
                validate_private_run_mount(raw,"0:64")

    def test_worker_requires_mode_zero_readonly_size_alias_and_real_denial(self):
        from app.backtesting import iv_replay_isolation as iso
        from types import SimpleNamespace
        import os
        import stat
        info=SimpleNamespace(st_mode=stat.S_IFDIR,st_uid=0,
                             st_dev=os.makedev(0,64),st_ino=1)
        fs=SimpleNamespace(f_flag=os.ST_RDONLY,f_blocks=4096,f_frsize=4096)
        def check(*, filesystem=fs, root=info, alias=info, realpath="/run",
                  accessible=None, reachable=None, missing=None):
            def stat_path(path):
                if path == "/var/run":
                    return alias
                if path == reachable:
                    return info
                if path == missing:
                    raise FileNotFoundError(path)
                raise PermissionError(path)
            def access(path,mode,*,effective_ids):
                self.assertTrue(effective_ids)
                return accessible == (path,mode)
            with patch.object(iso.os,"lstat",return_value=root), \
                 patch.object(iso.os,"stat",side_effect=stat_path) as st, \
                 patch.object(iso.os,"statvfs",return_value=filesystem), \
                 patch.object(iso.os,"access",side_effect=access), \
                 patch.object(iso.os.path,"realpath",return_value=realpath), \
                 patch.object(iso.Path,"read_text",return_value="\n".join((self.HOST,self.MOUNT,self.INCOMING,self.MASK))), \
                 patch.object(iso.os,"scandir") as scan:
                self.assertTrue(iso.verify_private_run())
                scan.assert_not_called()
                self.assertEqual(st.call_count,7)
        check()
        for args in ({"filesystem":SimpleNamespace(f_flag=0,f_blocks=4096,f_frsize=4096)},
                     {"filesystem":SimpleNamespace(f_flag=os.ST_RDONLY,f_blocks=4097,f_frsize=4096)},
                     {"filesystem":SimpleNamespace(f_flag=os.ST_RDONLY,f_blocks=0,f_frsize=4096)},
                     {"root":SimpleNamespace(**{**vars(info),"st_mode":stat.S_IFDIR|0o755})},
                     {"root":SimpleNamespace(**{**vars(info),"st_uid":994})},
                     {"alias":SimpleNamespace(st_dev=info.st_dev,st_ino=2)},
                     {"realpath":"/host/run"},
                     {"accessible":("/opt",os.R_OK)},
                     {"reachable":"/run/systemd/incoming"},
                     {"reachable":"/var/run/dbus/system_bus_socket"},
                     {"missing":"/run/systemd/private"}):
            with self.subTest(args=args), self.assertRaises(ValueError):
                check(**args)
        for path in ("/run","/var/run"):
            for mode in (os.R_OK,os.W_OK,os.X_OK):
                with self.subTest(path=path,mode=mode), self.assertRaisesRegex(ValueError,"access fence"):
                    check(accessible=(path,mode))

    def test_kernel_privilege_fences_fail_closed(self):
        from app.backtesting.iv_replay_isolation import verify_privilege_fences
        status={"NoNewPrivs":"1","Seccomp":"2",**dict.fromkeys(
            ("CapInh","CapPrm","CapEff","CapBnd","CapAmb"),"0000000000000000")}
        verify_privilege_fences(status)
        for key in status:
            missing=dict(status); missing.pop(key)
            with self.subTest(key=key),self.assertRaises(ValueError):
                verify_privilege_fences(missing)
            changed={**status,key:"0000000000000001" if key.startswith("Cap") else "0"}
            with self.subTest(key=key),self.assertRaises(ValueError):
                verify_privilege_fences(changed)

    def test_resource_sampling_rejects_runtime_fence_loss_before_cgroup_access(self):
        from app.backtesting import iv_replay_isolation as iso
        status="NoNewPrivs: 1\nSeccomp: 2\n"+"\n".join(k+": 0000000000000000" for k in
            ("CapInh","CapPrm","CapEff","CapBnd","CapAmb"))
        with patch.object(iso.Path,"read_text",return_value=status), \
             patch.object(iso,"verify_private_run",side_effect=ValueError("runtime fence lost")), \
             patch.object(iso,"verify_device_topology") as topology:
            with self.assertRaisesRegex(ValueError,"runtime fence lost"):
                iso.worker_sample({})
            topology.assert_not_called()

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
        for version in (3,4,5):
            r=record(ctx); r["contract"]="iv-offline-worker-qualification-v"+str(version)
            with self.assertRaisesRegex(ValueError,"does not match"):
                q.validate_record(r,ctx)

    def test_launcher_uses_verified_fence_without_resource_relaxation(self):
        import shlex
        launcher=Path(__file__).resolve().parents[1]/"scripts/run_iv_full_day_isolated.sh"
        tokens=shlex.split(launcher.read_text().replace(chr(92)+chr(10)," "),comments=True)
        for required in ("InaccessiblePaths=-/opt -/var/lib/algo-trading",
                         "TemporaryFileSystem=/run:ro,nosuid,nodev,noexec,mode=000,size=16M /tmp:size=128M",
                         "MountFlags=private","CapabilityBoundingSet=","RestrictNamespaces=yes","NoExecPaths=/run/systemd/incoming",
                         "PrivateNetwork=yes","PrivateDevices=yes","PrivateTmp=yes",
                         "ProtectSystem=strict","ProtectHome=yes","NoNewPrivileges=yes",
                         "RestrictAddressFamilies=AF_UNIX","CPUQuota=25%","MemoryMax=768M",
                         "MemorySwapMax=0","TasksMax=16","IOWeight=10","IOSchedulingClass=idle",
                         "IOReadBandwidthMax=$IV_REPLAY_BLOCK_DEVICE 4M",
                         "IOWriteBandwidthMax=$IV_REPLAY_BLOCK_DEVICE 1M"):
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
