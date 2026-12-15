"""Synthetic resource evidence regression tests; no live host access."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[2] / "deploy" / "market_resource_evidence.py"
SPEC = importlib.util.spec_from_file_location("market_resource_evidence", SCRIPT)
probe = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(probe)

class ResourceEvidenceTests(unittest.TestCase):
    def resource_fixture(self, root, index):
        proc = root / "proc"
        group = root / "cgroup" / "system.slice" / probe.SERVICE
        proc.mkdir(exist_ok=True)
        group.mkdir(parents=True, exist_ok=True)
        (proc / "pressure").mkdir(exist_ok=True)
        pressure = "some avg10=1.25 avg60=0.10 avg300=0.00 total=123\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
        for kind in ("cpu", "memory", "io"):
            (proc / "pressure" / kind).write_text(pressure)
            (group / (kind + ".pressure")).write_text(pressure)
        (proc / "meminfo").write_text("MemTotal: 4000000 kB\nMemAvailable: 2500000 kB\nSwapTotal: 10000 kB\nSwapFree: 9000 kB\n")
        (proc / "stat").write_text(f"cpu {1000+index*400} 0 100 {2000+index*600} 0 0 0 0 0 0\n")
        (proc / "vmstat").write_text(f"pswpin {index}\npswpout 0\noom_kill 0\n")
        (group / "cpu.stat").write_text("\n".join(f"{key} {index*3_000_000 if key == 'usage_usec' else index}"
                                                   for key in probe.CPU_FIELDS))
        (group / "cpu.max").write_text("50000 100000")
        (group / "memory.stat").write_text("anon 100000000\nfile 200000000\nkernel 30000000\nslab 10000000\nshmem 1000\nsock 0\n")
        (group / "memory.events").write_text("low 0\nhigh 3\nmax 0\noom 0\noom_kill 0\n")
        for key, val in {"memory.current": "330001000", "memory.peak": "340000000",
                         "memory.high": "max", "memory.max": "512000000",
                         "memory.swap.current": "0", "pids.current": "12", "pids.max": "32"}.items():
            (group / key).write_text(val)
        fields = {unit: {"Id": unit, "LoadState": "not-found", "ActiveState": "inactive",
                          "secret": "secret-value"} for unit in probe.RESOURCE_UNITS}
        fields[probe.SERVICE].update({"LoadState": "loaded", "ActiveState": "active",
                                      "MainPID": "42", "ExecMainStartTimestampMonotonic": "123",
                                      "NRestarts": "0", "ControlGroup": "/system.slice/" + probe.SERVICE})
        clock = iter([10**9+index*15*10**9, 10**9+index*15*10**9+1234])
        return probe.collect_resource_sample(cgroup_root=root / "cgroup", proc=proc,
                                             unit_reader=lambda: fields, clock=lambda: next(clock))

    def test_resource_attribution_and_delta_math(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            rows = [{"resources": self.resource_fixture(root, i)} for i in range(3)]
            summary = probe.summarize_resource_samples(rows)
            self.assertTrue(summary["complete"], summary["failed_checks"])
            self.assertEqual(summary["host"]["cpu_busy_pct"], 40)
            self.assertEqual(summary["units"][probe.SERVICE]["cpu_cores_mean"], .2)
            unit = summary["units"][probe.SERVICE]
            self.assertEqual(unit["memory_bytes_max"], 330001000)
            self.assertEqual(unit["memory_anon_bytes_max"], 100000000)
            self.assertEqual(unit["memory_file_bytes_max"], 200000000)
            self.assertEqual(unit["local_limits"]["cpu_max"]["quota_usec"], 50000)
            self.assertFalse(summary["units"]["algo-vptx.service"]["observed_active"])
            self.assertEqual(rows[0]["resources"]["collection_ns"], 1234)
            self.assertNotIn("secret-value", json.dumps(rows))
            self.assertFalse(summary["production_certified"])

    def test_resource_capture_identity_bound_and_invalid_psi_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            rows = [{"resources": self.resource_fixture(root, i)} for i in range(3)]
            identity = {"main_pid": 42, "start_monotonic_us": 123, "restarts": 0}
            self.assertTrue(probe.summarize_resource_samples(rows, identity=identity)["complete"])
            identity["main_pid"] = 43
            rows[1]["resources"]["host"]["pressure"]["io"]["some"]["avg10_pct"] = 200
            result = probe.summarize_resource_samples(rows, identity=identity)
            self.assertIn(probe.SERVICE + ".capture_identity_mismatch", result["failed_checks"])
            self.assertIn("HOST_PSI_MISSING", result["failed_checks"])

    def test_resource_missing_reset_oom_restarts_and_psi_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            rows = [{"resources": self.resource_fixture(root, i)} for i in range(3)]
            latest = rows[-1]["resources"]
            latest["units"][probe.SERVICE]["identity"]["restarts"] = 1
            latest["units"][probe.SERVICE]["metrics"]["cpu"]["usage_usec"] = 0
            latest["units"][probe.SERVICE]["metrics"]["memory_events"]["oom_kill"] = 1
            latest["host"]["pressure"]["cpu"] = None
            report = probe.summarize_resource_samples(rows)
            self.assertFalse(report["complete"])
            for key in ("HOST_PSI_MISSING", probe.SERVICE+".identity_changed_or_missing",
                        probe.SERVICE+".cpu.usage_usec.reset", probe.SERVICE+".oom_increase"):
                self.assertIn(key, report["failed_checks"])

    def test_invalid_cgroup_path_and_symlink_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.resource_fixture(root, 0)
            cgroup = root / "cgroup"
            for invalid in ("/../"+probe.SERVICE, "/system.slice/other.service", "//"+probe.SERVICE):
                with self.assertRaises((ValueError, OSError)):
                    probe.cgroup_path(cgroup, invalid, probe.SERVICE)
            link = root / "link"
            link.symlink_to(root / "proc" / "meminfo")
            self.assertIsNone(probe.read_optional(link, lambda raw: raw))
            broken = probe.read_systemd_units  # no live systemctl invocation
            self.assertTrue(callable(broken))

    def test_psi_validation_no_invalid_numbers_or_duplicate_rows(self):
        for invalid in ("some avg10=nan total=1", "some avg10=101 total=1",
                        "full avg10=1 total=1", "some avg10=1 avg10=2 total=1"):
            with self.assertRaises(ValueError):
                probe.parse_pressure(invalid)

