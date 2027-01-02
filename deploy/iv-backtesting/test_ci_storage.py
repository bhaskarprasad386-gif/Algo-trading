"""No device modification: exercise selection and fail-closed policy with fixtures."""
import subprocess
import unittest

from ci_storage import choose


def disk(root, fs="8:1", io="8:0"):
    return {"root":root,"device":"/dev/sda1","filesystem":fs,"io_device":io}


class CIStorageTests(unittest.TestCase):
    def test_native_direct_roots(self):
        selected, rejected = choose(disk, ["/srv", "/mnt"])
        self.assertEqual(selected, {**disk("/srv"), "bind_required":False})
        self.assertEqual(rejected, [])

    def test_mapped_root_selects_only_accepted_scratch(self):
        def probe(root):
            if root == "/srv":
                raise ValueError("pinned worker rejects block topology")
            if root == "/mnt":
                raise FileNotFoundError(root)
            return disk(root, "8:17", "8:16")
        selected, rejected = choose(probe, ["/srv", "/mnt", "/mnt/resource"])
        self.assertEqual(selected["filesystem"], "8:17")
        self.assertTrue(selected["bind_required"])
        self.assertEqual([x["root"] for x in rejected], ["/srv", "/mnt"])

    def test_native_split_device_requires_scratch(self):
        def probe(root):
            return disk(root, "8:17", "8:16") if root == "/var/lib" else disk(root)
        selected, rejected = choose(probe, ["/srv", "/mnt"])
        self.assertTrue(selected["bind_required"])
        self.assertIn("different devices", rejected[0]["reason"])

    def test_no_supported_mount_is_not_a_pass(self):
        def probe(root):
            raise subprocess.CalledProcessError(1, ["resolver"])
        selected, rejected = choose(probe, ["/srv", "/mnt", "/mnt"])
        self.assertIsNone(selected)
        self.assertEqual(len(rejected), 2)


if __name__ == "__main__":
    unittest.main()
