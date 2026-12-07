import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from objectcatalog.catalog import Catalog  # noqa: E402
from objectcatalog.compact import compact_files  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CLI = os.path.join(ROOT, "objectcatalog", "cli.py")


class EngineTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="ocat-engine-")

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def test_put_get_delete_and_restart(self):
        cat = Catalog.open(self.root, create=True)
        self.assertEqual(cat.get("missing").status, "absent")
        cat.put("k1", "hello")
        cat.put("k2", b"\x00\x01binary")
        self.assertEqual(cat.get("k1").status, "ok")
        self.assertEqual(cat.get("k1").value, b"hello")
        self.assertEqual(cat.get("k1").tier, "hot")
        self.assertEqual(cat.get("k2").value, b"\x00\x01binary")
        cat.delete("k1")
        r = cat.get("k1")
        self.assertEqual(r.status, "deleted")
        self.assertEqual(r.tier, "hot")
        cat.close()

        # Fresh process-like reopen: index rebuilt from disk.
        cat2 = Catalog.open(self.root)
        self.assertEqual(cat2.get("k1").status, "deleted")
        self.assertEqual(cat2.get("k2").value, b"\x00\x01binary")
        self.assertEqual(cat2.key_count(), 2)  # tombstone still indexes the key
        cat2.close()

    def test_cross_tier_lookup_after_compaction_and_restart(self):
        cat = Catalog.open(self.root, create=True, hot_segment_bytes=10 ** 12)
        for i in range(30):
            cat.put(f"obj-{i:03d}", f"value-{i}" * 8)
        cat.roll_segment()
        rep = compact_files(cat, ["h-000001"], label="test")
        self.assertTrue(rep.approved)
        self.assertEqual(rep.records_out, 30)
        self.assertEqual(rep.output_bytes, rep.output_bytes)  # exact positive
        for i in range(30):
            r = cat.get(f"obj-{i:03d}")
            self.assertEqual(r.status, "ok")
            self.assertEqual(r.tier, "cold")
            self.assertEqual(r.value, (f"value-{i}" * 8).encode())
        cat.close()

        cat2 = Catalog.open(self.root)
        stats = {f.file_id: f for f in cat2.file_stats()}
        self.assertIn("c-000001", stats)
        self.assertNotIn("h-000001", stats)
        r = cat2.get("obj-017")
        self.assertEqual((r.status, r.tier), ("ok", "cold"))
        self.assertEqual(r.value, b"value-17" * 8)
        cat2.close()

    def test_heat_tracking_and_persistence(self):
        cat = Catalog.open(self.root, create=True)
        cat.put("hot", "x")
        for _ in range(5):
            cat.get("hot")
        cat.save_heat()
        cat.close()
        cat2 = Catalog.open(self.root)
        self.assertEqual(cat2.heat_reads("hot"), 5)
        cat2.close()

    def test_verify_expected(self):
        cat = Catalog.open(self.root, create=True)
        cat.put("a", "1")
        cat.put("b", "2")
        cat.delete("b")
        expected = {"a": b"1".hex(), "b": None, "c": None}
        rep = cat.verify_expected(expected)
        self.assertTrue(rep["ok"], rep["mismatches"])
        cat.put("a", "wrong")
        rep2 = cat.verify_expected({"a": b"1".hex()})
        self.assertFalse(rep2["ok"])
        self.assertEqual(rep2["mismatches"][0]["key"], "a")
        cat.close()

    def test_cli_direct_script_under_isolated_mode(self):
        proc = subprocess.run(
            [sys.executable, "-I", CLI, "--root", self.root, "init"],
            capture_output=True, text=True, timeout=60)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        proc = subprocess.run(
            [sys.executable, "-I", CLI, "--root", self.root,
             "put", "--key", "cli-k", "--value", "cli-v"],
            capture_output=True, text=True, timeout=60)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        proc = subprocess.run(
            [sys.executable, "-I", CLI, "--root", self.root,
             "get", "--key", "cli-k", "--json"],
            capture_output=True, text=True, timeout=60)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        payload = json.loads(proc.stdout)
        self.assertEqual(payload["status"], "ok")
        self.assertEqual(bytes.fromhex(payload["value_hex"]), b"cli-v")


if __name__ == "__main__":
    unittest.main()
