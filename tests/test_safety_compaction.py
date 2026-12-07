import os
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from _util import CRASH_TARGETS, build_trap_catalog, trap_expected  # noqa: E402
from objectcatalog.catalog import Catalog  # noqa: E402
from objectcatalog.compact import organize, compact_files  # noqa: E402
from objectcatalog.policies import generate_candidates  # noqa: E402


class TombstoneSafetyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.template = tempfile.mkdtemp(prefix="ocat-trap-template-")
        build_trap_catalog(os.path.join(cls.template, "base"))
        cls.expected = trap_expected()

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.template, ignore_errors=True)

    def _clone(self, name):
        dst = os.path.join(self.template, name)
        shutil.copytree(os.path.join(self.template, "base"), dst)
        return dst

    def test_tombstone_retained_while_old_value_survives(self):
        root = self._clone("retain")
        cat = Catalog.open(root)
        before_data_bytes = cat.data_bytes()
        r1 = compact_files(cat, ["h-000003"], label="trap")
        # The 40 deletes are the newest state, but c-000001/h-000002 still
        # hold older versions -> every tombstone must be retained.
        self.assertEqual(r1.tombstones_kept, 40)
        self.assertEqual(r1.keys_purged, 0)
        self.assertEqual(r1.records_out, 40)
        self.assertTrue(any("retain DELETE key=legacy-0000" in n
                            for n in r1.safety_notes))
        # Exact physical accounting: h-000003 removed, new cold file written.
        self.assertEqual(r1.physical_freed_bytes, r1.input_bytes)
        self.assertGreater(r1.output_bytes, 0)
        self.assertEqual(before_data_bytes - cat.data_bytes(),
                         r1.net_reclaimed_bytes)
        self.assertIn("c-000002", cat.cold_file_ids())
        self.assertTrue(os.path.exists(os.path.join(root, "cold", "c-000001.cold")))
        self.assertTrue(os.path.exists(os.path.join(root, "hot", "h-000002.log")))
        # The retained tombstones are served from the new cold tier.
        self.assertEqual(cat.get("legacy-0000").status, "deleted")
        self.assertEqual(cat.get("legacy-0000").tier, "cold")
        self.assertEqual(cat.get("legacy-0039").tier, "cold")
        # Live keys still resolve to the hot v2 segment.
        live = cat.get("legacy-0040")
        self.assertEqual((live.status, live.tier), ("ok", "hot"))
        cat.close()

        # Restart: retained tombstones survive and no old value resurrects.
        cat2 = Catalog.open(root)
        ver = cat2.verify_expected(self.expected)
        self.assertTrue(ver["ok"], ver["mismatches"][:3])
        self.assertEqual(cat2.get("legacy-0000").status, "deleted")
        cat2.close()

        # Full-chain compaction includes every older version -> the 40 keys
        # may now be purged entirely; the 80 live keys are re-emitted.
        cat3 = Catalog.open(root)
        r2 = compact_files(cat3, ["c-000002", "c-000001", "h-000002"],
                           label="full-chain")
        self.assertEqual(r2.keys_purged, 40)
        self.assertEqual(r2.tombstones_kept, 0)
        self.assertEqual(r2.records_out, 80)
        cat3.close()

        cat4 = Catalog.open(root)
        ver2 = cat4.verify_expected(self.expected)
        self.assertTrue(ver2["ok"], ver2["mismatches"][:3])
        self.assertEqual(cat4.get("legacy-0000").status, "absent")
        final_live = cat4.get("legacy-0040")
        self.assertEqual((final_live.status, final_live.tier), ("ok", "cold"))
        self.assertEqual(final_live.value.hex(), self.expected["legacy-0040"])
        cat4.close()

    def test_exact_reclaim_ledger_and_data_plane_delta(self):
        root = self._clone("account")
        cat = Catalog.open(root)
        before = cat.data_bytes()
        r = compact_files(cat, ["h-000004"], label="dd")  # delete-dense, all purge
        after = cat.data_bytes()
        # h-000004 contains 120 PUT + 120 DEL frames; every key chain is fully
        # inside the file, so the whole file is reclaimed and no output exists.
        self.assertEqual(r.records_in, 240)
        self.assertEqual(r.records_out, 0)
        self.assertEqual(r.output_bytes, 0)
        self.assertEqual(r.keys_purged, 120)
        self.assertEqual(r.physical_freed_bytes, r.input_bytes)
        self.assertEqual(before - after, r.net_reclaimed_bytes)
        self.assertEqual(r.net_reclaimed_bytes, r.physical_freed_bytes)
        cat.close()
        # Ledger line exists and carries the exact figures.
        ledger = os.path.join(root, "meta", "reclaim-ledger.jsonl")
        with open(ledger, encoding="utf-8") as lf:
            lines = lf.read().strip().splitlines()
        import json
        entry = json.loads(lines[-1])
        self.assertEqual(entry["physical_freed_bytes"], r.physical_freed_bytes)
        self.assertEqual(entry["purged_record_bytes"], r.purged_record_bytes)
        self.assertGreater(entry["purged_record_bytes"], 0)

    def test_delete_density_policy_picks_dd_region_first(self):
        root = self._clone("policy-dd")
        cat = Catalog.open(root)
        cands = generate_candidates(cat)
        ids = [c.candidate_id for c in cands]
        self.assertIn("single:h-000004", ids)
        reports = organize(cat, "delete-density", rounds=3)
        self.assertEqual(len(reports), 3)
        self.assertTrue(all(r.approved for r in reports))
        self.assertEqual(reports[0].candidate_id, "single:h-000004")
        total_freed = sum(r.physical_freed_bytes for r in reports)
        self.assertGreater(total_freed, 0)
        ver = cat.verify_expected(self.expected)
        self.assertTrue(ver["ok"], ver["mismatches"][:3])
        cat.close()
        cat2 = Catalog.open(root)
        self.assertTrue(cat2.verify_expected(self.expected)["ok"])
        cat2.close()

    def test_heat_policy_runs_and_preserves_state(self):
        root = self._clone("policy-heat")
        cat = Catalog.open(root)
        # Give batch keys some heat contrast via a few reads.
        for i in range(20):
            cat.get(f"batch-{i:04d}")
        cat.save_heat()
        reports = organize(cat, "heat", rounds=2)
        self.assertTrue(any(r.approved for r in reports))
        ver = cat.verify_expected(self.expected)
        self.assertTrue(ver["ok"], ver["mismatches"][:3])
        cat.close()


if __name__ == "__main__":
    unittest.main()
