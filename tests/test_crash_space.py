import os
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from _util import CRASH_TARGETS, build_trap_catalog, trap_expected  # noqa: E402
from objectcatalog.catalog import Catalog  # noqa: E402
from objectcatalog.compact import compact_files, organize  # noqa: E402
from objectcatalog.manifest import recover_catalog  # noqa: E402
from objectcatalog.model import DiskSpaceError, InjectedCrash  # noqa: E402
from objectcatalog.space import FaultInjector, SpaceBudget, dir_size_bytes  # noqa: E402


class CrashWindowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.template = tempfile.mkdtemp(prefix="ocat-crash-template-")
        build_trap_catalog(os.path.join(cls.template, "base"))
        cls.expected = trap_expected()
        cls.target_bytes = sum(
            os.path.getsize(os.path.join(cls.template, "base", p))
            for p in ("cold/c-000001.cold", "hot/h-000002.log", "hot/h-000003.log")
        )

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.template, ignore_errors=True)

    def _clone(self, name):
        dst = os.path.join(self.template, name)
        shutil.copytree(os.path.join(self.template, "base"), dst)
        return dst

    def _crash_and_recover(self, phase):
        root = self._clone(f"crash-{phase}")
        cat = Catalog.open(root)
        faults = FaultInjector(crash_at=phase)
        with self.assertRaises(InjectedCrash):
            compact_files(cat, CRASH_TARGETS, label="crash-test", faults=faults)
        cat.close()  # releases the lock, like process exit would
        report = recover_catalog(root)
        cat2 = Catalog.open(root)
        ver = cat2.verify_expected(self.expected)
        cat2.close()
        return root, report, ver

    def test_crash_after_stage_rolls_back(self):
        root, rec, ver = self._crash_and_recover("after_stage")
        self.assertTrue(ver["ok"], ver["mismatches"][:3])
        self.assertGreater(rec.orphan_bytes, 0)  # complete .staging output removed
        self.assertTrue(any(n.endswith(".staging") or "staging" in n
                            for n in rec.removed_orphan_files))
        # Inputs untouched and still referenced by the old manifest.
        for p in ("cold/c-000001.cold", "hot/h-000002.log", "hot/h-000003.log"):
            self.assertTrue(os.path.exists(os.path.join(root, p)))

    def test_crash_after_manifest_before_current_switch_rolls_back(self):
        root, rec, ver = self._crash_and_recover("after_manifest")
        self.assertTrue(ver["ok"], ver["mismatches"][:3])
        # The renamed-but-uncommitted cold output is orphaned and removed.
        self.assertGreater(rec.orphan_bytes, 0)
        self.assertFalse(os.path.exists(os.path.join(root, "cold", "c-000002.cold")))
        for p in ("cold/c-000001.cold", "hot/h-000002.log", "hot/h-000003.log"):
            self.assertTrue(os.path.exists(os.path.join(root, p)))

    def test_crash_after_commit_finishes_gc(self):
        root, rec, ver = self._crash_and_recover("after_commit")
        self.assertTrue(ver["ok"], ver["mismatches"][:3])
        # Committed manifest carries exactly the three target files as obsolete.
        self.assertEqual(rec.obsolete_bytes, self.target_bytes)
        self.assertEqual(rec.deleted_now_bytes, self.target_bytes)
        for p in ("cold/c-000001.cold", "hot/h-000002.log", "hot/h-000003.log"):
            self.assertFalse(os.path.exists(os.path.join(root, p)))
        # The new merged cold file is present and serves the 80 live keys.
        self.assertTrue(os.path.exists(os.path.join(root, "cold", "c-000002.cold")))
        cat = Catalog.open(root)
        self.assertEqual(cat.get("legacy-0040").tier, "cold")
        # The explicit 3-file set IS the full legacy chain in this fixture
        # (c1 v1 + h2 v2 + h3 dels), so the 40 deleted keys are fully purged.
        self.assertEqual(cat.get("legacy-0000").status, "absent")
        cat.close()

    def test_crash_after_first_delete_recovery_accounts_exactly(self):
        root, rec, ver = self._crash_and_recover("after_delete_one")
        self.assertTrue(ver["ok"], ver["mismatches"][:3])
        self.assertEqual(rec.obsolete_bytes, self.target_bytes)
        # First obsolete entry is c-000001 (deleted by the crashed process);
        # recovery unlinks the remaining two.
        self.assertGreater(rec.already_absent_bytes, 0)
        self.assertGreater(rec.deleted_now_bytes, 0)
        self.assertEqual(
            rec.deleted_now_bytes + rec.already_absent_bytes,
            rec.obsolete_bytes)
        for p in ("cold/c-000001.cold", "hot/h-000002.log", "hot/h-000003.log"):
            self.assertFalse(os.path.exists(os.path.join(root, p)))

    def test_enospc_mid_write_aborts_cleanly(self):
        root = self._clone("enospc")
        cat = Catalog.open(root)
        faults = FaultInjector(enospc_after_bytes=3000)
        with self.assertRaises(DiskSpaceError):
            compact_files(cat, CRASH_TARGETS, label="enospc", faults=faults)
        cat.close()
        # Partial staging must have been removed by the abort path.
        cold = os.path.join(root, "cold")
        self.assertFalse(any(n.endswith(".staging") for n in os.listdir(cold)))
        rec = recover_catalog(root)
        self.assertEqual(rec.orphan_bytes, 0)
        cat2 = Catalog.open(root)
        ver = cat2.verify_expected(self.expected)
        self.assertTrue(ver["ok"], ver["mismatches"][:3])
        cat2.close()
        # Nothing was committed: all targets still present.
        for p in ("cold/c-000001.cold", "hot/h-000002.log", "hot/h-000003.log"):
            self.assertTrue(os.path.exists(os.path.join(root, p)))


class SpaceDecisionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.template = tempfile.mkdtemp(prefix="ocat-space-template-")
        build_trap_catalog(os.path.join(cls.template, "base"))
        cls.expected = trap_expected()

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.template, ignore_errors=True)

    def test_tight_budget_refuses_output_bearing_compactions(self):
        root = os.path.join(self.template, "tight")
        shutil.copytree(os.path.join(self.template, "base"), root)
        used = dir_size_bytes(root)
        budget = SpaceBudget(root, capacity_bytes=used - 4096, reserve_bytes=32768)
        # effective_free is clamped at 0; any positive output must be refused.
        self.assertEqual(budget.effective_free(), 0)
        fits, _free, reason = budget.can_fit(1)
        self.assertFalse(fits)
        self.assertTrue(reason)
        cat = Catalog.open(root)
        before = cat.data_bytes()
        reports = organize(cat, "heat", rounds=2, budget=budget)
        # No compaction that writes a new cold file may be approved; a
        # zero-output purge-only transaction (delete-dense garbage) is safe and
        # may still run because it only frees space.
        positive = [r for r in reports if r.approved and r.output_bytes > 0]
        self.assertEqual(positive, [])
        ver = cat.verify_expected(self.expected)
        self.assertTrue(ver["ok"])
        cat.close()
        # The catalog remains fully restartable after the pressure decisions.
        cat2 = Catalog.open(root)
        self.assertTrue(cat2.verify_expected(self.expected)["ok"])
        cat2.close()

    def test_organize_emits_blocked_report_when_only_candidate_does_not_fit(self):
        root = tempfile.mkdtemp(prefix="ocat-block-")
        try:
            cat = Catalog.open(root, create=True, hot_segment_bytes=10 ** 12)
            for i in range(20):
                cat.put(f"k-{i:04d}", b"v" * 100)
            cat.roll_segment()  # h-000001 sealed; h-000002 active empty
            cat.close()
            used = dir_size_bytes(root)
            budget = SpaceBudget(root, capacity_bytes=used, reserve_bytes=10 ** 9)
            self.assertEqual(budget.effective_free(), 0)
            cat = Catalog.open(root)
            reports = organize(cat, "heat", rounds=1, budget=budget)
            self.assertEqual(len(reports), 1)
            self.assertFalse(reports[0].approved)
            self.assertIn("capacity", reports[0].blocked_reason)
            ver = cat.verify_expected({f"k-{i:04d}": (b"v" * 100).hex()
                                       for i in range(20)})
            self.assertTrue(ver["ok"])
            cat.close()
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_moderate_budget_falls_back_to_fitting_candidate(self):
        root = os.path.join(self.template, "moderate")
        shutil.copytree(os.path.join(self.template, "base"), root)
        used = dir_size_bytes(root)
        budget = SpaceBudget(root, capacity_bytes=used + 120_000, reserve_bytes=8192)
        cat = Catalog.open(root)
        reports = organize(cat, "heat", rounds=3, budget=budget)
        committed = [r for r in reports if r.approved and r.committed_generation]
        self.assertGreaterEqual(len(committed), 1)
        # Every committed round produced a real output or a purge-only commit.
        for r in committed:
            self.assertGreaterEqual(r.output_bytes, 0)
        self.assertTrue(any(r.output_bytes > 0 for r in committed))
        ver = cat.verify_expected(self.expected)
        self.assertTrue(ver["ok"], ver["mismatches"][:3])
        cat.close()
        cat2 = Catalog.open(root)
        self.assertTrue(cat2.verify_expected(self.expected)["ok"])
        cat2.close()

    def test_can_fit_math(self):
        d = tempfile.mkdtemp(prefix="ocat-budget-")
        try:
            os.makedirs(os.path.join(d, "sub"))
            with open(os.path.join(d, "sub", "f"), "wb") as f:
                f.write(b"x" * 1000)
            b = SpaceBudget(d, capacity_bytes=10_000, reserve_bytes=2_000)
            self.assertEqual(b.used_bytes(), 1000)
            ok, free, _ = b.can_fit(6_000)
            self.assertTrue(ok)
            self.assertEqual(free, 7_000)  # 10000 - 1000 - 2000
            ok2, _, reason = b.can_fit(7_001)
            self.assertFalse(ok2)
            self.assertTrue(reason)
        finally:
            shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
