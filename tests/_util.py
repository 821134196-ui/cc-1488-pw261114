"""Shared fixtures/helpers for the objectcatalog test suite."""
import os
import shutil
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from objectcatalog.catalog import Catalog  # noqa: E402
from objectcatalog.compact import compact_files  # noqa: E402


def legacy_v2(i: int) -> bytes:
    return (f"v2-{i:04d}-".encode() * 4)[: 64]


def build_trap_catalog(root: str) -> str:
    """Small deterministic twin of the demo's trap layout.

    h-000001: legacy v1 (baseline-compacted to c-000001)
    h-000002: legacy v2 overwrites for all 120 keys
    h-000003: DELETEs of legacy-0000..0039 (cross-tier tombstone trap)
    h-000004: dd-* PUT+DEL delete-dense zone
    h-000005: batch-* cold values
    h-000006: empty active segment
    """
    shutil.rmtree(root, ignore_errors=True)
    cat = Catalog.open(root, create=True, hot_segment_bytes=10 ** 12)
    try:
        for i in range(120):
            cat.put(f"legacy-{i:04d}", bytes((i * 7 + 1) & 0xFF for _ in range(96)))
        cat.roll_segment()
        compact_files(cat, ["h-000001"], label="baseline")

        for i in range(120):
            cat.put(f"legacy-{i:04d}", legacy_v2(i))
        cat.roll_segment()

        for i in range(40):
            cat.delete(f"legacy-{i:04d}")
        cat.roll_segment()

        for i in range(120):
            cat.put(f"dd-{i:04d}", b"d" * 80)
            cat.delete(f"dd-{i:04d}")
        cat.roll_segment()

        for i in range(100):
            cat.put(f"batch-{i:04d}", b"b" * 256)
        cat.roll_segment()
    finally:
        cat.close()
    return root


def trap_expected() -> dict:
    expected = {}
    for i in range(120):
        key = f"legacy-{i:04d}"
        expected[key] = None if i < 40 else legacy_v2(i).hex()
    for i in range(120):
        expected[f"dd-{i:04d}"] = None
    for i in range(100):
        expected[f"batch-{i:04d}"] = (b"b" * 256).hex()
    return expected


CRASH_TARGETS = ["c-000001", "h-000002", "h-000003"]
