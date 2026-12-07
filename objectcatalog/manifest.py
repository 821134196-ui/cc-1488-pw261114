"""Generationed manifest, atomic CURRENT pointer and crash recovery.

Commit protocol for a compaction (all steps are crash-safe)::

  1. write new cold files as ``cold/c-XXXXXX.cold.staging``, fsync
  2. atomic-rename them to their final ``cold/c-XXXXXX.cold`` names, fsync dir
  3. write ``meta/manifests/m-<gen>.json`` (lists new cold files + obsolete inputs)
  4. atomically replace ``meta/CURRENT`` -> that manifest   <-- commit point
  5. unlink obsolete input files, fsync directories, append ledger

Recovery treats CURRENT as the only commit point: an unreferenced final cold
file or a staged file belongs to an uncommitted transaction and is removed;
files in the committed manifest's ``obsolete`` list are deleted (finishing
step 5). Referenced files must exist or the catalog is declared corrupt rather
than silently compressed into a non-restartable state.
"""
from __future__ import annotations

import fcntl
import json
import os
import shutil
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Optional

from .model import (
    COLD_DIR,
    CURRENT_NAME,
    HOT_DIR,
    MANIFEST_DIR,
    META_DIR,
    TMP_DIR,
    CatalogCorrupt,
    RecoveryReport,
    TornTail,
)
from .framing import scan_frames
from .space import fsync_dir


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def meta_dir(root: str) -> str:
    return os.path.join(root, META_DIR)


def manifest_dir(root: str) -> str:
    return os.path.join(meta_dir(root), MANIFEST_DIR)


def current_path(root: str) -> str:
    return os.path.join(meta_dir(root), CURRENT_NAME)


def lock_path(root: str) -> str:
    return os.path.join(meta_dir(root), "catalog.lock")


def acquire_lock(root: str) -> int:
    os.makedirs(meta_dir(root), exist_ok=True)
    fd = os.open(lock_path(root), os.O_RDWR | os.O_CREAT, 0o644)
    fcntl.flock(fd, fcntl.LOCK_EX)
    return fd


def release_lock(fd: int) -> None:
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


@contextmanager
def catalog_lock(root: str):
    fd = acquire_lock(root)
    try:
        yield fd
    finally:
        release_lock(fd)


def initialize_root(root: str) -> dict:
    """Create a fresh catalog layout with generation-1 empty manifest."""
    os.makedirs(root, exist_ok=True)
    os.makedirs(os.path.join(root, HOT_DIR), exist_ok=True)
    os.makedirs(os.path.join(root, COLD_DIR), exist_ok=True)
    os.makedirs(manifest_dir(root), exist_ok=True)
    os.makedirs(os.path.join(root, TMP_DIR), exist_ok=True)
    hot0 = os.path.join(root, HOT_DIR, "h-000001.log")
    if not os.path.exists(hot0):
        with open(hot0, "wb") as f:
            pass
        fsync_dir(os.path.join(root, HOT_DIR))
    if not os.path.exists(current_path(root)):
        manifest = {
            "format": "objectcatalog-manifest",
            "version": 1,
            "generation": 1,
            "created_at": now_iso(),
            "note": "initial empty catalog",
            "cold": [],
            "obsolete": [],
            "compaction_id": None,
        }
        name = write_manifest(root, manifest)
        publish_current(root, name)
        manifest["_name"] = name
        return manifest
    return read_current_manifest(root)


def write_manifest(root: str, manifest: dict) -> str:
    mdir = manifest_dir(root)
    os.makedirs(mdir, exist_ok=True)
    gen = int(manifest["generation"])
    name = f"m-{gen:06d}.json"
    path = os.path.join(mdir, name)
    tmp = path + ".tmp"
    data = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode("utf-8")
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    fsync_dir(mdir)
    return name


def publish_current(root: str, manifest_name: str) -> None:
    path = current_path(root)
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        f.write((manifest_name + "\n").encode("utf-8"))
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    fsync_dir(meta_dir(root))


def read_current_manifest(root: str) -> dict:
    cp = current_path(root)
    if not os.path.exists(cp):
        raise CatalogCorrupt(f"CURRENT manifest pointer missing under {root}")
    with open(cp, "rb") as f:
        name = f.read().decode("utf-8").strip()
    path = os.path.join(manifest_dir(root), name)
    if not os.path.exists(path):
        raise CatalogCorrupt(f"CURRENT points at missing manifest {name}")
    with open(path, "r", encoding="utf-8") as f:
        manifest = json.load(f)
    manifest["_name"] = name
    return manifest


def next_file_id(root: str, kind: str, prefix: str, ext: str) -> str:
    """Next sequential file id for hot/cold data files."""
    directory = os.path.join(root, kind)
    max_n = 0
    if os.path.isdir(directory):
        for name in os.listdir(directory):
            if name.startswith(prefix) and name.endswith(ext):
                stem = name[len(prefix): -len(ext)]
                try:
                    max_n = max(max_n, int(stem))
                except ValueError:
                    continue
    return f"{prefix}{max_n + 1:06d}"


def _remove_path(path: str) -> int:
    size = 0
    if os.path.isfile(path) or os.path.islink(path):
        try:
            size = os.path.getsize(path)
        except OSError:
            pass
        os.unlink(path)
    return size


def recover_catalog(root: str, *, append_ledger: bool = True) -> RecoveryReport:
    """Reconcile an interrupted catalog. Idempotent and safe to rerun."""
    with catalog_lock(root):
        if not os.path.exists(current_path(root)):
            # Nothing committed yet; initialize an empty catalog rather than
            # leaving the workspace in a non-restartable half-state.
            initialize_root(root)
        manifest = read_current_manifest(root)
        report = RecoveryReport(root=root, manifest_generation=int(manifest["generation"]))

        # 1) Drop staging/temp debris from uncommitted transactions.
        tmp_dir = os.path.join(root, TMP_DIR)
        if os.path.isdir(tmp_dir):
            for name in os.listdir(tmp_dir):
                p = os.path.join(tmp_dir, name)
                report.removed_orphan_files.append(os.path.relpath(p, root))
                report.orphan_bytes += _remove_path(p) if os.path.isfile(p) else 0
                if os.path.isdir(p):
                    shutil.rmtree(p, ignore_errors=True)
        for d in (os.path.join(root, HOT_DIR), os.path.join(root, COLD_DIR)):
            if not os.path.isdir(d):
                continue
            for name in os.listdir(d):
                if name.endswith(".staging") or name.endswith(".tmp"):
                    p = os.path.join(d, name)
                    report.removed_orphan_files.append(os.path.relpath(p, root))
                    report.orphan_bytes += _remove_path(p)
        mdir = manifest_dir(root)
        if os.path.isdir(mdir):
            for name in os.listdir(mdir):
                if name.endswith(".tmp"):
                    report.removed_orphan_files.append(os.path.relpath(
                        os.path.join(mdir, name), root))
                    report.orphan_bytes += _remove_path(os.path.join(mdir, name))

        # 2) Finish deletion of files the committed manifest marked obsolete.
        for entry in manifest.get("obsolete", []):
            rel = entry["path"]
            p = os.path.join(root, rel)
            size = int(entry.get("size", 0))
            report.obsolete_bytes += size
            if os.path.exists(p):
                actual = _remove_path(p)
                report.deleted_now_bytes += actual
                report.deleted_obsolete.append({
                    "file_id": entry["file_id"], "path": rel, "size": actual,
                })
            else:
                report.already_absent_bytes += size

        # 3) Remove unreferenced final cold files (outputs of a transaction that
        #    never switched CURRENT -- rolled back). Hot logs are WAL truth and
        #    are never orphaned by manifest membership.
        live_cold = {c["file_id"] for c in manifest.get("cold", [])}
        cold_dir = os.path.join(root, COLD_DIR)
        if os.path.isdir(cold_dir):
            for name in sorted(os.listdir(cold_dir)):
                if not (name.startswith("c-") and name.endswith(".cold")):
                    continue
                file_id = name[: -len(".cold")]
                if file_id not in live_cold:
                    p = os.path.join(cold_dir, name)
                    sz = _remove_path(p)
                    report.removed_orphan_files.append(os.path.relpath(p, root))
                    report.orphan_bytes += sz
                    report.notes.append(
                        f"rolled back uncommitted cold output {file_id}")

        # 4) Verify every committed cold file is present.
        for c in manifest.get("cold", []):
            p = os.path.join(root, c["path"])
            if not os.path.exists(p):
                raise CatalogCorrupt(
                    f"committed cold file {c['file_id']} ({c['path']}) is missing; "
                    f"refusing to continue with a truncated catalog"
                )

        # 5) Repair a torn tail of the active hot segment (crash mid-append).
        hot_dir = os.path.join(root, HOT_DIR)
        active_id = None
        if os.path.isdir(hot_dir):
            ids = []
            for name in os.listdir(hot_dir):
                if name.startswith("h-") and name.endswith(".log"):
                    try:
                        ids.append(int(name[2:-4]))
                    except ValueError:
                        continue
            if ids:
                active_id = f"h-{max(ids):06d}"
        if active_id:
            ap = os.path.join(hot_dir, active_id + ".log")
            try:
                scan_frames(ap)
            except TornTail as e:
                old_size = os.path.getsize(ap)
                with open(ap, "r+b") as f:
                    f.truncate(e.valid_end)
                    f.flush()
                    os.fsync(f.fileno())
                report.truncated_torn_bytes += max(0, old_size - e.valid_end)
                report.notes.append(
                    f"truncated {old_size - e.valid_end} torn bytes of "
                    f"{active_id} at offset {e.valid_end}")

        fsync_dir(hot_dir)
        fsync_dir(cold_dir)
        fsync_dir(mdir)

        if append_ledger:
            ledger = os.path.join(meta_dir(root), "recovery-ledger.jsonl")
            line = json.dumps({
                "ts": now_iso(),
                "generation": report.manifest_generation,
                "obsolete_bytes": report.obsolete_bytes,
                "deleted_now_bytes": report.deleted_now_bytes,
                "already_absent_bytes": report.already_absent_bytes,
                "orphan_bytes": report.orphan_bytes,
                "removed_orphan_files": report.removed_orphan_files,
                "notes": report.notes,
            }, sort_keys=True) + "\n"
            with open(ledger, "a", encoding="utf-8") as f:
                f.write(line)
                f.flush()
                os.fsync(f.fileno())
        return report
