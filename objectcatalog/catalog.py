"""The Catalog engine: hot WAL writes, cross-tier point reads, index rebuild."""
from __future__ import annotations

import json
import os
from typing import BinaryIO, Optional

from . import framing
from .model import (
    COLD_DIR,
    HEAT_NAME,
    HOT_DIR,
    OP_DEL,
    OP_PUT,
    CatalogCorrupt,
    FileStat,
    GetResult,
    Loc,
    Record,
)
from .manifest import (
    acquire_lock,
    initialize_root,
    read_current_manifest,
    recover_catalog,
    release_lock,
)
from .space import atomic_write_bytes, data_dir_size


class Catalog:
    """A two-tier object directory rooted at ``root``.

    The hot tier is the append-only ``hot/h-*.log`` WAL (the highest-id file is
    the active segment). The cold tier is the committed set of immutable
    ``cold/c-*.cold`` merged files listed by the current manifest.
    """

    def __init__(self, root: str, hot_segment_bytes: int = 256 * 1024):
        self.root = os.path.abspath(root)
        self.hot_segment_bytes = hot_segment_bytes
        self.manifest: dict = {}
        self._lock_fd: Optional[int] = None
        self._active_fd: Optional[int] = None
        self._read_handles: dict[str, BinaryIO] = {}
        self.active_hot_id: str = "h-000001"
        self.active_size: int = 0
        self.versions: dict[str, list[Loc]] = {}
        self.latest: dict[str, Loc] = {}
        self.files: dict[str, dict] = {}
        self.heat: dict[str, dict] = {}
        self.seq_next: int = 1
        self._heat_dirty = False
        self.metrics = {"get_total": 0, "hot_hit": 0, "cold_hit": 0,
                        "deleted": 0, "absent": 0}

    # ------------------------------------------------------------ lifecycle
    @classmethod
    def open(cls, root: str, *, create: bool = False,
             hot_segment_bytes: int = 256 * 1024, recover: bool = True) -> "Catalog":
        if create or not os.path.exists(os.path.join(root, "meta", "CURRENT")):
            initialize_root(root)
        if recover:
            recover_catalog(root)
        cat = cls(root, hot_segment_bytes=hot_segment_bytes)
        cat._lock_fd = acquire_lock(root)
        try:
            cat._load_heat()
            cat.reload()
            cat._open_active_segment()
        except Exception:
            release_lock(cat._lock_fd)
            cat._lock_fd = None
            raise
        return cat

    def close(self) -> None:
        try:
            if self._heat_dirty:
                self.save_heat()
        finally:
            self._close_read_handles()
            if self._active_fd is not None:
                try:
                    os.fsync(self._active_fd)
                except OSError:
                    pass
                os.close(self._active_fd)
                self._active_fd = None
            if self._lock_fd is not None:
                release_lock(self._lock_fd)
                self._lock_fd = None

    def _close_read_handles(self) -> None:
        for fh in self._read_handles.values():
            try:
                fh.close()
            except OSError:
                pass
        self._read_handles.clear()

    def _read_loc_frame(self, loc: Loc) -> Record:
        fh = self._read_handles.get(loc.path)
        if fh is None:
            fh = open(loc.path, "rb")
            self._read_handles[loc.path] = fh
        return framing.read_frame_at_handle(fh, loc.offset)

    def __enter__(self) -> "Catalog":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    # ------------------------------------------------------------ heat
    def heat_path(self) -> str:
        return os.path.join(self.root, "meta", HEAT_NAME)

    def _load_heat(self) -> None:
        p = self.heat_path()
        if os.path.exists(p):
            try:
                with open(p, "r", encoding="utf-8") as f:
                    doc = json.load(f)
                self.heat = doc.get("heat", {})
            except (json.JSONDecodeError, OSError):
                self.heat = {}

    def save_heat(self) -> None:
        atomic_write_bytes(
            self.heat_path(),
            (json.dumps({"format": "objectcatalog-heat", "heat": self.heat},
                        sort_keys=True) + "\n").encode("utf-8"),
        )
        self._heat_dirty = False

    def heat_reads(self, key: str) -> int:
        return int(self.heat.get(key, {}).get("reads", 0))

    def _touch_heat(self, key: str) -> None:
        entry = self.heat.setdefault(key, {"reads": 0})
        entry["reads"] = int(entry.get("reads", 0)) + 1
        self._heat_dirty = True

    # ------------------------------------------------------------ index
    def reload(self) -> None:
        """(Re)build the version index from the hot WAL directory + cold indexes."""
        self._close_read_handles()
        self.manifest = read_current_manifest(self.root)
        # Recovery has already finished obsolete deletion in this process's
        # open path; the in-memory manifest must not re-request those deletes.
        self.manifest["obsolete"] = []
        self.versions = {}
        self.latest = {}
        self.files = {}
        max_seq = 0

        hot_dir = os.path.join(self.root, HOT_DIR)
        hot_ids: list[str] = []
        if os.path.isdir(hot_dir):
            for name in sorted(os.listdir(hot_dir)):
                if not (name.startswith("h-") and name.endswith(".log")):
                    continue
                file_id = name[: -len(".log")]
                path = os.path.join(hot_dir, name)
                records = framing.scan_frames(path)
                hot_ids.append(file_id)
                self.files[file_id] = {
                    "file_id": file_id, "kind": "hot", "path": path,
                    "relpath": f"{HOT_DIR}/{name}",
                    "size": os.path.getsize(path),
                    "records": len(records), "sealed": True,
                }
                for r in records:
                    max_seq = max(max_seq, r.seq)
                    self._add_loc(Loc(
                        seq=r.seq, key=r.key, op=r.op, file_id=file_id,
                        kind="hot", path=path, offset=r.offset,
                        frame_len=r.frame_len,
                    ))
        if hot_ids:
            self.active_hot_id = max(hot_ids, key=lambda x: int(x[2:]))
            # The highest-numbered segment is the append target (its fd may be
            # held open across a reload); every other hot segment is sealed.
            self.files[self.active_hot_id]["sealed"] = False

        for c in self.manifest.get("cold", []):
            file_id = c["file_id"]
            path = os.path.join(self.root, c["path"])
            if not os.path.exists(path):
                raise CatalogCorrupt(f"committed cold file missing: {c['path']}")
            entries, _meta = framing.read_cold_index(path)
            self.files[file_id] = {
                "file_id": file_id, "kind": "cold", "path": path,
                "relpath": c["path"], "size": os.path.getsize(path),
                "records": len(entries), "sealed": True,
                "min_key": c.get("min_key"), "max_key": c.get("max_key"),
            }
            for e in entries:
                max_seq = max(max_seq, e["seq"])
                self._add_loc(Loc(
                    seq=e["seq"], key=e["key"], op=e["op"], file_id=file_id,
                    kind="cold", path=path, offset=e["offset"],
                    frame_len=e["frame_len"],
                ))

        for key, locs in self.versions.items():
            locs.sort(key=lambda l: l.seq)
            self.latest[key] = locs[-1]
        self.seq_next = max_seq + 1

    def _add_loc(self, loc: Loc) -> None:
        self.versions.setdefault(loc.key, []).append(loc)

    def _open_active_segment(self) -> None:
        path = self.files[self.active_hot_id]["path"]
        self._active_fd = os.open(path, os.O_WRONLY | os.O_APPEND)
        self.active_size = os.fstat(self._active_fd).st_size
        # The active segment is the only hot file allowed to receive writes.
        self.files[self.active_hot_id]["sealed"] = False

    # ------------------------------------------------------------ writes
    def _next_seq(self) -> int:
        seq = self.seq_next
        self.seq_next += 1
        return seq

    def _write_frame(self, seq: int, key: str, op: int, value: bytes) -> Loc:
        frame = framing.encode_frame(seq, key, op, value)
        if self.hot_segment_bytes and self.active_size > 0 and \
                self.active_size + len(frame) > self.hot_segment_bytes:
            self.roll_segment()
        offset = self.active_size
        view = memoryview(frame)
        while view:
            written = os.write(self._active_fd, view)
            view = view[written:]
        os.fsync(self._active_fd)
        self.active_size += len(frame)
        self.files[self.active_hot_id]["size"] = self.active_size
        self.files[self.active_hot_id]["records"] += 1
        loc = Loc(
            seq=seq, key=key, op=op, file_id=self.active_hot_id,
            kind="hot", path=self.files[self.active_hot_id]["path"],
            offset=offset, frame_len=len(frame),
        )
        self._add_loc(loc)
        self.versions.setdefault(key, []).sort(key=lambda l: l.seq)
        self.latest[key] = self.versions[key][-1]
        return loc

    def roll_segment(self) -> str:
        """Seal the active hot segment and create a new empty one."""
        old_id = self.active_hot_id
        if old_id in self.files:
            self.files[old_id]["sealed"] = True
        if self._active_fd is not None:
            os.fsync(self._active_fd)
            os.close(self._active_fd)
            self._active_fd = None
        from .manifest import next_file_id
        new_id = next_file_id(self.root, HOT_DIR, "h-", ".log")
        path = os.path.join(self.root, HOT_DIR, new_id + ".log")
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        os.fsync(fd)
        os.close(fd)
        self.active_hot_id = new_id
        self.active_size = 0
        self._active_fd = os.open(path, os.O_WRONLY | os.O_APPEND)
        self.files[new_id] = {
            "file_id": new_id, "kind": "hot", "path": path,
            "relpath": f"{HOT_DIR}/{new_id}.log",
            "size": 0, "records": 0, "sealed": False,
        }
        return new_id

    def put(self, key: str, value) -> int:
        if isinstance(value, str):
            value = value.encode("utf-8")
        seq = self._next_seq()
        self._write_frame(seq, key, OP_PUT, bytes(value))
        return seq

    def delete(self, key: str) -> int:
        seq = self._next_seq()
        self._write_frame(seq, key, OP_DEL, b"")
        return seq

    # ------------------------------------------------------------ reads
    def get(self, key: str, *, track_heat: bool = True) -> GetResult:
        self.metrics["get_total"] += 1
        if track_heat:
            self._touch_heat(key)
        loc = self.latest.get(key)
        if loc is None:
            self.metrics["absent"] += 1
            return GetResult(key=key, status="absent", tier=None)
        if loc.op == OP_DEL:
            self.metrics["deleted"] += 1
            if loc.kind == "cold":
                self.metrics["cold_hit"] += 1
            else:
                self.metrics["hot_hit"] += 1
            return GetResult(key=key, status="deleted", tier=loc.kind, seq=loc.seq)
        rec = self._read_loc_frame(loc)
        if rec.seq != loc.seq or rec.key != key or rec.op != OP_PUT:
            raise CatalogCorrupt(
                f"index/record mismatch for {key} at {loc.path}:{loc.offset}")
        if loc.kind == "cold":
            self.metrics["cold_hit"] += 1
        else:
            self.metrics["hot_hit"] += 1
        return GetResult(key=key, status="ok", tier=loc.kind,
                         seq=loc.seq, value=rec.value)

    def read_record(self, loc: Loc) -> Record:
        return self._read_loc_frame(loc)

    def file_records(self, file_id: str) -> list[Record]:
        """All records contained in a live file (data region for cold files)."""
        finfo = self.files[file_id]
        if finfo["kind"] == "hot":
            return framing.scan_frames(finfo["path"])
        _entries, meta = framing.read_cold_index(finfo["path"])
        return framing.scan_frames(finfo["path"], end=meta["data_bytes"])

    # ------------------------------------------------------------ introspection
    def hot_file_ids(self, *, include_active: bool = False) -> list[str]:
        ids = [fid for fid, f in self.files.items() if f["kind"] == "hot"]
        ids.sort(key=lambda x: int(x[2:]))
        if not include_active:
            ids = [fid for fid in ids if fid != self.active_hot_id]
        return ids

    def cold_file_ids(self) -> list[str]:
        return sorted(
            (fid for fid, f in self.files.items() if f["kind"] == "cold"),
            key=lambda x: int(x[2:]),
        )

    def all_data_file_ids(self) -> list[str]:
        return self.hot_file_ids(include_active=True) + self.cold_file_ids()

    def file_stats(self) -> list[FileStat]:
        out = []
        for fid, f in sorted(self.files.items(), key=lambda kv: (kv[1]["kind"], kv[0])):
            min_key = max_key = None
            if f["kind"] == "cold":
                min_key, max_key = f.get("min_key"), f.get("max_key")
            else:
                recs = self.file_records(fid)
                keys = [r.key for r in recs]
                if keys:
                    min_key, max_key = min(keys), max(keys)
            out.append(FileStat(
                file_id=fid, kind=f["kind"], path=f["path"], size=f["size"],
                records=f["records"], sealed=f["sealed"],
                min_key=min_key, max_key=max_key,
            ))
        return out

    def data_bytes(self) -> int:
        return data_dir_size(self.root)

    def key_count(self) -> int:
        return len(self.latest)

    def verify_expected(self, expected: dict, *, track_heat: bool = False) -> dict:
        """Check every key in ``expected``.

        expected maps key -> ``None`` (must be absent/deleted) or a hex string
        (exact expected value bytes). Returns a structured verification report.
        """
        checked = 0
        mismatches = []
        tier_counts = {"hot": 0, "cold": 0, "none": 0}
        for key, want in expected.items():
            checked += 1
            res = self.get(key, track_heat=track_heat)
            tier_counts[res.tier or "none"] += 1
            if want is None:
                if res.found:
                    mismatches.append({
                        "key": key, "problem": "expected deleted/absent",
                        "actual_status": res.status, "tier": res.tier,
                        "value_hex": res.value.hex()[:128],
                    })
            else:
                want_bytes = bytes.fromhex(want) if isinstance(want, str) else bytes(want)
                if res.status != "ok" or res.value != want_bytes:
                    mismatches.append({
                        "key": key,
                        "problem": "value mismatch",
                        "actual_status": res.status, "tier": res.tier,
                        "expected_len": len(want_bytes),
                        "actual_len": len(res.value),
                        "expected_hex_prefix": want_bytes[:32].hex(),
                        "actual_hex_prefix": res.value[:32].hex(),
                    })
        return {
            "checked": checked,
            "mismatches": mismatches,
            "ok": not mismatches,
            "tier_counts": tier_counts,
        }
