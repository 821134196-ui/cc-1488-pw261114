"""Constants, exceptions and shared data structures."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

# ---------------------------------------------------------------- formats
MAGIC = b"OCAT"          # every data frame starts with this
FRAME_VERSION = 1
OP_PUT = 1
OP_DEL = 2

# Header layout (big-endian): magic(4) ver(1) flags(1) seq(u64) keylen(u32)
#                              vallen(u64) op(u8)
HEADER_STRUCT = ">4sBBQIQB"
HEADER_SIZE = 27
CRC_SIZE = 4
FRAME_OVERHEAD = HEADER_SIZE + CRC_SIZE  # 31 + key bytes + value bytes

COLD_MAGIC = b"OCOLD001"   # 8-byte footer magic
FOOTER_STRUCT = ">QQI8s"   # index_offset(u64) index_len(u64) index_crc(u32) magic(8)
FOOTER_SIZE = 28
INDEX_ENTRY_STRUCT = ">IQBQI"  # keylen(u32) seq(u64) op(u8) offset(u64) frame_len(u32)
INDEX_ENTRY_FIXED = 4 + 8 + 1 + 8 + 4  # 25

CURRENT_NAME = "CURRENT"
MANIFEST_DIR = "manifests"
HOT_DIR = "hot"
COLD_DIR = "cold"
META_DIR = "meta"
TMP_DIR = "tmp"
LOCK_NAME = "catalog.lock"
HEAT_NAME = "heat.json"
LEDGER_NAME = "reclaim-ledger.jsonl"
RECOVERY_LEDGER_NAME = "recovery-ledger.jsonl"

# Defaults chosen so the deterministic demo produces several segments/files.
DEFAULT_HOT_SEGMENT_BYTES = 256 * 1024
DEFAULT_RESERVE_BYTES = 64 * 1024
# Restart must always be possible: manifest rewrite + ledger append + lock/heat
# bookkeeping need a small, explicit headroom floor.
MIN_RESTART_RESERVE = 32 * 1024


class CatalogError(Exception):
    """Base class for all catalog errors."""


class CorruptFrame(CatalogError):
    """A complete frame failed CRC or structural validation."""


class TornTail(CatalogError):
    """A log ends with a partial frame (crash during append). ``valid_end`` is usable."""

    def __init__(self, message: str, valid_end: int):
        super().__init__(message)
        self.valid_end = valid_end


class CatalogCorrupt(CatalogError):
    """The on-disk catalog cannot be made restartable."""


class DiskSpaceError(CatalogError):
    """A write could not be placed within the capacity/reserve decision."""


class InjectedCrash(CatalogError):
    """Test/demo fault: simulates a process kill at a compaction checkpoint."""

    def __init__(self, phase: str):
        super().__init__(f"injected crash at phase: {phase}")
        self.phase = phase


# ---------------------------------------------------------------- records
@dataclass(frozen=True)
class Record:
    """One decoded data frame."""

    seq: int
    key: str
    op: int
    value: bytes
    offset: int          # offset of the frame inside its file
    frame_len: int       # total encoded frame length incl. CRC

    @property
    def is_delete(self) -> bool:
        return self.op == OP_DEL


@dataclass(frozen=True)
class Loc:
    """Location of a record in a live file (the catalog version index)."""

    seq: int
    key: str
    op: int
    file_id: str
    kind: str            # "hot" | "cold"
    path: str            # absolute path
    offset: int
    frame_len: int

    def to_record_meta(self) -> dict:
        return {
            "seq": self.seq, "key": self.key, "op": self.op,
            "file_id": self.file_id, "kind": self.kind,
            "offset": self.offset, "frame_len": self.frame_len,
        }


@dataclass
class GetResult:
    key: str
    status: str          # "ok" | "deleted" | "absent"
    tier: Optional[str]  # "hot" | "cold" | None
    seq: Optional[int] = None
    value: bytes = b""

    @property
    def found(self) -> bool:
        return self.status == "ok"


@dataclass
class FileStat:
    file_id: str
    kind: str
    path: str
    size: int
    records: int
    sealed: bool
    min_key: Optional[str] = None
    max_key: Optional[str] = None


@dataclass
class CompactionRoundReport:
    round: int
    policy: str
    candidate_id: str
    file_ids: list[str] = field(default_factory=list)
    score: float = 0.0
    score_detail: dict = field(default_factory=dict)
    approved: bool = True
    decision_reason: str = ""
    committed_generation: Optional[int] = None
    input_bytes: int = 0
    output_bytes: int = 0
    physical_freed_bytes: int = 0
    net_reclaimed_bytes: int = 0
    purged_record_bytes: int = 0
    records_in: int = 0
    records_out: int = 0
    tombstones_kept: int = 0
    keys_purged: int = 0
    safety_notes: list[str] = field(default_factory=list)
    blocked_reason: Optional[str] = None

    def to_dict(self) -> dict:
        return dict(self.__dict__)


@dataclass
class RecoveryReport:
    root: str
    manifest_generation: int
    deleted_obsolete: list[dict] = field(default_factory=list)
    obsolete_bytes: int = 0          # exact sizes recorded in the committed manifest
    deleted_now_bytes: int = 0        # bytes actually unlinked during this recovery
    already_absent_bytes: int = 0
    removed_orphan_files: list[str] = field(default_factory=list)
    orphan_bytes: int = 0
    truncated_torn_bytes: int = 0
    ok: bool = True
    notes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return dict(self.__dict__)
