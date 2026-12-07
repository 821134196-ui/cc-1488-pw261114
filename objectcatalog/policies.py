"""Compaction candidate generation and the two compared scheduling policies.

Policy ``heat`` (按访问热度推进):
    Advance the hot->cold merge frontier in access-heat order. Candidates that
    currently host *winning live records* are ranked by the mean read heat of
    those records (coldest first), with the amount of cold payload as the
    deterministic tie-break; pure garbage candidates (whose winning records
    live in other files) are deprioritized. Only candidates containing hot
    files are selected for tier progression.

Policy ``delete-density`` (优先清理删除密集区):
    Rank every candidate by the exact fraction of its encoded record bytes that
    the merge plan can purge (stale versions + fully-resolved delete chains),
    then by absolute purged bytes and delete-record count. This attacks
    delete-dense / garbage-heavy regions first and maximizes immediate reclaim.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Optional

from .model import OP_DEL

if TYPE_CHECKING:
    from .catalog import Catalog


@dataclass
class CandidateSpec:
    candidate_id: str
    file_ids: list[str]
    kind: str                 # "singleton-hot" | "singleton-cold" | "region"
    keys: set[str] = field(default_factory=set)
    total_bytes: int = 0
    contains_hot: bool = False

    def to_dict(self) -> dict:
        return {
            "candidate_id": self.candidate_id,
            "file_ids": self.file_ids,
            "kind": self.kind,
            "keys": sorted(self.keys),
            "key_count": len(self.keys),
            "total_bytes": self.total_bytes,
            "contains_hot": self.contains_hot,
        }


class _UnionFind:
    def __init__(self):
        self.parent: dict[str, str] = {}

    def add(self, x: str) -> None:
        self.parent.setdefault(x, x)

    def find(self, x: str) -> str:
        self.add(x)
        while self.parent[x] != x:
            self.parent[x] = self.parent[self.parent[x]]
            x = self.parent[x]
        return x

    def union(self, a: str, b: str) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self.parent[rb] = ra


def generate_candidates(catalog: "Catalog") -> list[CandidateSpec]:
    """Singleton per eligible file + connected regions of files sharing keys.

    The active hot segment (open for append) is never a compaction candidate.
    Region components capture multi-file version/delete chains (e.g. an old
    cold value + a hot overwrite + a hot tombstone) so the planner can apply
    the tombstone rule over the whole chain.
    """
    candidates: list[CandidateSpec] = []
    eligible_hot = set(catalog.hot_file_ids(include_active=False))
    cold = set(catalog.cold_file_ids())
    eligible = eligible_hot | cold

    def make_spec(file_ids: list[str], kind: str, cid: str) -> Optional[CandidateSpec]:
        ids = [fid for fid in file_ids if fid in eligible]
        if not ids:
            return None
        keys: set[str] = set()
        total = 0
        contains_hot = False
        for fid in ids:
            finfo = catalog.files[fid]
            total += int(finfo["size"])
            contains_hot = contains_hot or finfo["kind"] == "hot"
            for loc in catalog.versions.values():
                pass
        for key, locs in catalog.versions.items():
            if any(loc.file_id in set(ids) for loc in locs):
                keys.add(key)
        if not keys:
            return None
        return CandidateSpec(
            candidate_id=cid, file_ids=sorted(ids, key=lambda x: (x[0], int(x[2:]))),
            kind=kind, keys=keys, total_bytes=total, contains_hot=contains_hot,
        )

    for fid in sorted(eligible, key=lambda x: (x[0], int(x[2:]))):
        kind = "singleton-hot" if fid in eligible_hot else "singleton-cold"
        spec = make_spec([fid], kind, f"single:{fid}")
        if spec:
            candidates.append(spec)

    # Connected components via shared keys.
    uf = _UnionFind()
    for fid in eligible:
        uf.add(fid)
    for key, locs in catalog.versions.items():
        fids = [loc.file_id for loc in locs if loc.file_id in eligible]
        for fid in fids[1:]:
            uf.union(fids[0], fid)
    components: dict[str, list[str]] = {}
    for fid in eligible:
        components.setdefault(uf.find(fid), []).append(fid)
    for root, fids in components.items():
        if len(fids) < 2:
            continue
        fids_sorted = sorted(fids, key=lambda x: (x[0], int(x[2:])))
        cid = "region:" + "+".join(fids_sorted)
        spec = make_spec(fids_sorted, "region", cid)
        if spec:
            candidates.append(spec)
    return candidates


def _hosted_winners(catalog: "Catalog", cand: CandidateSpec) -> list[object]:
    """Latest record per key whose home file is inside this candidate."""
    idset = set(cand.file_ids)
    return [loc for loc in catalog.latest.values() if loc.file_id in idset]


def heat_rank_key(catalog: "Catalog", cand: CandidateSpec, plan) -> tuple:
    winners = _hosted_winners(catalog, cand)
    reads = [catalog.heat_reads(loc.key) for loc in winners]
    if reads:
        mean_heat = sum(reads) / len(reads)
        max_heat = max(reads)
        # Payload bytes of cold (zero-read) winning PUT records hosted here:
        # this is the amount of never-accessed object data the merge moves.
        cold_value_bytes = 0
        for loc in winners:
            if loc.op != OP_DEL and catalog.heat_reads(loc.key) == 0:
                cold_value_bytes += loc.frame_len
        has_live = 0
    else:
        mean_heat = float("inf")
        max_heat = float("inf")
        cold_value_bytes = 0
        has_live = 1  # deprioritize pure stale/garbage candidates
    # Ascending preference: live candidates first (has_live=0), coldest mean,
    # coldest max, then largest cold payload, then deterministic id.
    return (has_live, round(mean_heat, 6), max_heat, -cold_value_bytes, cand.candidate_id)


def delete_density_rank_key(catalog: "Catalog", cand: CandidateSpec, plan) -> tuple:
    ratio = getattr(plan, "purge_ratio", 0.0)
    purged = getattr(plan, "purged_record_bytes", 0)
    del_records = getattr(plan, "delete_records_in", 0)
    return (-round(ratio, 9), -purged, -del_records, cand.candidate_id)


POLICIES = ("heat", "delete-density")


def rank_candidates(
    catalog: "Catalog",
    policy: str,
    candidates: list[CandidateSpec],
    plans: dict,
) -> list[tuple[CandidateSpec, object, dict]]:
    """Return candidates sorted best-first for ``policy``.

    ``plans`` maps candidate_id -> CompactionPlan (duck-typed). Each entry also
    carries a ``detail`` dict with the scoring components for the report.
    """
    ranked = []
    for cand in candidates:
        plan = plans[cand.candidate_id]
        if policy == "heat":
            key = heat_rank_key(catalog, cand, plan)
            winners = _hosted_winners(catalog, cand)
            reads = [catalog.heat_reads(loc.key) for loc in winners]
            cold_value_bytes = sum(
                loc.frame_len for loc in winners
                if loc.op != OP_DEL and catalog.heat_reads(loc.key) == 0
            )
            detail = {
                "rank_key": [_json_safe(k) for k in key],
                "hosted_winners": len(winners),
                "mean_heat": (sum(reads) / len(reads)) if reads else None,
                "max_heat": max(reads) if reads else None,
                "cold_value_bytes": cold_value_bytes,
                "purge_ratio": plan.purge_ratio,
            }
            # Heat progression only moves candidates that contain hot files.
            if not cand.contains_hot:
                continue
        elif policy == "delete-density":
            key = delete_density_rank_key(catalog, cand, plan)
            detail = {
                "rank_key": [_json_safe(k) for k in key],
                "purge_ratio": plan.purge_ratio,
                "purged_record_bytes": plan.purged_record_bytes,
                "delete_records_in": plan.delete_records_in,
                "records_in": plan.records_in,
            }
        else:
            raise ValueError(f"unknown policy {policy!r}")
        ranked.append((cand, plan, detail))
    ranked.sort(key=lambda t: tuple(t[2]["rank_key"]))
    return ranked


def _json_safe(v):
    if isinstance(v, float) and (v != v or v in (float("inf"), float("-inf"))):
        return None
    return v
