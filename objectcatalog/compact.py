"""Compaction planning, crash-safe execution and retention decisions.

The central correctness rule (tombstone retention)
---------------------------------------------------
A merge rewrites a selected set of whole files ``S``. For every key, the
globally newest record (by monotonic ``seq``) is the authoritative state:

* if that newest record lives **outside** ``S``, every selected record for the
  key is stale and is dropped;
* if it lives **inside** ``S``, it must be reproduced in the output (the
  selected files are deleted after commit);
* when that authoritative record is a DELETE and an older value of the same key
  still lives in a file **outside** ``S``, the tombstone is emitted into the
  new cold file -- dropping it would let the older value resurrect;
* the DELETE may be elided (key fully purged) only when every older version of
  the key is also inside ``S`` and is removed by this transaction.

Accounting is exact: every frame has a known encoded length and every deleted
file's size is stat'd at unlink time; the report separates logical purged bytes,
physical bytes freed and net space delta.
"""
from __future__ import annotations

import json
import os
import uuid
from dataclasses import dataclass, field
from typing import Optional

from . import framing
from .catalog import Catalog
from .manifest import next_file_id, now_iso, publish_current, write_manifest
from .model import (
    COLD_DIR,
    LEDGER_NAME,
    META_DIR,
    OP_DEL,
    OP_PUT,
    FOOTER_SIZE,
    INDEX_ENTRY_FIXED,
    FRAME_OVERHEAD,
    CompactionRoundReport,
    InjectedCrash,
    Record,
)
from .policies import generate_candidates, rank_candidates
from .space import FaultInjector, SpaceBudget, fsync_dir


@dataclass
class OutRecord:
    seq: int
    key: str
    op: int
    value: bytes = b""


@dataclass
class CompactionPlan:
    candidate_id: str
    file_ids: list[str]
    input_bytes: int = 0
    input_frame_bytes: int = 0
    records_in: int = 0
    put_records_in: int = 0
    delete_records_in: int = 0
    outputs: list[OutRecord] = field(default_factory=list)
    output_data_bytes: int = 0
    output_index_bytes: int = 0
    output_file_bytes: int = 0
    purged_record_bytes: int = 0
    purge_ratio: float = 0.0
    tombstones_kept: int = 0
    keys_purged: int = 0
    keys_touched: int = 0
    safety_notes: list[str] = field(default_factory=list)


def plan_compaction(
    catalog: Catalog, file_ids: list[str], candidate_id: str = "manual",
    policy_label: str = "manual",
) -> CompactionPlan:
    """Compute the exact merge plan for the selected whole files."""
    idset = set(file_ids)
    plan = CompactionPlan(candidate_id=candidate_id, file_ids=list(file_ids))

    records_by_key: dict[str, list[Record]] = {}
    for fid in file_ids:
        if fid not in catalog.files:
            raise KeyError(f"unknown file in compaction set: {fid}")
        recs = catalog.file_records(fid)
        plan.input_bytes += int(catalog.files[fid]["size"])
        for r in recs:
            plan.records_in += 1
            plan.input_frame_bytes += r.frame_len
            if r.op == OP_DEL:
                plan.delete_records_in += 1
            elif r.op == OP_PUT:
                plan.put_records_in += 1
            records_by_key.setdefault(r.key, []).append(r)

    involved = set(records_by_key)
    for key, locs in catalog.versions.items():
        if any(loc.file_id in idset for loc in locs):
            involved.add(key)
    plan.keys_touched = len(involved)

    for key in sorted(involved):
        vers = sorted(catalog.versions.get(key, []), key=lambda l: l.seq)
        if not vers:
            continue
        newest = vers[-1]

        if newest.file_id not in idset:
            # Authoritative state is in an unselected file: all selected
            # records for this key are superseded and can be dropped.
            continue

        if newest.op == OP_DEL:
            older_outside = [
                v for v in vers
                if v.seq < newest.seq and v.file_id not in idset
            ]
            if older_outside:
                # THE safety rule: keep the tombstone; the overwritten old
                # value(s) still exist outside this compaction set.
                plan.tombstones_kept += 1
                outside = sorted({v.file_id for v in older_outside})
                plan.safety_notes.append(
                    f"retain DELETE key={key} seq={newest.seq} in output: "
                    f"older value(s) still in {outside}"
                )
                plan.outputs.append(OutRecord(newest.seq, key, OP_DEL, b""))
            else:
                # Every version (including the old values) is being removed in
                # this same transaction; the key can disappear entirely.
                plan.keys_purged += 1
                plan.safety_notes.append(
                    f"purge key={key}: DELETE seq={newest.seq} and all older "
                    f"versions are inside the compaction set"
                )
        else:
            rec = catalog.read_record(newest)
            plan.outputs.append(OutRecord(
                seq=newest.seq, key=key, op=OP_PUT, value=rec.value))

    plan.outputs.sort(key=lambda o: (o.key, o.seq))
    data_bytes = 0
    index_bytes = 0
    for o in plan.outputs:
        kb = o.key.encode("utf-8")
        data_bytes += FRAME_OVERHEAD + len(kb) + len(o.value)
        index_bytes += INDEX_ENTRY_FIXED + len(kb)
    plan.output_data_bytes = data_bytes
    plan.output_index_bytes = index_bytes
    plan.output_file_bytes = (
        data_bytes + index_bytes + FOOTER_SIZE if plan.outputs else 0
    )
    plan.purged_record_bytes = plan.input_frame_bytes - data_bytes
    plan.purge_ratio = (
        plan.purged_record_bytes / plan.input_frame_bytes
        if plan.input_frame_bytes else 0.0
    )
    return plan


def _append_ledger(root: str, entry: dict) -> None:
    path = os.path.join(root, META_DIR, LEDGER_NAME)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry, sort_keys=True, default=str) + "\n")
        f.flush()
        os.fsync(f.fileno())


def execute_plan(
    catalog: Catalog,
    plan: CompactionPlan,
    *,
    round_no: int = 0,
    policy: str = "manual",
    faults: Optional[FaultInjector] = None,
    compaction_id: Optional[str] = None,
) -> CompactionRoundReport:
    """Run the crash-safe compaction transaction described by ``plan``."""
    faults = faults or FaultInjector()
    compaction_id = compaction_id or f"cmp-{uuid.uuid4().hex[:10]}"
    root = catalog.root
    report = CompactionRoundReport(
        round=round_no, policy=policy, candidate_id=plan.candidate_id,
        file_ids=list(plan.file_ids),
        input_bytes=plan.input_bytes,
        purged_record_bytes=plan.purged_record_bytes,
        records_in=plan.records_in,
        records_out=len(plan.outputs),
        tombstones_kept=plan.tombstones_kept,
        keys_purged=plan.keys_purged,
        safety_notes=list(plan.safety_notes),
        score=plan.purge_ratio if policy == "delete-density" else 0.0,
    )

    staging_path: Optional[str] = None
    final_cold_id: Optional[str] = None
    out_size = 0
    new_generation = int(catalog.manifest.get("generation", 1)) + 1

    try:
        # Phase 1+2: build the new cold file under a staging name, then publish
        # it to its final name (same filesystem -> atomic rename).
        if plan.outputs:
            final_cold_id = next_file_id(root, COLD_DIR, "c-", ".cold")
            final_path = os.path.join(root, COLD_DIR, final_cold_id + ".cold")
            staging_path = final_path + ".staging"
            records = [
                Record(seq=o.seq, key=o.key, op=o.op, value=o.value,
                       offset=0, frame_len=0)
                for o in plan.outputs
            ]
            faults.checkpoint("before_stage_write")
            out_meta = framing.build_cold_file(
                staging_path, records, fault_writer=faults.writer_callback())
            out_size = int(out_meta["size"])
            if out_size != plan.output_file_bytes:
                raise CatalogAccountingError(
                    f"cold output size {out_size} != planned exact "
                    f"{plan.output_file_bytes}")
            faults.checkpoint("after_stage")
            os.replace(staging_path, final_path)
            staging_path = None
            fsync_dir(os.path.join(root, COLD_DIR))
            faults.checkpoint("after_rename")

        # Phase 3+4: new manifest generation + atomic CURRENT switch (commit).
        selected = set(plan.file_ids)
        new_cold = [
            dict(c) for c in catalog.manifest.get("cold", [])
            if c["file_id"] not in selected
        ]
        min_key = max_key = None
        if plan.outputs:
            keys = [o.key for o in plan.outputs]
            min_key, max_key = min(keys), max(keys)
            new_cold.append({
                "file_id": final_cold_id,
                "path": f"{COLD_DIR}/{final_cold_id}.cold",
                "size": out_size,
                "records": len(plan.outputs),
                "min_key": min_key,
                "max_key": max_key,
            })
            new_cold.sort(key=lambda c: int(c["file_id"][2:]))

        obsolete = []
        for fid in plan.file_ids:
            finfo = catalog.files[fid]
            obsolete.append({
                "file_id": fid,
                "kind": finfo["kind"],
                "path": finfo["relpath"],
                "size": int(finfo["size"]),
                "reason": compaction_id,
            })

        new_manifest = {
            "format": "objectcatalog-manifest",
            "version": 1,
            "generation": new_generation,
            "created_at": now_iso(),
            "note": f"compaction {compaction_id} policy={policy} round={round_no}",
            "cold": new_cold,
            "obsolete": obsolete,
            "compaction_id": compaction_id,
        }
        manifest_name = write_manifest(root, new_manifest)
        faults.checkpoint("after_manifest")
        publish_current(root, manifest_name)
        faults.checkpoint("after_commit")

        # Phase 5: physically remove the selected input files. Recovery finishes
        # this list if the process dies partway.
        freed = 0
        deleted_ids = []
        for idx, ent in enumerate(obsolete):
            p = os.path.join(root, ent["path"])
            if os.path.exists(p):
                sz = os.path.getsize(p)
                os.unlink(p)
                freed += sz
                deleted_ids.append(ent["file_id"])
            if idx == 0:
                faults.checkpoint("after_delete_one")
        fsync_dir(os.path.join(root, "hot"))
        fsync_dir(os.path.join(root, COLD_DIR))

        _append_ledger(root, {
            "ts": now_iso(),
            "compaction_id": compaction_id,
            "policy": policy,
            "round": round_no,
            "candidate_id": plan.candidate_id,
            "generation": new_generation,
            "file_ids": plan.file_ids,
            "deleted_file_ids": deleted_ids,
            "input_bytes": plan.input_bytes,
            "output_file_id": final_cold_id,
            "output_bytes": out_size,
            "physical_freed_bytes": freed,
            "net_reclaimed_bytes": freed - out_size,
            "purged_record_bytes": plan.purged_record_bytes,
            "records_in": plan.records_in,
            "records_out": len(plan.outputs),
            "tombstones_kept": plan.tombstones_kept,
            "keys_purged": plan.keys_purged,
            "safety_notes": plan.safety_notes,
            "status": "committed",
        })

        report.committed_generation = new_generation
        report.output_bytes = out_size
        report.physical_freed_bytes = freed
        report.net_reclaimed_bytes = freed - out_size
        report.approved = True
        report.decision_reason = "committed atomically"

        # Refresh the in-memory index so subsequent rounds see the new state.
        catalog.reload()
        return report

    except Exception as exc:
        # Abort path for ordinary write/space/accounting errors: remove partial
        # staging. An InjectedCrash checkpoint is an intentional kill window:
        # leave the debris for recovery to reconcile (that is what the
        # interruption scenarios verify).
        if not isinstance(exc, InjectedCrash) and staging_path and os.path.exists(staging_path):
            try:
                os.unlink(staging_path)
            except OSError:
                pass
        raise


class CatalogAccountingError(RuntimeError):
    pass


def compact_files(
    catalog: Catalog, file_ids: list[str], *, label: str = "manual",
    faults: Optional[FaultInjector] = None,
) -> CompactionRoundReport:
    """Plan + execute a compaction over an explicit file set."""
    plan = plan_compaction(catalog, file_ids, candidate_id="manual:" + "+".join(file_ids),
                           policy_label=label)
    return execute_plan(catalog, plan, policy=label, faults=faults,
                        compaction_id=f"cmp-{label}-{uuid.uuid4().hex[:8]}")


def organize(
    catalog: Catalog,
    policy: str,
    rounds: int,
    *,
    budget: Optional[SpaceBudget] = None,
    faults: Optional[FaultInjector] = None,
) -> list[CompactionRoundReport]:
    """Run up to ``rounds`` policy-directed compaction rounds.

    Each round regenerates candidates from the current index, scores them with
    the policy, and applies the retention/space decision. A candidate that does
    not fit the reserve envelope is skipped in policy order and the next one
    is tried; if nothing fits, a blocked report is returned and the loop stops
    without touching the catalog.
    """
    faults = faults or FaultInjector()
    reports: list[CompactionRoundReport] = []

    for round_no in range(1, rounds + 1):
        candidates = generate_candidates(catalog)
        if not candidates:
            break
        plans = {
            cand.candidate_id: plan_compaction(
                catalog, cand.file_ids, cand.candidate_id, policy)
            for cand in candidates
        }
        ranked = rank_candidates(catalog, policy, candidates, plans)
        if not ranked:
            break

        chosen = None
        blocked_alternatives = []
        for cand, plan, detail in ranked:
            need = plan.output_file_bytes
            if budget is not None:
                fits, free_bytes, reason = budget.can_fit(need)
            else:
                fits, free_bytes, reason = True, None, "no space budget configured"
            if fits:
                chosen = (cand, plan, detail, reason, free_bytes)
                break
            blocked_alternatives.append({
                "candidate_id": cand.candidate_id,
                "needed_output_bytes": need,
                "available_bytes": free_bytes,
                "reason": reason,
                "score_detail": _json_safe(detail),
            })

        if chosen is None:
            cand, plan, detail = ranked[0]
            rep = CompactionRoundReport(
                round=round_no, policy=policy,
                candidate_id=cand.candidate_id, file_ids=list(plan.file_ids),
                score=float(detail.get("purge_ratio", 0.0) or 0.0),
                score_detail={"blocked_alternatives": blocked_alternatives},
                approved=False,
                decision_reason="no candidate fits the capacity/reserve envelope",
                blocked_reason=blocked_alternatives[0]["reason"],
                input_bytes=plan.input_bytes,
                purged_record_bytes=plan.purged_record_bytes,
                records_in=plan.records_in, records_out=len(plan.outputs),
                tombstones_kept=plan.tombstones_kept,
                keys_purged=plan.keys_purged,
                safety_notes=list(plan.safety_notes),
            )
            reports.append(rep)
            break

        cand, plan, detail, fit_reason, free_bytes = chosen
        cid = f"cmp-{policy[:4]}-r{round_no}-{uuid.uuid4().hex[:6]}"
        rep = execute_plan(
            catalog, plan, round_no=round_no, policy=policy,
            faults=faults, compaction_id=cid,
        )
        rep.score_detail = _json_safe(detail)
        rep.score = float(
            detail.get("purge_ratio", 0.0)
            if policy == "delete-density"
            else (-(detail.get("mean_heat") if detail.get("mean_heat") is not None
                    else 999.0))
        )
        rep.decision_reason = (
            f"selected {cand.candidate_id} by policy={policy}; "
            f"space gate: {fit_reason} (free for output={free_bytes}B)"
        )
        if blocked_alternatives:
            rep.score_detail["blocked_alternatives"] = blocked_alternatives
        reports.append(rep)

    return reports


def _json_safe(obj):
    if isinstance(obj, dict):
        return {k: _json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_json_safe(v) for v in obj]
    if isinstance(obj, float) and (obj != obj or obj in (float("inf"), float("-inf"))):
        return None
    return obj


def summarize_reports(reports: list[CompactionRoundReport]) -> dict:
    committed = [r for r in reports if r.approved and r.committed_generation]
    return {
        "rounds_attempted": len(reports),
        "rounds_committed": len(committed),
        "input_bytes": sum(r.input_bytes for r in committed),
        "output_bytes": sum(r.output_bytes for r in committed),
        "physical_freed_bytes": sum(r.physical_freed_bytes for r in committed),
        "net_reclaimed_bytes": sum(r.net_reclaimed_bytes for r in committed),
        "purged_record_bytes": sum(r.purged_record_bytes for r in committed),
        "tombstones_kept": sum(r.tombstones_kept for r in committed),
        "keys_purged": sum(r.keys_purged for r in committed),
        "blocked_rounds": [
            {"round": r.round, "candidate_id": r.candidate_id,
             "blocked_reason": r.blocked_reason}
            for r in reports if not r.approved
        ],
    }
