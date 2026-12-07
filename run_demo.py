#!/usr/bin/env python3
"""Reproducible end-to-end scenario suite for the two-tier object catalog.

Run::

    python3 -I run_demo.py                 # writes ./runs/ and prints a report
    python3 -I run_demo.py --out /tmp/oc   # custom output directory

It produces:
  * runs/construction-plan.json / expected.json / traces.json  (rerunnable data)
  * runs/base/                 the deterministic constructed catalog
  * runs/policy-heat/         heat-progression policy run (4 rounds + workload)
  * runs/policy-delete_density/ delete-density policy run (4 rounds + workload)
  * runs/trap/                 tombstone-retention proof with a restart between
  * runs/crash-*/, runs/enospc-write/  true subprocess interruption scenarios
  * runs/space-tight/, runs/space-decision/, runs/space-all-blocked-mini/
    reserve/capacity decisions (refuse-outputs, fallback, nothing-fits)
  * runs/report.json, runs/report.txt  cold hits and exact reclamation
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

from objectcatalog.build import SEED, write_artifacts  # noqa: E402
from objectcatalog.catalog import Catalog  # noqa: E402
from objectcatalog.compact import compact_files, organize, summarize_reports  # noqa: E402
from objectcatalog.manifest import recover_catalog  # noqa: E402
from objectcatalog.space import SpaceBudget, dir_size_bytes  # noqa: E402

CLI_PATH = os.path.join(HERE, "objectcatalog", "cli.py")
POLICY_ROUNDS = 4
CRASH_TARGETS = "c-000001,h-000002,h-000003"


# ---------------------------------------------------------------- helpers
def _json_loads_lenient(text: str):
    try:
        return json.loads(text)
    except (json.JSONDecodeError, ValueError):
        return None


def run_cli(args: list[str], timeout: int = 240) -> subprocess.CompletedProcess:
    cmd = [sys.executable, "-I", CLI_PATH] + args
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)


def clone_base(runs_dir: str, name: str, base_root: str) -> str:
    dst = os.path.join(runs_dir, name)
    if os.path.exists(dst):
        shutil.rmtree(dst)
    shutil.copytree(base_root, dst)
    return dst


def simple_stats(cat: Catalog) -> dict:
    files = [
        {"file_id": s.file_id, "kind": s.kind, "size": s.size,
         "records": s.records, "sealed": s.sealed,
         "min_key": s.min_key, "max_key": s.max_key}
        for s in cat.file_stats()
    ]
    return {"generation": cat.manifest.get("generation"),
            "keys": cat.key_count(), "data_bytes": cat.data_bytes(),
            "files": files}


def run_measurement(cat: Catalog, trace: list[str], pools: dict[str, list[str]]) -> dict:
    pool_of = {key: name for name, keys in pools.items() for key in keys}
    agg = {
        "gets": 0, "ok": 0, "deleted": 0, "absent": 0,
        "hot_value_hits": 0, "cold_value_hits": 0,
        "hot_tombstone_hits": 0, "cold_tombstone_hits": 0,
        "cold_resolved_total": 0, "cold_hit_sample": [],
        "by_pool": {},
    }
    for key in trace:
        res = cat.get(key, track_heat=False)
        agg["gets"] += 1
        pool = pool_of.get(key, "?")
        bp = agg["by_pool"].setdefault(pool, {
            "gets": 0, "ok": 0, "hot": 0, "cold": 0,
            "deleted_hot": 0, "deleted_cold": 0, "absent": 0})
        bp["gets"] += 1
        if res.status == "ok":
            agg["ok"] += 1
            bp["ok"] += 1
            if res.tier == "cold":
                agg["cold_value_hits"] += 1
                bp["cold"] += 1
                if len(agg["cold_hit_sample"]) < 20:
                    agg["cold_hit_sample"].append(key)
            else:
                agg["hot_value_hits"] += 1
                bp["hot"] += 1
        elif res.status == "deleted":
            agg["deleted"] += 1
            if res.tier == "cold":
                agg["cold_tombstone_hits"] += 1
                bp["deleted_cold"] += 1
            else:
                agg["hot_tombstone_hits"] += 1
                bp["deleted_hot"] += 1
        else:
            agg["absent"] += 1
            bp["absent"] += 1
    agg["cold_resolved_total"] = agg["cold_value_hits"] + agg["cold_tombstone_hits"]
    return agg


def reopen_verify(root: str, expected: dict) -> dict:
    cat = Catalog.open(root)
    try:
        ver = cat.verify_expected(expected)
    finally:
        cat.close()
    return {"ok": ver["ok"], "checked": ver["checked"],
            "mismatch_count": len(ver["mismatches"]),
            "mismatches": ver["mismatches"][:5],
            "tier_counts": ver["tier_counts"]}


# ---------------------------------------------------------------- stages
def build_base(runs_dir: str, seed: int, artifacts: dict) -> str:
    base_root = os.path.join(runs_dir, "base")
    if os.path.exists(base_root):
        shutil.rmtree(base_root)
    plan = artifacts["plan_obj"]
    cat = Catalog.open(base_root, create=True,
                        hot_segment_bytes=int(plan.get("hot_segment_bytes", 10**12)))
    try:
        from objectcatalog.build import materialize
        materialize(base_root, plan, catalog=cat)
        # Deterministic warm-up access trace establishes access heat.
        for key in artifacts["warmup"]:
            cat.get(key)
        cat.save_heat()
        base_ver = cat.verify_expected(artifacts["expected_obj"])
        stats = simple_stats(cat)
        stats["warmup_gets"] = len(artifacts["warmup"])
        stats["verify"] = {"ok": base_ver["ok"], "checked": base_ver["checked"],
                           "mismatch_count": len(base_ver["mismatches"])}
    finally:
        cat.close()
    with open(os.path.join(runs_dir, "base-stats.json"), "w", encoding="utf-8") as f:
        json.dump(stats, f, indent=2, sort_keys=True)
    if not stats["verify"]["ok"]:
        raise RuntimeError(f"base construction verification failed: {stats['verify']}")
    return base_root


def run_policy_stage(runs_dir: str, base_root: str, artifacts: dict,
                     policy: str) -> dict:
    root = clone_base(runs_dir, f"policy-{policy.replace('-', '_')}", base_root)
    cat = Catalog.open(root)
    t0 = time.time()
    try:
        reports = organize(cat, policy, POLICY_ROUNDS)
        totals = summarize_reports(reports)
        measurement = run_measurement(cat, artifacts["measurement"],
                                      artifacts["plan_obj"]["key_pools"])
        ver = cat.verify_expected(artifacts["expected_obj"])
        stats = simple_stats(cat)
    finally:
        cat.close()
    restart = reopen_verify(root, artifacts["expected_obj"])
    return {
        "policy": policy,
        "root": root,
        "rounds": [r.to_dict() for r in reports],
        "totals": totals,
        "measurement": measurement,
        "post_compaction_verify": {"ok": ver["ok"], "checked": ver["checked"],
                                   "mismatch_count": len(ver["mismatches"]),
                                   "mismatches": ver["mismatches"][:5]},
        "restart_verify": restart,
        "final_stats": stats,
        "elapsed_sec": round(time.time() - t0, 3),
    }


def run_trap_stage(runs_dir: str, base_root: str, artifacts: dict) -> dict:
    """The required tombstone rule, with a full restart between the two moves."""
    root = clone_base(runs_dir, "trap", base_root)
    cat = Catalog.open(root)
    try:
        # Move 1: compact ONLY the 400-delete hot segment h-000003. Its old
        # values survive in c-000001 and h-000002, so the tombstones MUST be
        # retained (not dropped).
        r1 = compact_files(cat, ["h-000003"], label="trap-delete-segment")
        move1_output_file = sorted(cat.cold_file_ids())[-1]
        probe_before_close = {
            "legacy-0000": cat.get("legacy-0000", track_heat=False),
            "legacy-0400": cat.get("legacy-0400", track_heat=False),
        }
        probe_before_close = {
            k: {"status": v.status, "tier": v.tier, "seq": v.seq}
            for k, v in probe_before_close.items()
        }
    finally:
        cat.close()

    # Restart in a fresh process-level open: retained tombstones must survive.
    reopen = Catalog.open(root)
    try:
        ver1 = reopen.verify_expected(artifacts["expected_obj"])
        p_del = reopen.get("legacy-0000", track_heat=False)
        p_live = reopen.get("legacy-0400", track_heat=False)
        probe_after_restart = {
            "legacy-0000": {"status": p_del.status, "tier": p_del.tier, "seq": p_del.seq},
            "legacy-0400": {"status": p_live.status, "tier": p_live.tier, "seq": p_live.seq,
                            "value_len": len(p_live.value)},
        }
        # Move 2: compact the whole legacy chain together -- now every old
        # version of the 400 deleted keys is inside the set, so they may be
        # purged; the 800 live keys are re-emitted.
        chain = ["c-000002", "c-000001", "h-000002"]
        r2 = compact_files(reopen, chain, label="trap-full-chain")
    finally:
        reopen.close()

    restart2 = reopen_verify(root, artifacts["expected_obj"])
    cat3 = Catalog.open(root)
    try:
        p_gone = cat3.get("legacy-0000", track_heat=False)
        p_live_cold = cat3.get("legacy-0400", track_heat=False)
        final_probe = {
            "legacy-0000": {"status": p_gone.status, "tier": p_gone.tier},
            "legacy-0400": {"status": p_live_cold.status, "tier": p_live_cold.tier,
                            "value_len": len(p_live_cold.value)},
        }
        stats = simple_stats(cat3)
    finally:
        cat3.close()

    return {
        "root": root,
        "move1_retain_tombstones": r1.to_dict(),
        "move1_output_file": move1_output_file,
        "probe_before_close": probe_before_close,
        "verify_after_move1": {"ok": ver1["ok"], "checked": ver1["checked"],
                               "mismatch_count": len(ver1["mismatches"])},
        "probe_after_restart": probe_after_restart,
        "move2_full_chain_purge": r2.to_dict(),
        "restart_verify_after_move2": restart2,
        "final_probe": final_probe,
        "final_stats": stats,
        "rule_held": (
            r1.tombstones_kept == 400
            and ver1["ok"]
            and probe_after_restart["legacy-0000"]["status"] == "deleted"
            and probe_after_restart["legacy-0000"]["tier"] == "cold"
            and restart2["ok"]
            and final_probe["legacy-0000"]["status"] == "absent"
            and final_probe["legacy-0400"]["tier"] == "cold"
        ),
    }


def run_interruption_stage(runs_dir: str, base_root: str, artifacts: dict,
                           base_stats: dict) -> list[dict]:
    target_sizes = {
        f["file_id"]: f["size"] for f in base_stats["files"]
        if f["file_id"] in ("c-000001", "h-000002", "h-000003")
    }
    planned_target_bytes = sum(target_sizes.values())
    scenarios = [
        ("crash-stage", "after_stage", 97, "rollback",
         ["--crash-at", "after_stage"]),
        ("crash-manifest", "after_manifest", 97, "rollback",
         ["--crash-at", "after_manifest"]),
        ("crash-commit", "after_commit", 97, "commit",
         ["--crash-at", "after_commit"]),
        ("crash-delete-one", "after_delete_one", 97, "commit",
         ["--crash-at", "after_delete_one"]),
        ("enospc-write", None, 2, "abort",
         ["--enospc-after-bytes", "40000"]),
    ]
    results = []
    for name, phase, expected_rc, mode, extra in scenarios:
        root = clone_base(runs_dir, name, base_root)
        compact_args = ["--root", root, "compact",
                        "--files", CRASH_TARGETS] + extra
        child = run_cli(compact_args)
        child_json = _json_loads_lenient(child.stdout)
        rec_proc = run_cli(["--root", root, "recover"])
        rec = _json_loads_lenient(rec_proc.stdout) or {}
        ver_proc = run_cli(["--root", root, "verify",
                            "--expected", os.path.join(runs_dir, "expected.json")])
        ver = _json_loads_lenient(ver_proc.stdout) or {}

        if mode == "commit":
            exact_reclaim = int(rec.get("obsolete_bytes", 0))
            accounting_match = exact_reclaim == planned_target_bytes
        else:
            exact_reclaim = 0
            accounting_match = None  # no committed transaction to account
        restart_ok = bool(rec.get("ok", True)) and bool(ver.get("ok", False))
        results.append({
            "scenario": name,
            "checkpoint": phase,
            "mode": mode,
            "child_returncode": child.returncode,
            "expected_returncode": expected_rc,
            "child_exit_as_expected": child.returncode == expected_rc,
            "child_stdout_json": child_json,
            "child_stderr_tail": child.stderr[-800:],
            "recovery": rec,
            "verify": {"ok": ver.get("ok"), "checked": ver.get("checked"),
                       "mismatch_count": len(ver.get("mismatches", []))},
            "restart_ok": restart_ok,
            "planned_target_bytes": planned_target_bytes,
            "target_file_sizes": target_sizes,
            "exact_reclaim_bytes_of_interrupted_tx": exact_reclaim,
            "accounting_matches_plan": accounting_match,
            "rollback_orphan_bytes": int(rec.get("orphan_bytes", 0)),
            "recovery_deleted_now_bytes": int(rec.get("deleted_now_bytes", 0)),
            "recovery_already_absent_bytes": int(rec.get("already_absent_bytes", 0)),
        })
    return results


def run_space_stage(runs_dir: str, base_root: str, artifacts: dict) -> list[dict]:
    out = []

    # 1) Capacity below used + reserve, ONE decision round: every
    #    output-bearing candidate is refused by the gate (free=0); the only
    #    candidate that fits is a zero-output purge-only transaction, which
    #    only frees space. The catalog must stay correct and restartable.
    root = clone_base(runs_dir, "space-tight", base_root)
    used = dir_size_bytes(root)
    budget = SpaceBudget(root, capacity_bytes=used - 4096, reserve_bytes=32768)
    initial_free = budget.effective_free()
    cat = Catalog.open(root)
    try:
        reps = organize(cat, "heat", rounds=1, budget=budget)
        ver = cat.verify_expected(artifacts["expected_obj"])
    finally:
        cat.close()
    restart = reopen_verify(root, artifacts["expected_obj"])
    positive_commits = [r for r in reps if r.approved and r.output_bytes > 0]
    purge_commits = [r for r in reps if r.approved and r.output_bytes == 0]
    blocked = [r for r in reps if not r.approved]
    # Every positive-output candidate that was ranked ahead of the chosen
    # purge must be recorded as a blocked alternative with its need/free.
    blocked_output_alts = [
        a for r in reps for a in r.score_detail.get("blocked_alternatives", [])
        if a["needed_output_bytes"] > 0
    ]
    out.append({
        "name": "tight-capacity-refuses-outputs",
        "root": root,
        "used_bytes": used,
        "capacity_bytes": used - 4096,
        "reserve_bytes": 32768,
        "initial_effective_free_bytes": initial_free,
        "effective_free_bytes": budget.effective_free(),
        "rounds": [r.to_dict() for r in reps],
        "output_bearing_commits": len(positive_commits),
        "purge_only_commits": len(purge_commits),
        "blocked_rounds": len(blocked),
        "blocked_output_alternatives": len(blocked_output_alts),
        "committed_rounds": sum(1 for r in reps if r.approved and r.committed_generation),
        "verify_ok": ver["ok"],
        "restart_verify": restart,
        "invariant_held": (
            len(positive_commits) == 0
            and len(blocked_output_alts) >= 1
            and ver["ok"]
            and restart["ok"]
        ),
    })

    # 2) Moderate envelope: the largest cold candidate may not fit above the
    #    reserve; the organizer records blocked alternatives and falls back to
    #    a smaller candidate that does fit.
    root2 = clone_base(runs_dir, "space-decision", base_root)
    used2 = dir_size_bytes(root2)
    cap2 = used2 + 200_000
    budget2 = SpaceBudget(root2, capacity_bytes=cap2, reserve_bytes=32768)
    initial_free2 = budget2.effective_free()
    cat2 = Catalog.open(root2)
    try:
        reps2 = organize(cat2, "heat", rounds=3, budget=budget2)
        ver2 = cat2.verify_expected(artifacts["expected_obj"])
        stats = simple_stats(cat2)
    finally:
        cat2.close()
    restart2 = reopen_verify(root2, artifacts["expected_obj"])
    out.append({
        "name": "moderate-capacity-fallback-decisions",
        "root": root2,
        "used_bytes": used2,
        "capacity_bytes": cap2,
        "reserve_bytes": 32768,
        "initial_effective_free_bytes": initial_free2,
        "effective_free_bytes": budget2.effective_free(),
        "rounds": [r.to_dict() for r in reps2],
        "totals": summarize_reports(reps2),
        "committed_rounds": summarize_reports(reps2)["rounds_committed"],
        "verify_ok": ver2["ok"],
        "restart_verify": restart2,
        "final_data_bytes": stats["data_bytes"],
        "invariant_held": ver2["ok"] and restart2["ok"]
        and any(r.approved and r.output_bytes > 0 for r in reps2),
    })

    # 3) Tiny inline catalog with a reserve larger than the whole capacity:
    #    NO candidate can fit at all. The organizer must emit exactly one
    #    blocked report and leave every byte and key untouched/restartable.
    mini_root = os.path.join(runs_dir, "space-all-blocked-mini")
    if os.path.exists(mini_root):
        shutil.rmtree(mini_root)
    mini_expected = {f"k-{i:04d}": (b"v" * 100).hex() for i in range(20)}
    mini_cat = Catalog.open(mini_root, create=True, hot_segment_bytes=10 ** 12)
    try:
        for i in range(20):
            mini_cat.put(f"k-{i:04d}", b"v" * 100)
        mini_cat.roll_segment()  # h-000001 sealed with the 20 records
    finally:
        mini_cat.close()
    mini_used = dir_size_bytes(mini_root)
    budget3 = SpaceBudget(mini_root, capacity_bytes=mini_used, reserve_bytes=10 ** 9)
    initial_free3 = budget3.effective_free()
    mini_cat = Catalog.open(mini_root)
    try:
        reps3 = organize(mini_cat, "heat", rounds=1, budget=budget3)
        ver3 = mini_cat.verify_expected(mini_expected)
        mini_files_before = sorted(os.listdir(os.path.join(mini_root, "hot")))
    finally:
        mini_cat.close()
    restart3 = reopen_verify(mini_root, mini_expected)
    mini_files_after = sorted(os.listdir(os.path.join(mini_root, "hot")))
    out.append({
        "name": "all-blocked-mini-nothing-fits",
        "root": mini_root,
        "used_bytes": mini_used,
        "capacity_bytes": mini_used,
        "reserve_bytes": 10 ** 9,
        "initial_effective_free_bytes": initial_free3,
        "effective_free_bytes": budget3.effective_free(),
        "rounds": [r.to_dict() for r in reps3],
        "output_bearing_commits": 0,
        "purge_only_commits": 0,
        "committed_rounds": 0,
        "hot_files_after": mini_files_after,
        "verify_ok": ver3["ok"],
        "restart_verify": restart3,
        "invariant_held": (
            len(reps3) == 1
            and reps3[0].approved is False
            and "capacity" in reps3[0].blocked_reason
            and ver3["ok"]
            and restart3["ok"]
            and mini_files_before == mini_files_after
        ),
    })
    return out


# ---------------------------------------------------------------- report
def render_text(report: dict) -> str:
    L = []
    w = L.append
    w("=" * 78)
    w("OBJECT CATALOG -- TWO-TIER HOT/COLD COMPACTION SUITE")
    w(f"seed={report['seed']}  runs={report['runs_dir']}  "
      f"generated={report['generated_at']}")
    w("=" * 78)
    b = report["base"]
    w(f"\n[constructed base] keys={b['keys']} data_bytes={b['data_bytes']}")
    for f in b["files"]:
        w(f"  {f['file_id']:10s} {f['kind']:4s} size={f['size']:>9d} "
          f"records={f['records']:>5d} sealed={int(f['sealed'])} "
          f"range={f['min_key']}..{f['max_key']}")
    w(f"  construction verify: ok={b['verify']['ok']} checked={b['verify']['checked']}")

    w("\n[policy comparison] fixed measurement trace "
      f"({report['measurement_gets']} point lookups, same seeded key sequence)")
    hdr = (f"  {'policy':16s} {'coldValHit':>10s} {'coldTomb':>9s} "
           f"{'hotValHit':>9s} {'deleted':>8s} {'absent':>7s} "
           f"{'freedB':>10s} {'netReclB':>10s} {'tombKeep':>9s}")
    w(hdr)
    for p in report["policies"]:
        m = p["measurement"]
        t = p["totals"]
        w(f"  {p['policy']:16s} {m['cold_value_hits']:>10d} "
          f"{m['cold_tombstone_hits']:>9d} {m['hot_value_hits']:>9d} "
          f"{m['deleted']:>8d} {m['absent']:>7d} "
          f"{t['physical_freed_bytes']:>10d} {t['net_reclaimed_bytes']:>10d} "
          f"{t['tombstones_kept']:>9d}")
        w(f"    cold-resolved total (values+tombstones in cold): "
          f"{m['cold_resolved_total']} / {m['gets']}")
        bp = m["by_pool"]
        w("    per-pool cold value hits: " +
          "  ".join(f"{pool}={v['cold']}/{v['gets']}" for pool, v in bp.items()))
        w(f"    correctness after compaction: ok={p['post_compaction_verify']['ok']} "
          f"mismatches={p['post_compaction_verify']['mismatch_count']}; "
          f"fresh-process restart verify ok={p['restart_verify']['ok']}")
        for r in p["rounds"]:
            if not r["approved"]:
                w(f"    round {r['round']}: BLOCKED {r['candidate_id']} "
                  f"reason={r['blocked_reason']}")
                continue
            sd = r.get("score_detail", {})
            extra = ""
            if r["policy"] == "delete-density":
                extra = f"purge_ratio={sd.get('purge_ratio'):.3f}" if sd.get("purge_ratio") is not None else ""
            else:
                extra = f"mean_heat={sd.get('mean_heat')}"
            w(f"    round {r['round']}: {r['candidate_id']:42s} {extra:>22s} "
              f"in={r['input_bytes']:>8d} out={r['output_bytes']:>8d} "
              f"freed={r['physical_freed_bytes']:>8d} "
              f"net={r['net_reclaimed_bytes']:>8d} "
              f"purgedRec={r['purged_record_bytes']:>8d} "
              f"tombKeep={r['tombstones_kept']} purgeKeys={r['keys_purged']}")
            for note in r["safety_notes"][:3]:
                w(f"        safety: {note}")

    t = report["trap"]
    w("\n[tombstone-retention rule across two moves + restart]")
    r1 = t["move1_retain_tombstones"]
    w(f"  move1 compact h-000003 alone -> {t.get('move1_output_file', '?')}: "
      f"tombstones_kept={r1['tombstones_kept']} (expected 400), "
      f"records_out={r1['records_out']}, output_bytes={r1['output_bytes']}, "
      f"gen={r1.get('committed_generation')}")
    for note in r1["safety_notes"][:2]:
        w(f"    {note}")
    w(f"  after close+reopen probe: {t['probe_after_restart']}")
    w(f"  verify after move1: ok={t['verify_after_move1']['ok']}")
    r2 = t["move2_full_chain_purge"]
    w(f"  move2 compact full chain: keys_purged={r2['keys_purged']} "
      f"output_bytes={r2['output_bytes']} freed={r2['physical_freed_bytes']} "
      f"net={r2['net_reclaimed_bytes']}")
    w(f"  final probe: {t['final_probe']}")
    w(f"  RULE HELD = {t['rule_held']}")

    w("\n[interrupted compaction scenarios -- true subprocess kill / ENOSPC]")
    w(f"  {'scenario':18s} {'childRC':>7s} {'restart':>8s} {'verify':>7s} "
      f"{'exactReclaimB':>13s} {'planMatch':>9s} {'orphanRollbackB':>15s}")
    for s in report["interruptions"]:
        w(f"  {s['scenario']:18s} {s['child_returncode']:>7d} "
          f"{str(s['restart_ok']):>8s} {str(s['verify']['ok']):>7s} "
          f"{s['exact_reclaim_bytes_of_interrupted_tx']:>13d} "
          f"{str(s['accounting_matches_plan']):>9s} "
          f"{s['rollback_orphan_bytes']:>15d}")
        rec = s["recovery"]
        if rec:
            w(f"      recovery: gen={rec.get('manifest_generation')} "
              f"obsolete_bytes={rec.get('obsolete_bytes')} "
              f"deleted_now={rec.get('deleted_now_bytes')} "
              f"already_absent={rec.get('already_absent_bytes')} "
              f"truncated_torn={rec.get('truncated_torn_bytes')} "
              f"removed={len(rec.get('removed_orphan_files', []))} files")

    w("\n[space / retention-zone decisions]")

    def _render_alts(alts, limit=4, indent="          "):
        for a in alts[:limit]:
            w(f"{indent}alt {a['candidate_id']:42s} need="
              f"{a['needed_output_bytes']:>8d}B free="
              f"{a['available_bytes'] if a['available_bytes'] is not None else '-':>8}")
        if len(alts) > limit:
            w(f"{indent}... +{len(alts) - limit} more blocked alternatives")

    for sp in report["space"]:
        committed = sp.get("committed_rounds",
                          sp.get("totals", {}).get("rounds_committed", 0))
        w(f"  - {sp['name']}: used={sp['used_bytes']} cap={sp['capacity_bytes']} "
          f"reserve={sp['reserve_bytes']} "
          f"free_init={sp.get('initial_effective_free_bytes', sp['effective_free_bytes'])}"
          f" free_final={sp['effective_free_bytes']} "
          f"committed_rounds={committed} "
          f"verify_ok={sp['verify_ok']} "
          f"restart_ok={sp.get('restart_verify', {}).get('ok', 'n/a')}")
        if "invariant_held" in sp:
            w(f"      invariant_held={sp['invariant_held']} "
              f"(output_commits={sp.get('output_bearing_commits', 0)}, "
              f"purge_commits={sp.get('purge_only_commits', 0)}, "
              f"blocked_output_alts={sp.get('blocked_output_alternatives', 0)})")
        for r in sp["rounds"]:
            alts = r.get("score_detail", {}).get("blocked_alternatives", [])
            if not r["approved"]:
                w(f"      round {r['round']} BLOCKED {r['candidate_id']}: "
                  f"{r['blocked_reason']}")
                _render_alts(alts)
            else:
                w(f"      round {r['round']} COMMITTED {r['candidate_id']} "
                  f"out={r['output_bytes']} freed={r['physical_freed_bytes']} "
                  f"net={r['net_reclaimed_bytes']}")
                if alts:
                    w(f"          gate skipped {len(alts)} candidate(s) that "
                      f"did not fit before this choice:")
                    _render_alts(alts)

    w("\n[final assertions]")
    all_ok = (
        all(p["post_compaction_verify"]["ok"] and p["restart_verify"]["ok"]
            for p in report["policies"])
        and t["rule_held"]
        and all(s["restart_ok"] and s["verify"]["ok"]
                and s["child_exit_as_expected"] for s in report["interruptions"])
        and all(sp["verify_ok"] and sp.get("restart_verify", {}).get("ok", True)
                and sp.get("invariant_held", True) for sp in report["space"])
    )
    w(f"  ALL SCENARIOS RESTARTABLE AND DATA-CORRECT: {all_ok}")
    w("=" * 78)
    return "\n".join(L) + "\n"


def run_suite(out_dir: str, seed: int = SEED) -> dict:
    runs_dir = os.path.abspath(out_dir)
    os.makedirs(runs_dir, exist_ok=True)
    artifacts = write_artifacts(runs_dir, seed)
    base_root = build_base(runs_dir, seed, artifacts)
    with open(os.path.join(runs_dir, "base-stats.json"), "r", encoding="utf-8") as f:
        base_stats = json.load(f)

    policies = [
        run_policy_stage(runs_dir, base_root, artifacts, "heat"),
        run_policy_stage(runs_dir, base_root, artifacts, "delete-density"),
    ]
    trap = run_trap_stage(runs_dir, base_root, artifacts)
    interruptions = run_interruption_stage(runs_dir, base_root, artifacts, base_stats)
    space = run_space_stage(runs_dir, base_root, artifacts)

    report = {
        "format": "objectcatalog-demo-report",
        "seed": seed,
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "runs_dir": runs_dir,
        "measurement_gets": artifacts["plan_obj"]["measurement_gets"],
        "base": {k: base_stats[k] for k in ("generation", "keys", "data_bytes",
                                            "files", "verify", "warmup_gets")},
        "policies": policies,
        "trap": trap,
        "interruptions": interruptions,
        "space": space,
    }
    with open(os.path.join(runs_dir, "report.json"), "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, sort_keys=True, default=str)
        f.write("\n")
    text = render_text(report)
    with open(os.path.join(runs_dir, "report.txt"), "w", encoding="utf-8") as f:
        f.write(text)

    # Hard gate: every safety/restart property must hold for the suite to pass.
    failures = []
    for p in policies:
        if not p["post_compaction_verify"]["ok"]:
            failures.append(f"policy {p['policy']} post-compaction verify")
        if not p["restart_verify"]["ok"]:
            failures.append(f"policy {p['policy']} restart verify")
    if not trap["rule_held"]:
        failures.append("tombstone-retention rule")
    for s in interruptions:
        if not s["child_exit_as_expected"]:
            failures.append(f"{s['scenario']} child exit")
        if not s["restart_ok"]:
            failures.append(f"{s['scenario']} restart/recovery")
        if s["accounting_matches_plan"] is False:
            failures.append(f"{s['scenario']} exact accounting mismatch")
    for sp in space:
        if not sp["verify_ok"]:
            failures.append(f"space scenario {sp['name']} verify")
        rv = sp.get("restart_verify")
        if rv is not None and not rv.get("ok"):
            failures.append(f"space scenario {sp['name']} restart verify")
        if sp.get("invariant_held") is False:
            failures.append(f"space scenario {sp['name']} reserve invariant")
    if failures:
        raise RuntimeError("scenario suite failed: " + "; ".join(failures))
    return report


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Run the object catalog scenario suite")
    p.add_argument("--out", default=os.path.join(HERE, "runs"))
    p.add_argument("--seed", type=int, default=SEED)
    args = p.parse_args(argv)
    report = run_suite(args.out, args.seed)
    print(render_text(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
