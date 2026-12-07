#!/usr/bin/env python3
"""Command line interface for the two-tier object catalog.

Runnable as ``python3 -I objectcatalog/cli.py <command>`` or
``python3 -m objectcatalog.cli <command>`` from the repository root.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

# Allow execution both as a module and as a direct script (also under -I).
_HERE = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.dirname(_HERE)
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from objectcatalog.build import build_expected, make_plan, write_artifacts  # noqa: E402
from objectcatalog.catalog import Catalog  # noqa: E402
from objectcatalog.compact import compact_files, organize, summarize_reports  # noqa: E402
from objectcatalog.model import InjectedCrash  # noqa: E402
from objectcatalog.manifest import initialize_root, recover_catalog  # noqa: E402
from objectcatalog.space import DEFAULT_RESERVE_BYTES, FaultInjector, SpaceBudget  # noqa: E402


def _print_json(obj) -> None:
    print(json.dumps(obj, indent=2, sort_keys=True, default=str))


def _load_expected(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def cmd_init(args) -> int:
    m = initialize_root(args.root)
    _print_json({"ok": True, "root": os.path.abspath(args.root),
                 "generation": m["generation"]})
    return 0


def cmd_seed(args) -> int:
    with open(args.plan, "r", encoding="utf-8") as f:
        plan = json.load(f)
    cat = Catalog.open(args.root, create=True,
                        hot_segment_bytes=int(plan.get("hot_segment_bytes", 256 * 1024)))
    try:
        from objectcatalog.build import materialize
        materialize(args.root, plan, catalog=cat)
        stats = _stats_payload(cat)
    finally:
        cat.close()
    _print_json({"ok": True, "root": os.path.abspath(args.root),
                 "steps": len(plan["steps"]), "stats": stats})
    return 0


def cmd_put(args) -> int:
    cat = Catalog.open(args.root)
    try:
        seq = cat.put(args.key, args.value.encode("utf-8"))
    finally:
        cat.close()
    _print_json({"ok": True, "key": args.key, "seq": seq})
    return 0


def cmd_get(args) -> int:
    cat = Catalog.open(args.root)
    try:
        res = cat.get(args.key)
        out = {
            "key": res.key, "status": res.status, "tier": res.tier,
            "seq": res.seq,
            "value_hex": res.value.hex() if res.value else None,
            "value_len": len(res.value),
        }
    finally:
        cat.close()
    if args.raw and res.found:
        sys.stdout.buffer.write(res.value)
        return 0
    _print_json(out)
    return 0 if res.status != "absent" else 4


def cmd_delete(args) -> int:
    cat = Catalog.open(args.root)
    try:
        seq = cat.delete(args.key)
    finally:
        cat.close()
    _print_json({"ok": True, "key": args.key, "seq": seq})
    return 0


def cmd_roll(args) -> int:
    cat = Catalog.open(args.root)
    try:
        new_id = cat.roll_segment()
    finally:
        cat.close()
    _print_json({"ok": True, "active_hot_id": new_id})
    return 0


def _stats_payload(cat: Catalog) -> dict:
    files = [
        {
            "file_id": s.file_id, "kind": s.kind, "size": s.size,
            "records": s.records, "sealed": s.sealed,
            "min_key": s.min_key, "max_key": s.max_key,
        }
        for s in cat.file_stats()
    ]
    return {
        "root": cat.root,
        "generation": cat.manifest.get("generation"),
        "keys": cat.key_count(),
        "seq_next": cat.seq_next,
        "data_bytes": cat.data_bytes(),
        "files": files,
        "metrics": cat.metrics,
    }


def cmd_stats(args) -> int:
    cat = Catalog.open(args.root)
    try:
        _print_json(_stats_payload(cat))
    finally:
        cat.close()
    return 0


def cmd_recover(args) -> int:
    report = recover_catalog(args.root)
    _print_json(report.to_dict())
    return 0 if report.ok else 5


def cmd_verify(args) -> int:
    expected = _load_expected(args.expected)
    cat = Catalog.open(args.root)
    try:
        result = cat.verify_expected(expected)
        result["root"] = cat.root
        result["data_bytes"] = cat.data_bytes()
    finally:
        cat.close()
    _print_json(result)
    return 0 if result["ok"] else 3


def cmd_compact(args) -> int:
    budget = None
    if args.capacity_bytes is not None or args.reserve_bytes is not None:
        budget = SpaceBudget(
            root=os.path.abspath(args.root),
            capacity_bytes=args.capacity_bytes,
            reserve_bytes=args.reserve_bytes or DEFAULT_RESERVE_BYTES,
        )
    faults = FaultInjector(
        crash_at=args.crash_at,
        enospc_after_bytes=args.enospc_after_bytes,
    )
    cat = Catalog.open(args.root)
    exit_code = 0
    try:
        if args.files:
            file_ids = [x.strip() for x in args.files.split(",") if x.strip()]
            reports = [compact_files(cat, file_ids, label="cli-explicit", faults=faults)]
        else:
            reports = organize(cat, args.policy, args.rounds,
                               budget=budget, faults=faults)
        payload = {
            "ok": True,
            "policy": args.policy if not args.files else "explicit",
            "reports": [r.to_dict() for r in reports],
            "totals": summarize_reports(reports),
        }
        _print_json(payload)
    except InjectedCrash as exc:
        sys.stdout.flush()
        print(json.dumps({"injected_crash": exc.phase, "exit": 97}), flush=True)
        sys.stdout.flush()
        # Hard interruption: no graceful close/cleanup -- mirrors kill -9.
        os._exit(97)
    except Exception as exc:  # noqa: BLE001 - CLI boundary reports any failure
        _print_json({"ok": False, "error_type": type(exc).__name__,
                     "error": str(exc)})
        exit_code = 2
    finally:
        cat.close()
    return exit_code


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="objectcatalog.cli",
                                description="Two-tier local-disk object directory")
    p.add_argument("--root", default=os.environ.get("OCAT_ROOT", "/tmp/objectcatalog"))
    sub = p.add_subparsers(dest="command", required=True)

    sub.add_parser("init", help="initialize an empty catalog")

    sp = sub.add_parser("seed", help="materialize a construction plan")
    sp.add_argument("--plan", required=True)

    sp = sub.add_parser("put", help="put a UTF-8 string value")
    sp.add_argument("--key", required=True)
    sp.add_argument("--value", required=True)

    sp = sub.add_parser("get", help="point lookup across hot and cold tiers")
    sp.add_argument("--key", required=True)
    sp.add_argument("--raw", action="store_true", help="write raw value to stdout")
    sp.add_argument("--json", action="store_true",
                    help="emit JSON result (default unless --raw)")

    sp = sub.add_parser("delete", help="append a deletion tombstone")
    sp.add_argument("--key", required=True)

    sub.add_parser("roll", help="seal the active hot segment and start a new one")
    sub.add_parser("stats", help="print catalog statistics")
    sub.add_parser("recover", help="reconcile interrupted compaction state")

    sp = sub.add_parser("verify", help="verify all keys against an expected JSON map")
    sp.add_argument("--expected", required=True)

    sp = sub.add_parser("compact", help="run compaction rounds or an explicit file set")
    sp.add_argument("--policy", choices=["heat", "delete-density"],
                   default="delete-density")
    sp.add_argument("--rounds", type=int, default=1)
    sp.add_argument("--files", default=None,
                   help="comma-separated explicit file ids (scenario/trap mode)")
    sp.add_argument("--capacity-bytes", type=int, default=None,
                    help="virtual capacity envelope for the retention decision")
    sp.add_argument("--reserve-bytes", type=int, default=None,
                    help="restart reserve bytes (default 64KiB)")
    sp.add_argument("--crash-at", default=None,
                    choices=["before_stage_write", "after_stage", "after_rename",
                              "after_manifest", "after_commit", "after_delete_one"])
    sp.add_argument("--enospc-after-bytes", type=int, default=None)
    return p


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    handlers = {
        "init": cmd_init, "seed": cmd_seed, "put": cmd_put, "get": cmd_get,
        "delete": cmd_delete, "roll": cmd_roll, "stats": cmd_stats,
        "recover": cmd_recover, "verify": cmd_verify, "compact": cmd_compact,
    }
    return handlers[args.command](args)


if __name__ == "__main__":
    raise SystemExit(main())
