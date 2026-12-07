"""Deterministic, rerunnable construction data for the demos and tests.

The construction script is a plain JSON-serializable plan (saved to
``runs/construction-plan.json``). Every random value and every access trace is
derived from a fixed seed, so rebuilding the same plan on any machine yields
the same logical catalog and the same expected KV state.

Zone layout (segment ids are deterministic because the script rolls explicitly)
-----------------------------------------------------------------------------
* ``legacy-0000..1199``: v1 written to h-000001, baseline-merged into cold
  ``c-000001``; then v2 overwrites land in h-000002; deletes of
  ``legacy-0000..0399`` land in h-000003 -- the cross-tier tombstone trap
  (old v1 still in c-000001, v2 in h-000002, DELETE in h-000003).
* ``dd-0000..1199``: PUT then DELETE inside h-000004 -- a delete-dense region
  whose whole chain can be purged in one merge.
* ``obj-0000..2999``: v1 in h-000005; hot subset ``obj-0000..0499`` gets v2
  in h-000006 (the high-heat working set).
* ``batch-0000..0999``: large never-warmed values in h-000007 -- the cold data
  the heat policy advances first.
* h-000008 is the empty active segment.
"""
from __future__ import annotations

import json
import os
import random
from typing import Optional

from .catalog import Catalog
from .compact import compact_files

SEED = 1488

ZONES = {
    "legacy": {"count": 1200, "v1_size": 96, "v2_size": 160, "delete_prefix": 400},
    "dd": {"count": 1200, "put_size": 80},
    "obj": {"count": 3000, "v1_size": 112, "hot_prefix": 500, "v2_size": 144},
    "batch": {"count": 1000, "size": 256},
}

WARMUP_WEIGHTS = {
    "obj_hot": 0.65,
    "obj_mid": 0.22,
    "legacy_live": 0.13,
}
MEASURE_WEIGHTS = {
    "obj_hot": 0.28,
    "obj_mid": 0.22,
    "legacy_live": 0.10,
    "legacy_deleted": 0.06,
    "dd": 0.12,
    "batch": 0.22,
}
WARMUP_GETS = 2000
MEASURE_GETS = 6000


def generate_value(seed: int, gen: dict) -> bytes:
    rng = random.Random(f"{seed}:{gen['zone']}:{gen['i']}:v{gen['version']}")
    return rng.randbytes(int(gen["size"]))


def make_plan(seed: int = SEED) -> dict:
    z = ZONES
    steps: list[dict] = []

    def put(zone: str, i: int, version: int, size: int) -> dict:
        return {
            "type": "put",
            "key": f"{zone}-{i:04d}",
            "value_gen": {"zone": zone, "i": i, "version": version, "size": size},
        }

    def delete(key: str) -> dict:
        return {"type": "delete", "key": key}

    def roll() -> dict:
        return {"type": "roll"}

    # --- legacy v1 -> h-000001 -> baseline cold c-000001 -------------------
    for i in range(z["legacy"]["count"]):
        steps.append(put("legacy", i, 1, z["legacy"]["v1_size"]))
    steps.append(roll())  # h-000001 sealed, h-000002 active
    steps.append({
        "type": "compact", "files": ["h-000001"],
        "label": "baseline-legacy-to-cold",
        "note": "Construction baseline: old legacy values merge into c-000001.",
    })

    # --- legacy overwrite v2 in h-000002 ------------------------------------
    for i in range(z["legacy"]["count"]):
        steps.append(put("legacy", i, 2, z["legacy"]["v2_size"]))
    steps.append(roll())  # h-000002 sealed, h-000003 active

    # --- legacy deletes (first 400) in h-000003: the safety trap -----------
    for i in range(z["legacy"]["delete_prefix"]):
        steps.append(delete(f"legacy-{i:04d}"))
    steps.append(roll())  # h-000003 sealed, h-000004 active

    # --- delete-dense dd zone: PUT+DEL pairs all in h-000004 ---------------
    for i in range(z["dd"]["count"]):
        steps.append(put("dd", i, 1, z["dd"]["put_size"]))
        steps.append(delete(f"dd-{i:04d}"))
    steps.append(roll())  # h-000004 sealed, h-000005 active

    # --- obj baseline v1 in h-000005 ----------------------------------------
    for i in range(z["obj"]["count"]):
        steps.append(put("obj", i, 1, z["obj"]["v1_size"]))
    steps.append(roll())  # h-000005 sealed, h-000006 active

    # --- hot obj subset overwrite v2 in h-000006 ---------------------------
    for i in range(z["obj"]["hot_prefix"]):
        steps.append(put("obj", i, 2, z["obj"]["v2_size"]))
    steps.append(roll())  # h-000006 sealed, h-000007 active

    # --- cold batch zone in h-000007 ---------------------------------------
    for i in range(z["batch"]["count"]):
        steps.append(put("batch", i, 1, z["batch"]["size"]))
    steps.append(roll())  # h-000007 sealed, h-000008 active (empty)

    return {
        "format": "objectcatalog-construction-plan",
        "version": 1,
        "seed": seed,
        "hot_segment_bytes": 10 ** 12,  # explicit rolls define the segments
        "zones": ZONES,
        "warmup_gets": WARMUP_GETS,
        "measurement_gets": MEASURE_GETS,
        "warmup_weights": WARMUP_WEIGHTS,
        "measure_weights": MEASURE_WEIGHTS,
        "steps": steps,
        "key_pools": build_key_pools(),
    }


def build_key_pools() -> dict[str, list[str]]:
    z = ZONES
    return {
        "obj_hot": [f"obj-{i:04d}" for i in range(z["obj"]["hot_prefix"])],
        "obj_mid": [f"obj-{i:04d}" for i in range(z["obj"]["hot_prefix"], z["obj"]["count"])],
        "legacy_live": [
            f"legacy-{i:04d}"
            for i in range(z["legacy"]["delete_prefix"], z["legacy"]["count"])
        ],
        "legacy_deleted": [
            f"legacy-{i:04d}" for i in range(z["legacy"]["delete_prefix"])
        ],
        "dd": [f"dd-{i:04d}" for i in range(z["dd"]["count"])],
        "batch": [f"batch-{i:04d}" for i in range(z["batch"]["count"])],
    }


def build_expected(plan: dict) -> dict[str, Optional[str]]:
    """Replay the script semantics to obtain the exact expected final state."""
    seed = int(plan["seed"])
    expected: dict[str, Optional[str]] = {}
    for step in plan["steps"]:
        if step["type"] == "put":
            value = generate_value(seed, step["value_gen"])
            expected[step["key"]] = value.hex()
        elif step["type"] == "delete":
            expected[step["key"]] = None
        # roll / compact do not change logical KV state
    return expected


def make_trace(plan: dict, weights: dict[str, float], n: int, tag: str) -> list[str]:
    """Deterministic weighted key-access trace."""
    import zlib
    tag_seed = zlib.crc32(tag.encode("utf-8"))
    rng = random.Random(int(plan["seed"]) ^ (0x9E3779B9 * tag_seed + 7))
    pools = plan["key_pools"]
    names = list(weights.keys())
    w = [float(weights[k]) for k in names]
    trace: list[str] = []
    for _ in range(n):
        pool_name = rng.choices(names, weights=w, k=1)[0]
        pool = pools[pool_name]
        trace.append(pool[rng.randrange(len(pool))])
    return trace


def materialize(root: str, plan: dict, *, catalog: Optional[Catalog] = None) -> Catalog:
    """Create/replay a catalog at ``root`` from the construction plan."""
    own = catalog is None
    cat = catalog or Catalog.open(
        root, create=True,
        hot_segment_bytes=int(plan.get("hot_segment_bytes", 256 * 1024)),
    )
    seed = int(plan["seed"])
    for step in plan["steps"]:
        t = step["type"]
        if t == "put":
            cat.put(step["key"], generate_value(seed, step["value_gen"]))
        elif t == "delete":
            cat.delete(step["key"])
        elif t == "roll":
            cat.roll_segment()
        elif t == "compact":
            compact_files(cat, list(step["files"]),
                          label=step.get("label", "construction"))
        else:
            raise ValueError(f"unknown construction step {t!r}")
    cat.save_heat()
    if own:
        cat.close()
    return cat


def write_artifacts(runs_dir: str, seed: int = SEED) -> dict:
    """Write plan / expected / traces under ``runs_dir`` and return paths."""
    os.makedirs(runs_dir, exist_ok=True)
    plan = make_plan(seed)
    plan_path = os.path.join(runs_dir, "construction-plan.json")
    with open(plan_path, "w", encoding="utf-8") as f:
        json.dump(plan, f, indent=2, sort_keys=True)
        f.write("\n")
    expected = build_expected(plan)
    expected_path = os.path.join(runs_dir, "expected.json")
    with open(expected_path, "w", encoding="utf-8") as f:
        json.dump(expected, f, sort_keys=True)
        f.write("\n")
    warmup = make_trace(plan, plan["warmup_weights"], plan["warmup_gets"], "warmup")
    measure = make_trace(plan, plan["measure_weights"], plan["measurement_gets"], "measure")
    traces_path = os.path.join(runs_dir, "traces.json")
    with open(traces_path, "w", encoding="utf-8") as f:
        json.dump({"warmup": warmup, "measurement": measure}, f)
        f.write("\n")
    return {
        "plan": plan_path, "expected": expected_path, "traces": traces_path,
        "plan_obj": plan, "expected_obj": expected,
        "warmup": warmup, "measurement": measure,
    }
