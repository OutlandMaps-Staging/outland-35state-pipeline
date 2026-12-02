#!/usr/bin/env python3
"""Atomic progress ledger manager for runs/state_progress.json.

Tracks all 35 states + national bulk datasets across:
- core (parcels, public lands, GMUs/WMAs, access, offline search, basemap)
- lidar (3DEP 1m/10m terrain/hillshade/COG staging)
- sat (HD Sat z17 COG-to-PMTiles staging)

Also tracks C: disk free space and cumulative staged bytes/objects.
"""
from __future__ import annotations

import json
import os
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
LEDGER_PATH = ROOT / "runs" / "state_progress.json"

TARGET_35_STATES = sorted([
    "ak", "al", "ar", "ca", "ct", "de", "ga", "hi", "il", "ks",
    "ky", "la", "ma", "md", "me", "mi", "mn", "mo", "ms", "nc",
    "nd", "ne", "nh", "nj", "ny", "ok", "or", "pa", "ri", "sc",
    "tn", "tx", "vt", "wa", "wv",
])

MIN_FREE_DISK_GB = 15.0


def get_disk_c_free_gb() -> float:
    usage = shutil.disk_usage("C:\\" if os.name == "nt" else "/")
    return round(usage.free / (1024**3), 2)


def _atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=".tmp_ledger_", suffix=".json")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
            f.write("\n")
        os.replace(tmp_name, path)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise


def init_ledger(path: Path = LEDGER_PATH, staging_target: str = "TBD") -> dict[str, Any]:
    now = datetime.now(timezone.utc).isoformat()
    ledger: dict[str, Any] = {
        "schema_version": "1.0",
        "created_at": now,
        "updated_at": now,
        "staging_target": staging_target,
        "disk_guard": {
            "drive": "C:",
            "min_free_gb": MIN_FREE_DISK_GB,
            "current_free_gb": get_disk_c_free_gb(),
            "healthy": get_disk_c_free_gb() >= MIN_FREE_DISK_GB,
        },
        "totals": {
            "states_total": 35,
            "national_datasets_completed": 0,
            "core_states_completed": 0,
            "lidar_states_completed": 0,
            "sat_states_completed": 0,
            "staged_objects": 0,
            "staged_bytes": 0,
        },
        "national": {},
        "active_jobs": [],
        "states": {
            st: {
                "core": {"status": "pending", "bytes": 0, "objects": 0, "artifacts": [], "updated_at": None},
                "lidar": {"status": "pending", "bytes": 0, "objects": 0, "artifacts": [], "updated_at": None},
                "sat": {"status": "pending", "bytes": 0, "objects": 0, "artifacts": [], "updated_at": None},
            }
            for st in TARGET_35_STATES
        },
    }
    _atomic_write_json(path, ledger)
    return ledger


def load_ledger(path: Path = LEDGER_PATH) -> dict[str, Any]:
    if not path.exists():
        return init_ledger(path)
    return json.loads(path.read_text(encoding="utf-8"))


def recompute_totals(ledger: dict[str, Any]) -> None:
    free_gb = get_disk_c_free_gb()
    ledger["disk_guard"]["current_free_gb"] = free_gb
    ledger["disk_guard"]["healthy"] = free_gb >= MIN_FREE_DISK_GB
    ledger["updated_at"] = datetime.now(timezone.utc).isoformat()

    nat_done = sum(1 for v in ledger.get("national", {}).values() if v.get("status") == "completed")
    nat_bytes = sum(int(v.get("bytes", 0)) for v in ledger.get("national", {}).values())
    nat_objs = sum(int(v.get("objects", 0)) for v in ledger.get("national", {}).values())

    core_done = lidar_done = sat_done = 0
    st_bytes = st_objs = 0
    for st_data in ledger.get("states", {}).values():
        if st_data["core"].get("status") == "completed":
            core_done += 1
        if st_data["lidar"].get("status") == "completed":
            lidar_done += 1
        if st_data["sat"].get("status") == "completed":
            sat_done += 1
        for k in ("core", "lidar", "sat"):
            st_bytes += int(st_data[k].get("bytes", 0))
            st_objs += int(st_data[k].get("objects", 0))

    ledger["totals"] = {
        "states_total": len(ledger.get("states", {})),
        "national_datasets_completed": nat_done,
        "core_states_completed": core_done,
        "lidar_states_completed": lidar_done,
        "sat_states_completed": sat_done,
        "staged_objects": nat_objs + st_objs,
        "staged_bytes": nat_bytes + st_bytes,
    }


def update_national(
    dataset_id: str,
    status: str,
    *,
    bytes_staged: int = 0,
    objects: int = 0,
    artifacts: list[str] | None = None,
    note: str | None = None,
    path: Path = LEDGER_PATH,
) -> dict[str, Any]:
    ledger = load_ledger(path)
    entry = ledger.setdefault("national", {}).setdefault(dataset_id, {})
    entry["status"] = status
    entry["bytes"] = bytes_staged
    entry["objects"] = objects
    if artifacts is not None:
        entry["artifacts"] = artifacts
    if note is not None:
        entry["note"] = note
    entry["updated_at"] = datetime.now(timezone.utc).isoformat()
    recompute_totals(ledger)
    _atomic_write_json(path, ledger)
    return ledger


def update_state(
    state_code: str,
    track: str,
    status: str,
    *,
    bytes_staged: int | None = None,
    objects: int | None = None,
    artifacts: list[str] | None = None,
    throughput_mb_s: float | None = None,
    note: str | None = None,
    path: Path = LEDGER_PATH,
) -> dict[str, Any]:
    st = state_code.lower()
    if track not in ("core", "lidar", "sat"):
        raise ValueError(f"Invalid track: {track}")
    ledger = load_ledger(path)
    if st not in ledger["states"]:
        raise ValueError(f"State '{st}' not in 35-state target list")
    slot = ledger["states"][st][track]
    slot["status"] = status
    if bytes_staged is not None:
        slot["bytes"] = bytes_staged
    if objects is not None:
        slot["objects"] = objects
    if artifacts is not None:
        slot["artifacts"] = artifacts
    if throughput_mb_s is not None:
        slot["throughput_mb_s"] = round(throughput_mb_s, 2)
    if note is not None:
        slot["note"] = note
    slot["updated_at"] = datetime.now(timezone.utc).isoformat()
    recompute_totals(ledger)
    _atomic_write_json(path, ledger)
    return ledger


if __name__ == "__main__":
    l = init_ledger()
    print(f"Initialized {LEDGER_PATH} (C: free = {l['disk_guard']['current_free_gb']} GB)")
