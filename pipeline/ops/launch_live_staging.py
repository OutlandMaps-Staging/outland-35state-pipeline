#!/usr/bin/env python3
"""Live 35-State Acquisition & Staging Launcher + Resumable Background Daemon.

Policy & Safety Invariants (#38 + ARCHITECTURE.md):
- Staging target: ONLY `r2://outland-35state-staging/` (zero contact with 15 prod buckets).
- Strict local C: free-space floor: `>= 20.0 GiB` (well above the 15.0 GiB hard floor).
- Streams every completed artifact to R2 with SHA-256 verification and deletes local temp scratch immediately.
- Updates `runs/state_progress.json` atomically after every artifact/step so `verify-data` can audit live progress.
- Never pushes to GitHub remote (Gate B remains local-staged until user confirms `deploy_github_cloud.py --execute`).
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
RUNS_DIR = ROOT / "runs"
SCRATCH_ROOT = RUNS_DIR / "scratch"
DAEMON_LOG = RUNS_DIR / "live_staging_daemon.log"

sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import progress_ledger as ledger

# Priority Wave 1 fast-win states (small/medium clean states first so real artifacts land in minutes!)
# RI & DE are tiny fast wins; VT, NH, ND, NE, HI, ME, CT, AR, WV, WA follow; then all 35 states!
PRIORITY_ORDER_35 = [
    "ri", "de", "vt", "nh", "hi", "ct", "me", "nd", "ne", "wv",
    "nj", "md", "ar", "ma", "ms", "wa", "mn", "pa", "nc", "ny",
    "ks", "ok", "mo", "la", "al", "sc", "ga", "ky", "tn", "il",
    "mi", "or", "ca", "tx", "ak",
]

MIN_FREE_DAEMON_GB = 20.0
HARD_FLOOR_GB = 15.0


def log(msg: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    line = f"[{ts}] {msg}"
    print(line, flush=True)
    DAEMON_LOG.parent.mkdir(parents=True, exist_ok=True)
    with DAEMON_LOG.open("a", encoding="utf-8") as f:
        f.write(line + "\n")


def check_disk_guard(min_gb: float = MIN_FREE_DAEMON_GB) -> float:
    free_gb = ledger.get_disk_c_free_gb()
    if free_gb < min_gb:
        # Clean scratch before aborting
        if SCRATCH_ROOT.exists():
            shutil.rmtree(SCRATCH_ROOT, ignore_errors=True)
        free_gb = ledger.get_disk_c_free_gb()
        if free_gb < HARD_FLOOR_GB:
            raise RuntimeError(f"DISK GUARD ABORT: C: free={free_gb} GiB < hard floor {HARD_FLOOR_GB} GiB")
        if free_gb < min_gb:
            raise RuntimeError(f"DISK GUARD PAUSE: C: free={free_gb} GiB < daemon floor {min_gb} GiB")
    return free_gb


def run_module(cmd: list[str], *, timeout_s: int = 3600) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(ROOT) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    log(f"RUN: {' '.join(cmd)}")
    proc = subprocess.run(cmd, cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=timeout_s)
    if proc.stdout:
        tail = proc.stdout.strip().splitlines()[-8:]
        for l in tail:
            log(f"  [out] {l}")
    if proc.returncode != 0 and proc.stderr:
        tail = proc.stderr.strip().splitlines()[-12:]
        for l in tail:
            log(f"  [err] {l}")
    return proc


def sync_r2_stats_for_state(state_code: str) -> dict[str, Any]:
    """Query R2 outland-35state-staging/states/{st}/ to record exact live staged bytes/objects."""
    from pipeline.orchestrator import r2_sync

    s3 = r2_sync._get_client() if hasattr(r2_sync, "_get_client") else None
    if s3 is None:
        return {}
    prefix = f"states/{state_code}/"
    paginator = s3.get_paginator("list_objects_v2")
    core_b = core_n = lidar_b = lidar_n = sat_b = sat_n = 0
    core_a: list[str] = []
    lidar_a: list[str] = []
    sat_a: list[str] = []
    for page in paginator.paginate(Bucket="outland-35state-staging", Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            sz = int(obj["Size"])
            name = key.rsplit("/", 1)[-1]
            if "_terrain_" in name or "_lidar_" in name:
                lidar_b += sz
                lidar_n += 1
                lidar_a.append(key)
            elif "_sat_" in name:
                sat_b += sz
                sat_n += 1
                sat_a.append(key)
            else:
                core_b += sz
                core_n += 1
                core_a.append(key)
    return {
        "core": (core_b, core_n, core_a),
        "lidar": (lidar_b, lidar_n, lidar_a),
        "sat": (sat_b, sat_n, sat_a),
    }


def run_wave0_national(min_free_gb: float = MIN_FREE_DAEMON_GB, resume: bool = True) -> bool:
    check_disk_guard(min_free_gb)
    work_dir = SCRATCH_ROOT / "national_work"
    out_dir = SCRATCH_ROOT / "national_out"
    work_dir.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)

    ledger.update_national("wave0_bundle", "running", note="Fetching & staging 14 national bulk sources -> r2://outland-35state-staging/national/")
    cmd = [
        sys.executable, "-m", "pipeline.core.cli", "fetch-national",
        "--catalog", str(ROOT / "catalog" / "national_sources.json"),
        "--work-dir", str(work_dir),
        "--out-dir", str(out_dir),
        "--upload-r2",
        "--min-free-gb", str(min_free_gb),
    ]
    if resume:
        cmd.append("--resume")

    t0 = time.perf_counter()
    proc = run_module(cmd, timeout_s=7200)
    elapsed = round(time.perf_counter() - t0, 1)

    # Clean work/out scratch immediately after R2 upload
    shutil.rmtree(work_dir, ignore_errors=True)
    shutil.rmtree(out_dir, ignore_errors=True)

    if proc.returncode != 0:
        ledger.update_national("wave0_bundle", "failed", note=f"rc={proc.returncode} after {elapsed}s")
        return False

    # Inspect actual staged objects in R2 national/
    nat_bytes = 0
    nat_objs = 0
    nat_keys: list[str] = []
    try:
        from pipeline.orchestrator import r2_sync
        client = r2_sync.get_r2_client() if hasattr(r2_sync, "get_r2_client") else None
        if client:
            for page in client.get_paginator("list_objects_v2").paginate(Bucket="outland-35state-staging", Prefix="national/"):
                for obj in page.get("Contents", []):
                    nat_bytes += int(obj["Size"])
                    nat_objs += 1
                    nat_keys.append(obj["Key"])
    except Exception as exc:
        log(f"WARN: could not list R2 national/: {exc}")

    ledger.update_national(
        "wave0_bundle",
        "completed",
        bytes_staged=nat_bytes,
        objects=nat_objs,
        artifacts=nat_keys,
        note=f"Completed in {elapsed}s ({nat_objs} objects, {nat_bytes / (1024**2):.1f} MiB staged in R2)",
    )
    return True


def run_state_core(state: str, min_free_gb: float = MIN_FREE_DAEMON_GB, resume: bool = True) -> bool:
    check_disk_guard(min_free_gb)
    work_dir = SCRATCH_ROOT / f"core_{state}_work"
    out_dir = SCRATCH_ROOT / f"core_{state}_out"
    work_dir.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)

    ledger.update_state(state, "core", "running", note="Building & uploading Core pack")
    cmd = [
        sys.executable, "-m", "pipeline.core.cli", "build-state",
        "--state", state,
        "--registry", str(ROOT / "catalog" / "registry_35states.json"),
        "--national-catalog", str(ROOT / "catalog" / "national_sources.json"),
        "--national-dir", "r2://outland-35state-staging/national",
        "--work-dir", str(work_dir),
        "--out-dir", str(out_dir),
        "--upload-r2",
        "--cleanup",
        "--min-free-gb", str(min_free_gb),
    ]
    if resume:
        cmd.append("--resume")

    t0 = time.perf_counter()
    proc = run_module(cmd, timeout_s=3600)
    elapsed = round(time.perf_counter() - t0, 1)
    shutil.rmtree(work_dir, ignore_errors=True)
    shutil.rmtree(out_dir, ignore_errors=True)

    if proc.returncode != 0:
        ledger.update_state(state, "core", "failed", note=f"rc={proc.returncode} after {elapsed}s")
        return False

    ledger.update_state(state, "core", "completed", note=f"Core staged in {elapsed}s")
    return True


def run_state_lidar_base_and_sample(state: str, *, full_hd: bool = False, min_free_gb: float = MIN_FREE_DAEMON_GB, resume: bool = True) -> bool:
    check_disk_guard(min_free_gb)
    out_dir = SCRATCH_ROOT / f"lidar_{state}_out"
    out_dir.mkdir(parents=True, exist_ok=True)
    ledger.update_state(state, "lidar", "running", note="Staging base terrain_z0_12 + HD LiDAR")

    cmd_base = [
        sys.executable, "-m", "pipeline.lidar.engine", "build-base",
        "--state", state,
        "--out-dir", str(out_dir),
        "--download-threads", "16",
        "--upload-r2",
        "--cleanup",
        "--min-free-gb", str(min_free_gb),
    ]
    if resume:
        cmd_base.append("--resume")
    t0 = time.perf_counter()
    p_base = run_module(cmd_base, timeout_s=1800)

    p_hd_rc = 0
    if full_hd:
        cmd_hd = [
            sys.executable, "-m", "pipeline.lidar.engine", "build-hd",
            "--state", state,
            "--blocks", "all",
            "--source", "auto",
            "--out-dir", str(out_dir),
            "--download-threads", "16",
            "--upload-r2",
            "--cleanup",
            "--min-free-gb", str(min_free_gb),
        ]
        if resume:
            cmd_hd.append("--resume")
        p_hd = run_module(cmd_hd, timeout_s=7200)
        p_hd_rc = p_hd.returncode

    shutil.rmtree(out_dir, ignore_errors=True)
    elapsed = round(time.perf_counter() - t0, 1)
    if p_base.returncode != 0 or p_hd_rc != 0:
        ledger.update_state(state, "lidar", "failed", note=f"base_rc={p_base.returncode} hd_rc={p_hd_rc} ({elapsed}s)")
        return False

    ledger.update_state(state, "lidar", "completed" if full_hd else "partial_base", note=f"LiDAR staged in {elapsed}s")
    return True


def run_state_sat_sample(state: str, region: str = "r1", bbox: str | None = None, layers: str = "hd,z17", min_free_gb: float = MIN_FREE_DAEMON_GB) -> bool:
    check_disk_guard(min_free_gb)
    out_dir = SCRATCH_ROOT / f"sat_{state}_out"
    out_dir.mkdir(parents=True, exist_ok=True)
    ledger.update_state(state, "sat", "running", note=f"Staging sat {layers} ({region})")

    cmd = [
        sys.executable, "-m", "pipeline.sat.cli", "build-part",
        "--state", state,
        "--region", region,
        "--layers", layers,
        "--sat-catalog", str(ROOT / "catalog" / "sat_lidar_sources.json"),
        "--out-dir", str(out_dir),
        "--threads", "8",
        "--upload-r2",
        "--cleanup",
        "--min-free-gb", str(min_free_gb),
        "--resume",
    ]
    if bbox:
        cmd.extend(["--bbox", bbox])
    t0 = time.perf_counter()
    proc = run_module(cmd, timeout_s=3600)
    elapsed = round(time.perf_counter() - t0, 1)
    shutil.rmtree(out_dir, ignore_errors=True)
    if proc.returncode != 0:
        ledger.update_state(state, "sat", "failed", note=f"rc={proc.returncode} ({elapsed}s)")
        return False
    ledger.update_state(state, "sat", "in_progress" if bbox else "completed", note=f"Sat {layers} staged in {elapsed}s")
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description="Launch live 35-state staging downloads to r2://outland-35state-staging")
    parser.add_argument("--wave0", action="store_true", help="Run Wave 0 national bulk acquisition")
    parser.add_argument("--states", default="ri,de,vt", help="Comma-separated state codes or 'all' (35 states)")
    parser.add_argument("--tracks", default="core,lidar", help="Comma-separated tracks: core,lidar,lidar-full,sat")
    parser.add_argument("--min-free-gb", type=float, default=MIN_FREE_DAEMON_GB, help="Minimum C: free space GiB (default 20.0)")
    parser.add_argument("--sat-bbox", default=None, help="Optional bbox for initial sat verification sample")
    args = parser.parse_args()

    # Ensure staging_target is set in ledger
    cur = ledger.load_ledger()
    cur["staging_target"] = "r2://outland-35state-staging/"
    ledger.recompute_totals(cur)
    ledger._atomic_write_json(ledger.LEDGER_PATH, cur)

    tracks = {t.strip().lower() for t in args.tracks.split(",") if t.strip()}
    states = PRIORITY_ORDER_35 if args.states.strip().lower() == "all" else [s.strip().lower() for s in args.states.split(",") if s.strip()]

    log(f"Starting live staging run | wave0={args.wave0} | states={states} | tracks={sorted(tracks)} | C: free={ledger.get_disk_c_free_gb()} GiB")

    if args.wave0:
        run_wave0_national(min_free_gb=args.min_free_gb)

    for st in states:
        try:
            check_disk_guard(args.min_free_gb)
            if "core" in tracks:
                run_state_core(st, min_free_gb=args.min_free_gb)
            if "lidar-full" in tracks:
                run_state_lidar_base_and_sample(st, full_hd=True, min_free_gb=args.min_free_gb)
            elif "lidar" in tracks:
                run_state_lidar_base_and_sample(st, full_hd=False, min_free_gb=args.min_free_gb)
            if "sat" in tracks:
                run_state_sat_sample(st, bbox=args.sat_bbox, min_free_gb=args.min_free_gb)
        except Exception as exc:
            log(f"ERROR on state {st}: {exc}")
            continue

    log(f"Live staging batch finished | C: free={ledger.get_disk_c_free_gb()} GiB")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
