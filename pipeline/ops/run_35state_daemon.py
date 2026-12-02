#!/usr/bin/env python3
"""Resumable continuous 35-state acquisition & R2 staging daemon.

Safely accumulates all 35 states into `r2://outland-35state-staging/` continuously:
- Strictly enforces C: free space >= 20.0 GiB (hard floor 15.0 GiB).
- Streams every completed artifact to R2 with SHA-256 + HEAD verification and deletes local scratch.
- Publishes `staging_manifest.json`, `manifest.dropin.json`, and `checksums.sha256` per state.
- Live-updates `runs/state_progress.json` after every artifact/state from ground-truth R2 listing.
- NEVER touches the 15 production `outland-*-packs` buckets or pushes to GitHub remote.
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
NAT_OUT = SCRATCH_ROOT / "nat_out"
DAEMON_LOG = RUNS_DIR / "daemon_35state.log"
PID_FILE = RUNS_DIR / "daemon_35state.pid"

sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import progress_ledger as ledger
import sync_ledger_from_r2 as r2_ledger
from pipeline.orchestrator import r2_sync

# Fast small/medium states first -> rapid verified accumulation, then all 35 states
PRIORITY_35 = [
    "ri", "de", "vt", "nh", "ct", "hi", "me", "nd", "ne", "wv",
    "nj", "md", "ar", "ma", "ms", "wa", "mn", "pa", "nc", "ny",
    "ks", "ok", "mo", "la", "al", "sc", "ga", "ky", "tn", "il",
    "mi", "or", "ca", "tx", "ak",
]


def log(msg: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    line = f"[{ts}] {msg}"
    print(line, flush=True)
    DAEMON_LOG.parent.mkdir(parents=True, exist_ok=True)
    with DAEMON_LOG.open("a", encoding="utf-8") as f:
        f.write(line + "\n")


def check_disk(min_free_gb: float = 20.0) -> float:
    free = ledger.get_disk_c_free_gb()
    if free < min_free_gb:
        log(f"DISK WARN: C: free={free} GiB < {min_free_gb} GiB; pruning temporary state scratch...")
        for p in SCRATCH_ROOT.glob("*"):
            if p.name in ("nat_out",):
                continue
            shutil.rmtree(p, ignore_errors=True)
        free = ledger.get_disk_c_free_gb()
        if free < 15.0:
            raise RuntimeError(f"HARD DISK GUARD ABORT: C: free={free} GiB < 15.0 GiB")
    return free


def run_cli(cmd: list[str], *, timeout_s: int = 7200) -> int:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(ROOT) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    log(f"EXEC: {' '.join(cmd)}")
    proc = subprocess.run(cmd, cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=timeout_s)
    if proc.returncode != 0:
        err_tail = (proc.stderr or proc.stdout or "").strip().splitlines()[-8:]
        log(f"FAIL (rc={proc.returncode}): {' | '.join(err_tail)}")
    else:
        log("OK (rc=0)")
    return proc.returncode


def refresh_ledger(active_job: dict[str, Any] | None) -> None:
    jobs = [active_job] if active_job else []
    try:
        data = r2_ledger.sync_from_r2(active_jobs=jobs)
        t = data["totals"]
        log(
            f"LEDGER: R2={t.get('r2_total_objects_all_prefixes', 0)} objs "
            f"({t.get('r2_total_mib_all_prefixes', 0)} MiB) | "
            f"core={t['core_states_completed']}/35 lidar={t['lidar_states_completed']}/35 sat={t['sat_states_completed']}/35 | "
            f"C: free={data['disk_guard']['current_free_gb']} GiB"
        )
    except Exception as exc:
        log(f"WARN: ledger sync error: {exc}")


def upload_next_national_file(nat_dir: Path, min_free_gb: float) -> bool:
    """Upload the smallest not-yet-uploaded file in nat_out/ to r2://outland-35state-staging/national/."""
    if not nat_dir.exists():
        return False
    files = sorted((p for p in nat_dir.rglob("*") if p.is_file()), key=lambda p: p.stat().st_size)
    for fpath in files:
        rel = fpath.relative_to(nat_dir).as_posix()
        r2_key = f"national/{rel}"
        existing = r2_sync.object_exists(r2_key, min_bytes=1)
        if existing and int(existing.get("size_bytes", 0)) == fpath.stat().st_size:
            continue
        check_disk(min_free_gb)
        refresh_ledger({"phase": "wave0_national_upload", "target": r2_key, "pid": os.getpid(), "started_at": datetime.now(timezone.utc).isoformat()})
        log(f"UPLOAD national: {r2_key} ({fpath.stat().st_size / (1024**2):.2f} MiB)")
        try:
            r2_sync.upload_file(fpath, r2_key, verify_pmtiles=False, delete_local=False)
        except Exception as exc:
            log(f"WARN: national upload failed for {r2_key}: {exc}")
        refresh_ledger(None)
        return True
    return False


def stage_state_wave1_fast(st: str, reg_entry: dict[str, Any], min_free_gb: float, nat_dir: Path) -> None:
    """Stage Core + terrain_z0_12 + sat_base_z0_13 + drop-in manifests for one state."""
    check_disk(min_free_gb)
    now = datetime.now(timezone.utc).isoformat()
    nat_arg = str(nat_dir) if nat_dir.exists() and (nat_dir / "national_manifest.json").exists() else "r2://outland-35state-staging/national"

    # 1. Core pack (basemap, parcels, public_hunt, search_db, regions, normalized parquet)
    core_ready = (
        r2_sync.object_exists(f"states/{st}/ready/{st}_basemap.pmtiles", min_bytes=100_000)
        and r2_sync.object_exists(f"states/{st}/ready/{st}_public_hunt.pmtiles", min_bytes=10_000)
        and r2_sync.object_exists(f"states/{st}/ready/{st}_search.db", min_bytes=10_000)
    )
    has_tippecanoe = bool(shutil.which("tippecanoe"))
    if not core_ready:
        work = SCRATCH_ROOT / f"daemon_core_{st}_work"
        out = SCRATCH_ROOT / f"daemon_core_{st}_out"
        work.mkdir(parents=True, exist_ok=True)
        out.mkdir(parents=True, exist_ok=True)
        refresh_ledger({"phase": "wave1_core", "state": st, "pid": os.getpid(), "started_at": now})
        if has_tippecanoe or st in ("ri", "de"):
            run_cli([
                sys.executable, "-m", "pipeline.core.cli", "build-state",
                "--state", st,
                "--registry", str(ROOT / "catalog" / "registry_35states.json"),
                "--national-catalog", str(ROOT / "catalog" / "national_sources.json"),
                "--national-dir", nat_arg,
                "--work-dir", str(work),
                "--out-dir", str(out),
                "--upload-r2", "--cleanup", "--resume",
                "--min-free-gb", str(min_free_gb),
            ], timeout_s=5400)
        else:
            # Windows without C++ tippecanoe: build real PMTiles for basemap + public_hunt + search_db + regions,
            # and stage 100% raw normalized/{st}_parcels.parquet (--no-pmtiles) so GHA C++ tippecanoe compiles MVT in seconds!
            run_cli([
                sys.executable, "-m", "pipeline.core.cli", "build-state",
                "--state", st,
                "--registry", str(ROOT / "catalog" / "registry_35states.json"),
                "--national-catalog", str(ROOT / "catalog" / "national_sources.json"),
                "--national-dir", nat_arg,
                "--work-dir", str(work),
                "--out-dir", str(out),
                "--layers", "regions,basemap,public_hunt,search_db",
                "--upload-r2", "--cleanup", "--resume",
                "--min-free-gb", str(min_free_gb),
            ], timeout_s=3600)
            run_cli([
                sys.executable, "-m", "pipeline.core.cli", "build-state",
                "--state", st,
                "--registry", str(ROOT / "catalog" / "registry_35states.json"),
                "--national-catalog", str(ROOT / "catalog" / "national_sources.json"),
                "--national-dir", nat_arg,
                "--work-dir", str(work),
                "--out-dir", str(out),
                "--layers", "parcels",
                "--no-pmtiles",
                "--upload-r2", "--cleanup", "--resume",
                "--min-free-gb", str(min_free_gb),
            ], timeout_s=3600)
        shutil.rmtree(work, ignore_errors=True)
        shutil.rmtree(out, ignore_errors=True)
        refresh_ledger(None)

    # 2. Base terrain z0-12
    if not r2_sync.object_exists(f"states/{st}/ready/{st}_terrain_z0_12.pmtiles", min_bytes=100_000):
        out = SCRATCH_ROOT / f"daemon_lidar_{st}_base"
        out.mkdir(parents=True, exist_ok=True)
        refresh_ledger({"phase": "wave1_terrain_base", "state": st, "pid": os.getpid(), "started_at": datetime.now(timezone.utc).isoformat()})
        run_cli([
            sys.executable, "-m", "pipeline.lidar.engine", "build-base",
            "--state", st,
            "--out-dir", str(out),
            "--download-threads", "16",
            "--upload-r2", "--cleanup", "--resume",
            "--min-free-gb", str(min_free_gb),
        ], timeout_s=1800)
        shutil.rmtree(out, ignore_errors=True)
        refresh_ledger(None)

    # 3. Sat base z0-13
    if not r2_sync.object_exists(f"states/{st}/ready/{st}_sat_base_z0_13.pmtiles", min_bytes=100_000):
        out = SCRATCH_ROOT / f"daemon_sat_{st}_base"
        out.mkdir(parents=True, exist_ok=True)
        refresh_ledger({"phase": "wave1_sat_base", "state": st, "pid": os.getpid(), "started_at": datetime.now(timezone.utc).isoformat()})
        run_cli([
            sys.executable, "-m", "pipeline.sat.cli", "build-part",
            "--state", st, "--region", "statewide", "--layers", "sat_base",
            "--out-dir", str(out),
            "--threads", "8",
            "--upload-r2", "--cleanup", "--resume",
            "--min-free-gb", str(min_free_gb),
        ], timeout_s=1800)
        shutil.rmtree(out, ignore_errors=True)
        refresh_ledger(None)

    # 4. Publish drop-in & staging manifests + checksums.sha256
    try:
        r2_sync.publish_state_manifests(st, reg_entry)
        log(f"PUBLISHED manifests for {st}")
    except Exception as exc:
        log(f"WARN: publish_state_manifests({st}) error: {exc}")
    refresh_ledger(None)


def stage_state_hd_lidar(st: str, reg_entry: dict[str, Any], min_free_gb: float) -> None:
    check_disk(min_free_gb)
    out = SCRATCH_ROOT / f"daemon_lidar_{st}_hd"
    out.mkdir(parents=True, exist_ok=True)
    refresh_ledger({"phase": "wave1c_lidar_hd", "state": st, "pid": os.getpid(), "started_at": datetime.now(timezone.utc).isoformat()})
    run_cli([
        sys.executable, "-m", "pipeline.lidar.engine", "build-hd",
        "--state", st, "--blocks", "all", "--source", "mapterhorn",
        "--out-dir", str(out),
        "--download-threads", "16",
        "--upload-r2", "--cleanup", "--resume",
        "--min-free-gb", str(min_free_gb),
    ], timeout_s=10800)
    shutil.rmtree(out, ignore_errors=True)
    try:
        r2_sync.publish_state_manifests(st, reg_entry)
    except Exception as exc:
        log(f"WARN: publish_state_manifests({st}) post-lidar error: {exc}")
    refresh_ledger(None)


def main() -> int:
    parser = argparse.ArgumentParser(description="Continuous 35-state R2 staging daemon (C: >= 20 GiB guard)")
    parser.add_argument("--min-free-gb", type=float, default=20.0)
    parser.add_argument("--states", default="all", help="Comma-separated states or 'all' (35 states)")
    parser.add_argument("--skip-national-upload", action="store_true")
    parser.add_argument("--skip-hd-lidar", action="store_true")
    args = parser.parse_args()

    PID_FILE.parent.mkdir(parents=True, exist_ok=True)
    PID_FILE.write_text(str(os.getpid()), encoding="utf-8")

    registry = json.loads((ROOT / "catalog" / "registry_35states.json").read_text(encoding="utf-8"))
    states = PRIORITY_35 if args.states.strip().lower() == "all" else [s.strip().lower() for s in args.states.split(",") if s.strip()]

    log(f"DAEMON START pid={os.getpid()} | states={len(states)} | min_free_gb={args.min_free_gb} | C: free={ledger.get_disk_c_free_gb()} GiB")

    # Interleave Wave 1A/1B state packs with remaining large Wave 0 national files
    # so both states/* and national/* grow continuously in R2!
    for idx, st in enumerate(states):
        try:
            stage_state_wave1_fast(st, registry[st], args.min_free_gb, NAT_OUT)
        except Exception as exc:
            log(f"ERROR wave1_fast({st}): {exc}")
        if not args.skip_national_upload:
            upload_next_national_file(NAT_OUT, args.min_free_gb)

    # Drain any remaining Wave 0 national files
    if not args.skip_national_upload:
        while upload_next_national_file(NAT_OUT, args.min_free_gb):
            pass

    # Wave 1C: Full HD LiDAR (z13-14) across all target states
    if not args.skip_hd_lidar:
        for st in states:
            try:
                stage_state_hd_lidar(st, registry[st], args.min_free_gb)
            except Exception as exc:
                log(f"ERROR hd_lidar({st}): {exc}")

    refresh_ledger(None)
    log("DAEMON PASS COMPLETE")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
