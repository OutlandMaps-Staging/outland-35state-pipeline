#!/usr/bin/env python3
"""Head-to-head speedup benchmark runner: NEW 35-state pipeline vs OLD 15-state pipeline.

Invokes the locked CLI benchmark subcommands defined in docs/ARCHITECTURE.md §5:
- Core:  `python -m pipeline.core.cli benchmark --state <st> --out <json>`
- Sat:   `python -m pipeline.sat.cli benchmark --bbox <w,s,e,n> --out <json> --zoom 17 --compare-legacy`
- LiDAR: `python -m pipeline.lidar.engine benchmark --bbox <w,s,e,n> --out <json>`

Aggregates results into:
- runs/benchmark_results.json
- runs/benchmark_report.md
Optionally uploads proofs to `r2://outland-35state-staging/benchmarks/` via `pipeline.orchestrator.r2_sync`.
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
BENCH_DIR = RUNS_DIR / "benchmarks"
RESULTS_JSON = RUNS_DIR / "benchmark_results.json"
REPORT_MD = RUNS_DIR / "benchmark_report.md"

DEFAULT_CORE_STATE = "ri"
# Small clean CONUS NAIP + 3DEP 1m test bbox in Vermont (verified 2023 1m COGs + 2023/2025 NAIP)
DEFAULT_SAT_STATE = "vt"
DEFAULT_SAT_BBOX = "-72.60,44.24,-72.56,44.28"
DEFAULT_LIDAR_STATE = "vt"
DEFAULT_LIDAR_BBOX = "-72.65,44.20,-72.55,44.30"


def check_c_disk_floor(min_free_gb: float = 15.0) -> float:
    usage = shutil.disk_usage("C:\\" if os.name == "nt" else "/")
    free_gb = round(usage.free / (1024**3), 2)
    if free_gb < min_free_gb:
        raise RuntimeError(f"C: free space {free_gb} GiB < safety floor {min_free_gb} GiB")
    return free_gb


def run_track_benchmark(track: str, *, state: str, sat_bbox: str, lidar_bbox: str, timeout_s: int = 300) -> dict[str, Any]:
    BENCH_DIR.mkdir(parents=True, exist_ok=True)
    out_file = BENCH_DIR / f"bench_{track}.json"
    if out_file.exists():
        out_file.unlink()

    if track == "core":
        cmd = [sys.executable, "-m", "pipeline.core.cli", "benchmark", "--state", state, "--out", str(out_file)]
    elif track == "sat":
        cmd = [
            sys.executable, "-m", "pipeline.sat.cli", "benchmark",
            "--state", DEFAULT_SAT_STATE,
            f"--bbox={sat_bbox}", "--zoom", "17", "--compare-legacy", "--out", str(out_file),
        ]
    elif track == "lidar":
        cmd = [
            sys.executable, "-m", "pipeline.lidar.engine", "benchmark",
            "--state", DEFAULT_LIDAR_STATE,
            f"--bbox={lidar_bbox}", "--out", str(out_file),
        ]
    else:
        raise ValueError(f"Unknown track: {track}")

    env = dict(os.environ)
    env["PYTHONPATH"] = str(ROOT) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=timeout_s)
    wall_s = round(time.perf_counter() - t0, 2)

    record: dict[str, Any] = {
        "track": track,
        "command": " ".join(cmd),
        "returncode": proc.returncode,
        "wall_seconds": wall_s,
        "output_path": str(out_file),
        "stdout_tail": proc.stdout[-1500:] if proc.stdout else "",
        "stderr_tail": proc.stderr[-1500:] if proc.stderr else "",
    }
    if out_file.exists():
        try:
            record["data"] = json.loads(out_file.read_text(encoding="utf-8"))
        except Exception as exc:
            record["parse_error"] = str(exc)
    return record


def _fmt_summary_row(track: str, rec: dict[str, Any]) -> str:
    if rec.get("returncode") != 0 or "data" not in rec:
        return f"| {track} | FAILED (rc={rec.get('returncode')}) | — | — | — | {rec.get('wall_seconds')}s |"
    d = rec["data"]
    # Flexibly extract speedup / rate fields from engine JSON formats
    speedup = (
        d.get("speedup_x")
        or d.get("speedup")
        or d.get("speedup_vs_legacy_x")
        or d.get("speedup_vs_imageserver_x")
        or (d.get("summary") or {}).get("speedup_x")
    )
    old_rate = d.get("old_rate") or d.get("legacy_tiles_per_sec") or d.get("legacy_mb_s") or (d.get("legacy") or {}).get("mb_s") or (d.get("legacy") or {}).get("tiles_per_sec")
    new_rate = d.get("new_rate") or d.get("new_tiles_per_sec") or d.get("new_mb_s") or (d.get("new") or {}).get("mb_s") or (d.get("new") or {}).get("tiles_per_sec")
    sp_str = f"**{speedup:.2f}x**" if isinstance(speedup, (int, float)) else str(speedup or "see JSON")
    return f"| {track} | PASS | {old_rate if old_rate is not None else 'see JSON'} | {new_rate if new_rate is not None else 'see JSON'} | {sp_str} | {rec.get('wall_seconds')}s |"


def write_outputs(results: dict[str, Any]) -> None:
    RUNS_DIR.mkdir(parents=True, exist_ok=True)
    RESULTS_JSON.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")

    lines = [
        "# Outland Maps 35-State Pipeline — Timed Speedup Benchmark Report",
        "",
        f"- Generated: `{results['generated_at']}`",
        f"- Local C: Free Space: `{results['disk_c_free_gb']} GiB` (floor: `>= 15.0 GiB`)",
        "",
        "| Track | Status | Old Baseline | New 35-State Engine | Speedup | Wall Time |",
        "|---|---|---|---|---|---|",
    ]
    for track, rec in results["tracks"].items():
        lines.append(_fmt_summary_row(track, rec))
    lines.append("")
    lines.append("Full per-track metrics stored in `runs/benchmark_results.json` and `runs/benchmarks/bench_*.json`.")
    REPORT_MD.write_text("\n".join(lines) + "\n", encoding="utf-8")


def upload_proofs_to_r2() -> list[dict[str, Any]]:
    sys.path.insert(0, str(ROOT))
    from pipeline.orchestrator import r2_sync

    uploaded = []
    targets: list[tuple[Path, str, str]] = [
        (RESULTS_JSON, "benchmarks/benchmark_results.json", "application/json"),
        (REPORT_MD, "benchmarks/benchmark_report.md", "text/markdown"),
    ]
    for p in sorted(BENCH_DIR.glob("bench_*.json")):
        targets.append((p, f"benchmarks/{p.name}", "application/json"))

    for local_p, r2_key, ctype in targets:
        if local_p.exists():
            res = r2_sync.upload_file(local_p, r2_key, verify_pmtiles=False, delete_local=False, content_type=ctype)
            uploaded.append({"r2_key": r2_key, "size_bytes": getattr(res, "size_bytes", local_p.stat().st_size), "sha256": getattr(res, "sha256", None)})
    return uploaded


def main() -> int:
    parser = argparse.ArgumentParser(description="Run head-to-head pipeline speedup benchmarks")
    parser.add_argument("--dry-run", action="store_true", help="Verify environment & print planned commands")
    parser.add_argument("--tracks", nargs="+", default=["core", "sat", "lidar"], choices=["core", "sat", "lidar"])
    parser.add_argument("--core-state", default=DEFAULT_CORE_STATE)
    parser.add_argument("--sat-bbox", default=DEFAULT_SAT_BBOX)
    parser.add_argument("--lidar-bbox", default=DEFAULT_LIDAR_BBOX)
    parser.add_argument("--upload-r2", action="store_true", help="Upload benchmark proofs to r2://outland-35state-staging/benchmarks/")
    args = parser.parse_args()

    free_gb = check_c_disk_floor(15.0)
    if args.dry_run:
        print(json.dumps({
            "dry_run": True,
            "disk_c_free_gb": free_gb,
            "tracks": args.tracks,
            "core_state": args.core_state,
            "sat_bbox": args.sat_bbox,
            "lidar_bbox": args.lidar_bbox,
        }, indent=2))
        return 0

    baseline_env = {}
    base_path = RUNS_DIR / "baseline_env.json"
    if base_path.exists():
        baseline_env = json.loads(base_path.read_text(encoding="utf-8"))

    track_results: dict[str, Any] = {}
    if RESULTS_JSON.exists():
        try:
            prev = json.loads(RESULTS_JSON.read_text(encoding="utf-8"))
            track_results.update(prev.get("tracks", {}))
        except Exception:
            pass
    failures = 0
    for tr in args.tracks:
        check_c_disk_floor(15.0)
        rec = run_track_benchmark(tr, state=args.core_state, sat_bbox=args.sat_bbox, lidar_bbox=args.lidar_bbox)
        track_results[tr] = rec
        if rec["returncode"] != 0:
            failures += 1

    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "disk_c_free_gb": check_c_disk_floor(15.0),
        "baseline_env_summary": {
            "platform": baseline_env.get("platform"),
            "network_baseline": baseline_env.get("network_baseline"),
        },
        "tracks": track_results,
    }
    write_outputs(payload)

    if args.upload_r2:
        payload["r2_uploads"] = upload_proofs_to_r2()
        write_outputs(payload)

    print(json.dumps({
        "results_json": str(RESULTS_JSON),
        "report_md": str(REPORT_MD),
        "failures": failures,
        "tracks": {k: {"rc": v["returncode"], "wall_s": v["wall_seconds"]} for k, v in track_results.items()},
    }, indent=2))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
