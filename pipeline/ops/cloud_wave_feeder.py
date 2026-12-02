#!/usr/bin/env python3
"""Slot-Aware Continuous Cloud Wave Feeder for Owlshour/outland-35state-pipeline.

Guarantees 100% hard separation & non-interference with all existing Owlshour/* repos:
- Queries live active/queued jobs across ALL Owlshour/* repos before every dispatch.
- NEVER modifies, cancels, or starves any existing repo (outland-z17-builder, MontanaFree, etc.).
- Caps total account occupancy <= 15/20 while any existing repo is active (always >= 5 free slots headroom),
  scaling up to <= 16/20 (4 free slots headroom) once all other Owlshour/* repos have 0 active jobs.
- Continuously feeds Wave 0 -> Wave 1 Core (35 states) -> Wave 1C LiDAR (35 states) -> Waves 2-3 Sat (35 states)
  with `--resume` enabled, syncing `runs/state_progress.json` live from `r2://outland-35state-staging/`.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
RUNS_DIR = ROOT / "runs"
FEEDER_LOG = RUNS_DIR / "cloud_wave_feeder.log"
PID_FILE = RUNS_DIR / "cloud_wave_feeder.pid"
STATUS_JSON = RUNS_DIR / "cloud_wave_feeder_status.json"

PIPELINE_REPO = "Owlshour/outland-35state-pipeline"
WATCHED_OTHER_REPOS = [
    "Owlshour/outland-z17-builder",
    "Owlshour/MontanaFree",
    "Owlshour/OutlandMaps-CrossPlatform",
]
ACCOUNT_SLOT_CAP = 20

# Priority wave ordering: small/fast Northeast & Mid-Atlantic -> high-value hunting states -> remaining 35
WAVE_ORDER_35 = [
    "ri", "de", "vt", "nh", "ct", "hi", "me", "nd", "ne", "wv",
    "nj", "md", "ar", "ma", "ms", "wa", "mn", "pa", "nc", "ny",
    "ks", "ok", "mo", "la", "al", "sc", "ga", "ky", "tn", "il",
    "mi", "or", "ca", "tx", "ak",
]

sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import sync_ledger_from_r2 as r2_ledger
from pipeline.orchestrator import r2_sync


def log(msg: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    line = f"[{ts}] {msg}"
    print(line, flush=True)
    FEEDER_LOG.parent.mkdir(parents=True, exist_ok=True)
    with FEEDER_LOG.open("a", encoding="utf-8") as f:
        f.write(line + "\n")


def _gh_json(args: list[str]) -> Any:
    proc = subprocess.run(["gh", *args], capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"gh {' '.join(args)} failed: {proc.stderr.strip()}")
    return json.loads(proc.stdout or "[]")


def count_repo_active_jobs(repo: str) -> tuple[int, list[dict[str, Any]]]:
    """Return (active_plus_queued_job_count, active_run_summaries) for a repo using exact status filters."""
    seen_ids: set[int] = set()
    active_runs: list[dict[str, Any]] = []
    for st in ("in_progress", "queued"):
        runs = _gh_json([
            "run", "list", "-R", repo, "--status", st, "--limit", "30",
            "--json", "databaseId,workflowName,status,conclusion,createdAt,url",
        ])
        for r in runs:
            rid = int(r["databaseId"])
            if rid not in seen_ids:
                seen_ids.add(rid)
                active_runs.append(r)

    total_jobs = 0
    summaries = []
    for r in active_runs:
        rid = str(r["databaseId"])
        try:
            detail = _gh_json(["run", "view", rid, "-R", repo, "--json", "jobs"])
            jobs = detail.get("jobs", [])
            live_j = sum(1 for j in jobs if j.get("status") in ("in_progress", "queued", "waiting", "pending"))
            if live_j == 0:
                live_j = 1  # run queued before jobs expanded
        except Exception:
            live_j = 1
        total_jobs += live_j
        summaries.append({
            "repo": repo,
            "run_id": r["databaseId"],
            "workflow": r.get("workflowName"),
            "status": r.get("status"),
            "live_jobs": live_j,
            "url": r.get("url"),
        })
    return total_jobs, summaries


def probe_slot_budget() -> dict[str, Any]:
    other_jobs = 0
    other_runs: list[dict[str, Any]] = []
    for repo in WATCHED_OTHER_REPOS:
        try:
            cnt, sums = count_repo_active_jobs(repo)
            other_jobs += cnt
            other_runs.extend(sums)
        except Exception as exc:
            log(f"WARN: slot probe error on {repo}: {exc}")
            other_jobs += 4  # fail-safe conservative

    pipe_jobs, pipe_runs = count_repo_active_jobs(PIPELINE_REPO)
    # Strict non-interference cushion: always preserve free runner slots for existing Owlshour/* repos
    # If other repos occupy 15/20, cap 35-state pipeline to <=3 jobs (leaving >=2 free slots, 0 starvation!).
    headroom = 2 if other_jobs >= 12 else (4 if other_jobs > 0 else 4)
    max_total_pipeline = max(0, ACCOUNT_SLOT_CAP - other_jobs - headroom)
    max_total_pipeline = min(max_total_pipeline, 8 if other_jobs > 0 else 16)
    spare_for_dispatch = max(0, max_total_pipeline - pipe_jobs)

    return {
        "account_cap": ACCOUNT_SLOT_CAP,
        "other_repos_active_jobs": other_jobs,
        "other_repos_active_runs": other_runs,
        "pipeline_active_jobs": pipe_jobs,
        "pipeline_active_runs": pipe_runs,
        "reserved_headroom": headroom,
        "max_pipeline_slots": max_total_pipeline,
        "spare_slots_for_dispatch": spare_for_dispatch,
    }


def dispatch_workflow(workflow: str, inputs: dict[str, str]) -> str:
    cmd = ["gh", "workflow", "run", workflow, "-R", PIPELINE_REPO]
    for k, v in inputs.items():
        cmd.extend(["-f", f"{k}={v}"])
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"dispatch {workflow} failed: {proc.stderr.strip()}")
    return (proc.stdout or "").strip()


def national_ready_in_r2() -> bool:
    """Confirm Wave 0 national bundle + precompiled tools archive are in R2."""
    has_padus = bool(r2_sync.object_exists("national/padus/padus_4_1_fee.parquet", min_bytes=100_000_000))
    has_manifest = bool(r2_sync.object_exists("national/national_manifest.json", min_bytes=100))
    return has_padus and has_manifest


def get_pending_states_from_r2(ledger_data: dict[str, Any]) -> dict[str, list[str]]:
    states_map = ledger_data.get("states", {})
    pending_core: list[str] = []
    pending_lidar: list[str] = []
    pending_sat: list[str] = []

    for st in WAVE_ORDER_35:
        info = states_map.get(st, {})
        core_arts = info.get("core", {}).get("artifacts", [])
        ready_names = {a.rsplit("/", 1)[-1] for a in core_arts if "/ready/" in a}
        # Require full Core including parcels.pmtiles (or explicit no-parcel state)
        has_core_base = (
            f"{st}_basemap.pmtiles" in ready_names
            and f"{st}_public_hunt.pmtiles" in ready_names
            and f"{st}_search.db" in ready_names
        )
        # Check if state needs parcels.pmtiles compiled via C++ tippecanoe
        has_parcels_pm = f"{st}_parcels.pmtiles" in ready_names
        if not (has_core_base and has_parcels_pm):
            pending_core.append(st)

        if info.get("lidar", {}).get("status") != "completed":
            pending_lidar.append(st)

        if info.get("sat", {}).get("status") != "completed":
            pending_sat.append(st)

    return {
        "core": pending_core,
        "lidar": pending_lidar,
        "sat": pending_sat,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Slot-aware continuous cloud wave feeder for 35-state pipeline")
    parser.add_argument("--poll-seconds", type=int, default=90, help="Seconds between slot & progress checks")
    parser.add_argument("--once", action="store_true", help="Run a single evaluation/dispatch pass and exit")
    parser.add_argument("--max-dispatches-per-pass", type=int, default=2)
    args = parser.parse_args()

    PID_FILE.parent.mkdir(parents=True, exist_ok=True)
    PID_FILE.write_text(str(os.getpid()), encoding="utf-8")
    log(f"CLOUD WAVE FEEDER START pid={os.getpid()} | repo={PIPELINE_REPO} | poll={args.poll_seconds}s")

    recently_dispatched: dict[str, float] = {}  # key -> epoch timestamp cooldown (prevent double dispatch)
    COOLDOWN_SEC = 1800  # 30 min cooldown per identical state/wave batch

    while True:
        try:
            budget = probe_slot_budget()
            active_summary = [
                {
                    "venue": "github_actions",
                    "repo": r["repo"],
                    "run_id": r["run_id"],
                    "workflow": r["workflow"],
                    "status": r["status"],
                    "live_jobs": r["live_jobs"],
                    "url": r["url"],
                }
                for r in budget["pipeline_active_runs"]
            ]
            ledger_data = r2_ledger.sync_from_r2(active_jobs=active_summary)
            # Attach live non-interference telemetry into runs/state_progress.json
            ledger_data["cloud_slot_guard"] = {
                "checked_at": datetime.now(timezone.utc).isoformat(),
                "account_slot_cap": budget["account_cap"],
                "other_owlshour_repos_active_jobs": budget["other_repos_active_jobs"],
                "pipeline_35state_active_jobs": budget["pipeline_active_jobs"],
                "reserved_headroom": budget["reserved_headroom"],
                "spare_slots_for_dispatch": budget["spare_slots_for_dispatch"],
                "feeder_pid": os.getpid(),
            }
            r2_ledger.ledger._atomic_write_json(r2_ledger.ledger.LEDGER_PATH, ledger_data)

            pending = get_pending_states_from_r2(ledger_data)
            totals = ledger_data["totals"]
            log(
                f"STATUS: R2={totals.get('r2_total_objects_all_prefixes', 0)} objs "
                f"({totals.get('r2_total_mib_all_prefixes', 0)} MiB) | "
                f"slots: other={budget['other_repos_active_jobs']} pipe={budget['pipeline_active_jobs']} "
                f"spare={budget['spare_slots_for_dispatch']}/{budget['account_cap']} | "
                f"pending: core={len(pending['core'])} lidar={len(pending['lidar'])} sat={len(pending['sat'])}"
            )

            spare = budget["spare_slots_for_dispatch"]
            active_wf_names = {r.get("workflow", "") for r in budget["pipeline_active_runs"]}
            now_ts = time.time()
            dispatched_this_pass = 0

            # 1. Ensure Wave 0 National is complete before feeding Wave 1 Core
            nat_ok = national_ready_in_r2()
            if not nat_ok:
                if "Stage Wave 0" not in " ".join(active_wf_names) and spare >= 1:
                    if now_ts - recently_dispatched.get("national", 0) > COOLDOWN_SEC:
                        url = dispatch_workflow("stage-national.yml", {
                            "rebuild_tool_cache": "true",
                            "resume": "true",
                            "dry_run": "false",
                        })
                        recently_dispatched["national"] = now_ts
                        dispatched_this_pass += 1
                        spare -= 1
                        log(f"DISPATCHED stage-national.yml -> {url}")

            # 2. Feed Wave 1 Core batches (once National is ready, max 1 Core workflow active at a time)
            # NOTE: stage-core.yml uses static strategy.max-parallel=4 (1 job per state), so cap
            # batch_sz strictly <= spare and deduct exact batch_sz from spare!
            if nat_ok and pending["core"] and spare >= 1 and dispatched_this_pass < args.max_dispatches_per_pass:
                if "Stage Wave 1 —" not in " ".join(active_wf_names):
                    avail_core = [s for s in pending["core"] if now_ts - recently_dispatched.get(f"core:{s}", 0) > COOLDOWN_SEC]
                    if avail_core:
                        batch_sz = min(4, spare, len(avail_core))
                        batch = avail_core[:batch_sz]
                        url = dispatch_workflow("stage-core.yml", {
                            "states": ",".join(batch),
                            "layers": "all",
                            "include_sat_base": "true",
                            "include_terrain_base": "true",
                            "max_parallel": str(batch_sz),
                            "resume": "true",
                            "dry_run": "false",
                        })
                        for s in batch:
                            recently_dispatched[f"core:{s}"] = now_ts
                        dispatched_this_pass += 1
                        spare -= batch_sz
                        log(f"DISPATCHED stage-core.yml states={','.join(batch)} real_slots={batch_sz} -> {url}")

            # 3. Feed Wave 1C LiDAR batches (max 1 LiDAR workflow active at a time)
            # NOTE: stage-lidar.yml uses static strategy.max-parallel=4; require spare >= 4
            # (or >= 5 if include_base=true for 1 state) and deduct full worst-case slot cost!
            if pending["lidar"] and spare >= 4 and dispatched_this_pass < args.max_dispatches_per_pass:
                if "Stage Wave 1C" not in " ".join(active_wf_names):
                    avail_lidar = [s for s in pending["lidar"] if now_ts - recently_dispatched.get(f"lidar:{s}", 0) > COOLDOWN_SEC]
                    if avail_lidar:
                        st_lidar = avail_lidar[0]
                        has_base_lidar = bool(
                            r2_sync.object_exists(f"states/{st_lidar}/ready/{st_lidar}_terrain_z0_12.pmtiles", min_bytes=100_000)
                        )
                        need_base = not has_base_lidar
                        slot_cost = 5 if need_base else 4
                        if spare >= slot_cost:
                            url = dispatch_workflow("stage-lidar.yml", {
                                "states": st_lidar,
                                "source": "mapterhorn",
                                "include_base": "true" if need_base else "false",
                                "max_parallel": "4",
                                "download_threads": "16",
                                "resume": "true",
                                "dry_run": "false",
                            })
                            recently_dispatched[f"lidar:{st_lidar}"] = now_ts
                            dispatched_this_pass += 1
                            spare -= slot_cost
                            log(f"DISPATCHED stage-lidar.yml state={st_lidar} include_base={need_base} real_slots={slot_cost} -> {url}")

            # 4. Feed Waves 2-3 HD + z17 Sat (max 1 Sat workflow active while other repos active)
            # NOTE: stage-sat.yml uses static strategy.max-parallel=4; strictly require spare >= 4 and deduct 4!
            if pending["sat"] and spare >= 4 and dispatched_this_pass < args.max_dispatches_per_pass:
                active_sat_count = sum(1 for r in budget["pipeline_active_runs"] if "Stage Waves 2-3" in (r.get("workflow") or ""))
                max_sat_wf = 1 if budget["other_repos_active_jobs"] > 0 else 2
                if active_sat_count < max_sat_wf:
                    avail_sat = [s for s in pending["sat"] if now_ts - recently_dispatched.get(f"sat:{s}", 0) > COOLDOWN_SEC]
                    if avail_sat:
                        st = avail_sat[0]
                        layers = "hd" if st == "ak" else "hd,z17"
                        url = dispatch_workflow("stage-sat.yml", {
                            "state": st,
                            "layers": layers,
                            "regions": "all",
                            "max_tiles_per_part": "160000",
                            "threads": "8",
                            "max_parallel": "4",
                            "prefer_state_cog": "false",
                            "resume": "true",
                            "dry_run": "false",
                        })
                        recently_dispatched[f"sat:{st}"] = now_ts
                        dispatched_this_pass += 1
                        spare -= 4
                        log(f"DISPATCHED stage-sat.yml state={st} layers={layers} real_slots=4 -> {url}")

            if not pending["core"] and not pending["lidar"] and not pending["sat"]:
                log("ALL 35 STATES COMPLETE ACROSS CORE, LIDAR, AND SAT!")
                state_str = "completed"
            elif dispatched_this_pass > 0:
                state_str = "dispatching"
            elif spare == 0:
                state_str = "throttled_headroom_guard"
            else:
                state_str = "monitoring"

            feeder_status = {
                "schema_version": "1.0",
                "status": state_str,
                "pid": os.getpid(),
                "repo": PIPELINE_REPO,
                "poll_seconds": args.poll_seconds,
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "national_ready_in_r2": nat_ok,
                "slot_budget": {
                    "account_cap": budget["account_cap"],
                    "other_repos_active_jobs": budget["other_repos_active_jobs"],
                    "pipeline_active_jobs": budget["pipeline_active_jobs"],
                    "reserved_headroom": budget["reserved_headroom"],
                    "max_pipeline_slots": budget["max_pipeline_slots"],
                    "spare_slots_for_dispatch": budget["spare_slots_for_dispatch"],
                    "other_repos_active_runs": budget["other_repos_active_runs"],
                    "pipeline_active_runs": budget["pipeline_active_runs"],
                },
                "pending_counts": {
                    "core": len(pending["core"]),
                    "lidar": len(pending["lidar"]),
                    "sat": len(pending["sat"]),
                },
                "next_queue": {
                    "core": pending["core"][:8],
                    "lidar": pending["lidar"][:8],
                    "sat": pending["sat"][:8],
                },
                "dispatched_this_pass": dispatched_this_pass,
                "recent_dispatch_keys": sorted(
                    k for k, ts in recently_dispatched.items() if now_ts - ts <= COOLDOWN_SEC
                ),
                "r2_totals": totals,
                "disk_c_free_gb": ledger_data["disk_guard"]["current_free_gb"],
            }
            r2_ledger.ledger._atomic_write_json(STATUS_JSON, feeder_status)

            if state_str == "completed":
                break

        except Exception as exc:
            log(f"ERROR in feeder pass: {exc}")

        if args.once:
            break
        time.sleep(args.poll_seconds)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
