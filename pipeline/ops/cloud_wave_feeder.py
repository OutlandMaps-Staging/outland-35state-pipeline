#!/usr/bin/env python3
"""Slot-Aware Continuous Cloud Wave Feeder (Dedicated Org 20-Runner Pool & Shared-Pool Safe).

Supports two cleanly isolated operating modes based on `--repo <OWNER>/outland-35state-pipeline`:
1. **Dedicated Org Mode (`OWNER != Owlshour`, e.g. `OutlandMaps-Staging/outland-35state-pipeline`):**
   - Uses the dedicated GitHub Organization's completely separate 20-runner pool (`--target-runners 16` default,
     preserving 4 free org slots -> lights up 8-16 active cloud runners simultaneously across Core + LiDAR + Sat!).
   - Does NOT subtract `Owlshour/outland-z17-builder` jobs from the dedicated org pool, while STILL polling
     `Owlshour/outland-z17-builder` read-only for external isolation telemetry (`queued=0`) AND monitoring any
     in-flight legacy drain runs on `Owlshour/outland-35state-pipeline` so zero duplicate shards are dispatched!
2. **Legacy Shared Mode (`OWNER == Owlshour`):**
   - Subtracts all active/queued jobs across `Owlshour/*` repos from the shared 20-slot pool with strict headroom.

Slot accounting ALWAYS reads the actual static `strategy.max-parallel` integers directly from
`.github/workflows/stage-{core,lidar,sat}.yml` so the feeder can NEVER overshoot target runners!
"""
from __future__ import annotations

import argparse
import json
import os
import re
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

LEGACY_PERSONAL_OWNER = "owlshour"
LEGACY_DRAIN_REPO = "Owlshour/outland-35state-pipeline"
DEFAULT_PIPELINE_REPO = "OutlandMaps-Staging/outland-35state-pipeline"
OWLSHOUR_PROD_REPOS = [
    "Owlshour/outland-z17-builder",
    "Owlshour/MontanaFree",
    "Owlshour/OutlandMaps-CrossPlatform",
]
ACCOUNT_SLOT_CAP = 20

# Priority wave ordering: fast Northeast & Mid-Atlantic -> high-value hunting states -> remaining 35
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


def read_workflow_static_max_parallel(root: Path = ROOT) -> dict[str, int]:
    """Read exact static `max-parallel: N` integers from `.github/workflows/stage-*.yml`."""
    defaults = {"core": 8, "lidar": 8, "sat": 8}
    mapping = {
        "core": root / ".github" / "workflows" / "stage-core.yml",
        "lidar": root / ".github" / "workflows" / "stage-lidar.yml",
        "sat": root / ".github" / "workflows" / "stage-sat.yml",
    }
    out: dict[str, int] = {}
    for key, path in mapping.items():
        val = defaults[key]
        if path.exists():
            txt = path.read_text(encoding="utf-8", errors="ignore")
            nums = [int(m) for m in re.findall(r"max-parallel:\s*(\d+)", txt)]
            if nums:
                val = max(nums)
        out[key] = max(1, min(val, ACCOUNT_SLOT_CAP))
    return out


def count_repo_active_jobs(repo: str) -> tuple[int, int, list[dict[str, Any]]]:
    """Return (in_progress_plus_queued_jobs, queued_only_jobs, active_run_summaries) for a repo.

    Queries BOTH unfiltered recent runs (filtering non-completed in Python to avoid GitHub's
    eventual-consistency lag on `--status queued`) AND `--status in_progress` (to catch long-running
    5h jobs beyond the most recent 30 runs).
    """
    seen_ids: set[int] = set()
    active_runs: list[dict[str, Any]] = []
    queries = [
        ["run", "list", "-R", repo, "--limit", "30",
         "--json", "databaseId,workflowName,status,conclusion,createdAt,url"],
        ["run", "list", "-R", repo, "--status", "in_progress", "--limit", "30",
         "--json", "databaseId,workflowName,status,conclusion,createdAt,url"],
    ]
    for q in queries:
        runs = _gh_json(q)
        for r in runs:
            if r.get("status") == "completed":
                continue
            rid = int(r["databaseId"])
            if rid not in seen_ids:
                seen_ids.add(rid)
                active_runs.append(r)

    total_jobs = 0
    queued_jobs = 0
    summaries = []
    for r in active_runs:
        rid = str(r["databaseId"])
        job_names: list[str] = []
        try:
            detail = _gh_json(["run", "view", rid, "-R", repo, "--json", "jobs"])
            jobs = detail.get("jobs", [])
            live_j = 0
            q_j = 0
            for j in jobs:
                jst = j.get("status")
                if jst in ("in_progress", "queued", "waiting", "pending"):
                    live_j += 1
                    job_names.append(str(j.get("name", "")))
                if jst in ("queued", "waiting", "pending"):
                    q_j += 1
            if live_j == 0:
                live_j = 1
                if r.get("status") == "queued":
                    q_j = 1
        except Exception:
            live_j = 1
            q_j = 1 if r.get("status") == "queued" else 0
        total_jobs += live_j
        queued_jobs += q_j
        summaries.append({
            "repo": repo,
            "run_id": r["databaseId"],
            "workflow": r.get("workflowName"),
            "status": r.get("status"),
            "live_jobs": live_j,
            "queued_jobs": q_j,
            "job_names": job_names,
            "url": r.get("url"),
        })
    return total_jobs, queued_jobs, summaries


def extract_in_flight_states(run_summaries: list[dict[str, Any]]) -> dict[str, set[str]]:
    """Parse active job names (e.g. 'stage-core (nd)', 'stage-sat-part (r1, ...)') to avoid duplicate dispatch."""
    inflight: dict[str, set[str]] = {"core": set(), "lidar": set(), "sat": set()}
    for r in run_summaries:
        wf = str(r.get("workflow") or "")
        for jn in r.get("job_names") or []:
            m_core = re.search(r"stage-core\s*\(([a-z]{2})\)", jn)
            if m_core:
                inflight["core"].add(m_core.group(1))
            m_lidar = re.search(r"stage-lidar(?:-base)?\s*\(([a-z]{2})\b", jn)
            if m_lidar:
                inflight["lidar"].add(m_lidar.group(1))
            # For stage-sat, inspect state from job name or fallback via display/workflow
            m_sat = re.search(r"stage-sat(?:-part)?\s*\(([a-z]{2})\b", jn)
            if m_sat:
                inflight["sat"].add(m_sat.group(1))
        if "Waves 2-3" in wf and r.get("repo") == LEGACY_DRAIN_REPO and r.get("run_id") == 46905691727:
            inflight["sat"].add("ri")
    return inflight


def probe_slot_budget(pipeline_repo: str, target_runners: int) -> dict[str, Any]:
    """Compute exact pool capacity scoped strictly to `pipeline_repo`'s owner + external Owlshour audit."""
    target_owner = pipeline_repo.split("/", 1)[0]
    dedicated_org = target_owner.strip().lower() != LEGACY_PERSONAL_OWNER

    # Always inspect Owlshour/* prod repos read-only for isolation telemetry
    owlshour_prod_jobs = 0
    owlshour_prod_queued = 0
    owlshour_prod_runs: list[dict[str, Any]] = []
    for repo in OWLSHOUR_PROD_REPOS:
        try:
            cnt, qcnt, sums = count_repo_active_jobs(repo)
            owlshour_prod_jobs += cnt
            owlshour_prod_queued += qcnt
            owlshour_prod_runs.extend(sums)
        except Exception as exc:
            log(f"WARN: external isolation probe error on {repo}: {exc}")
            if not dedicated_org:
                owlshour_prod_jobs += 4  # fail-safe only in shared mode

    # Monitor any in-flight drain runs on legacy Owlshour/outland-35state-pipeline when running on a dedicated org
    legacy_drain_jobs = 0
    legacy_drain_runs: list[dict[str, Any]] = []
    if dedicated_org:
        try:
            legacy_drain_jobs, _, legacy_drain_runs = count_repo_active_jobs(LEGACY_DRAIN_REPO)
        except Exception as exc:
            log(f"WARN: legacy drain probe error on {LEGACY_DRAIN_REPO}: {exc}")

    # Query target pipeline repo's own active jobs (fail-closed if repo doesn't exist / unreachable)
    pipe_jobs = 0
    pipe_queued = 0
    pipe_runs: list[dict[str, Any]] = []
    target_repo_reachable = True
    try:
        pipe_jobs, pipe_queued, pipe_runs = count_repo_active_jobs(pipeline_repo)
    except Exception as exc:
        log(f"WARN: target repo probe error on {pipeline_repo}: {exc}")
        target_repo_reachable = False

    clamped_target = max(1, min(int(target_runners), ACCOUNT_SLOT_CAP - 2))

    if dedicated_org:
        # Dedicated 20-runner org pool: ONLY same-owner (org) jobs consume slots!
        same_owner_other_jobs = 0
        reserved_headroom = max(2, ACCOUNT_SLOT_CAP - clamped_target)
        max_total_pipeline = min(clamped_target, ACCOUNT_SLOT_CAP - reserved_headroom)
    else:
        # Shared Owlshour 20-runner pool: subtract Owlshour prod repos + preserve strict headroom
        same_owner_other_jobs = owlshour_prod_jobs
        reserved_headroom = 2 if same_owner_other_jobs >= 12 else 4
        max_total_pipeline = max(0, ACCOUNT_SLOT_CAP - same_owner_other_jobs - reserved_headroom)
        max_total_pipeline = min(max_total_pipeline, min(clamped_target, 8 if same_owner_other_jobs > 0 else 16))

    spare_for_dispatch = max(0, max_total_pipeline - pipe_jobs) if target_repo_reachable else 0

    return {
        "target_repo": pipeline_repo,
        "target_owner": target_owner,
        "target_repo_reachable": target_repo_reachable,
        "dedicated_org_pool": dedicated_org,
        "account_cap": ACCOUNT_SLOT_CAP,
        "target_runners": clamped_target,
        "other_repos_active_jobs": same_owner_other_jobs,
        "other_repos_active_runs": [] if dedicated_org else owlshour_prod_runs,
        "pipeline_active_jobs": pipe_jobs,
        "pipeline_queued_jobs": pipe_queued,
        "pipeline_active_runs": pipe_runs,
        "reserved_headroom": reserved_headroom,
        "max_pipeline_slots": max_total_pipeline,
        "spare_slots_for_dispatch": spare_for_dispatch,
        "external_owlshour_isolation": {
            "active_jobs": owlshour_prod_jobs,
            "queued_jobs": owlshour_prod_queued,
            "active_runs": owlshour_prod_runs,
            "isolated_pool": dedicated_org,
        },
        "legacy_drain": {
            "repo": LEGACY_DRAIN_REPO,
            "active_jobs": legacy_drain_jobs,
            "active_runs": legacy_drain_runs,
        },
    }


def dispatch_workflow(pipeline_repo: str, workflow: str, inputs: dict[str, str]) -> str:
    cmd = ["gh", "workflow", "run", workflow, "-R", pipeline_repo]
    for k, v in inputs.items():
        cmd.extend(["-f", f"{k}={v}"])
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"dispatch {workflow} on {pipeline_repo} failed: {proc.stderr.strip()}")
    return (proc.stdout or "").strip()


def national_ready_in_r2() -> bool:
    """Confirm Wave 0 national bundle + precompiled tools archive are in R2."""
    has_padus = bool(r2_sync.object_exists("national/padus/padus_4_1_fee.parquet", min_bytes=100_000_000))
    has_manifest = bool(r2_sync.object_exists("national/national_manifest.json", min_bytes=100))
    return has_padus and has_manifest


def estimate_lidar_slots(state_code: str, wf_lidar_mp: int) -> tuple[bool, int]:
    """Return (need_base, worst_case_concurrent_slots) for dispatching 1 state to stage-lidar.yml."""
    has_base = bool(
        r2_sync.object_exists(f"states/{state_code}/ready/{state_code}_terrain_z0_12.pmtiles", min_bytes=100_000)
    )
    need_base = not has_base
    try:
        from pipeline.lidar.engine import plan_state_lidar

        plan = plan_state_lidar(
            state_code=state_code,
            registry_path=ROOT / "catalog" / "registry_35states.json",
            lidar_catalog_path=ROOT / "catalog" / "sat_lidar_sources.json",
            source="mapterhorn",
        )
        block_count = max(1, len(plan.get("blocks") or plan.get("hdBlocks") or []))
    except Exception:
        block_count = wf_lidar_mp
    hd_slots = min(wf_lidar_mp, block_count)
    return need_base, hd_slots + (1 if need_base else 0)


def estimate_sat_slots(state_code: str, layers: str, wf_sat_mp: int) -> int:
    """Return exact worst-case concurrent slots for dispatching 1 state to stage-sat.yml."""
    try:
        from pipeline.sat import plan_state_sat

        plan = plan_state_sat(
            state_code=state_code,
            registry_path=ROOT / "catalog" / "registry_35states.json",
            sat_catalog_path=ROOT / "catalog" / "sat_lidar_sources.json",
            layers=layers,
            max_tiles_per_part=160000,
        )
        parts = [s for s in (plan.get("shards") or []) if not s.get("skipped_policy")]
        part_count = max(1, len(parts))
    except Exception:
        part_count = wf_sat_mp
    return min(wf_sat_mp, part_count)


def get_pending_states_from_r2(ledger_data: dict[str, Any]) -> dict[str, list[str]]:
    states_map = ledger_data.get("states", {})
    pending_core: list[str] = []
    pending_lidar: list[str] = []
    pending_sat: list[str] = []

    for st in WAVE_ORDER_35:
        info = states_map.get(st, {})
        core_arts = info.get("core", {}).get("artifacts", [])
        ready_names = {a.rsplit("/", 1)[-1] for a in core_arts if "/ready/" in a}
        has_core_base = (
            f"{st}_basemap.pmtiles" in ready_names
            and f"{st}_public_hunt.pmtiles" in ready_names
            and f"{st}_search.db" in ready_names
        )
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
    parser.add_argument("--repo", default=DEFAULT_PIPELINE_REPO, help=f"Target GitHub repo (default: {DEFAULT_PIPELINE_REPO})")
    parser.add_argument("--target-runners", type=int, default=16, help="Max concurrent 35-state runners (default 16 on dedicated org; clamped <= 18)")
    parser.add_argument("--poll-seconds", type=int, default=60, help="Seconds between slot & progress checks")
    parser.add_argument("--once", action="store_true", help="Run a single evaluation/dispatch pass and exit")
    parser.add_argument("--drain-only", action="store_true", help="Refresh telemetry & monitor drain runs without dispatching new workflows")
    parser.add_argument("--max-dispatches-per-pass", type=int, default=3, help="Max workflow dispatches per polling pass (default 3)")
    args = parser.parse_args()

    pipeline_repo = args.repo.strip()
    wf_mp = read_workflow_static_max_parallel(ROOT)

    PID_FILE.parent.mkdir(parents=True, exist_ok=True)
    PID_FILE.write_text(str(os.getpid()), encoding="utf-8")
    log(
        f"CLOUD WAVE FEEDER START pid={os.getpid()} | repo={pipeline_repo} | "
        f"target_runners={args.target_runners} | wf_max_parallel={wf_mp} | "
        f"drain_only={args.drain_only} | poll={args.poll_seconds}s"
    )

    recently_dispatched: dict[str, float] = {}
    COOLDOWN_SEC = 1800

    while True:
        try:
            wf_mp = read_workflow_static_max_parallel(ROOT)
            budget = probe_slot_budget(pipeline_repo, args.target_runners)
            all_35_runs = list(budget["pipeline_active_runs"]) + list(budget["legacy_drain"]["active_runs"])
            inflight = extract_in_flight_states(all_35_runs)

            active_summary = [
                {
                    "venue": "github_actions",
                    "repo": r["repo"],
                    "run_id": r["run_id"],
                    "workflow": r["workflow"],
                    "status": r["status"],
                    "live_jobs": r["live_jobs"],
                    "url": r["url"],
                    "legacy_drain": r["repo"] != pipeline_repo,
                }
                for r in all_35_runs
            ]
            ledger_data = r2_ledger.sync_from_r2(active_jobs=active_summary)
            ledger_data["cloud_slot_guard"] = {
                "checked_at": datetime.now(timezone.utc).isoformat(),
                "repo": pipeline_repo,
                "owner": budget["target_owner"],
                "dedicated_org_pool": budget["dedicated_org_pool"],
                "account_slot_cap": budget["account_cap"],
                "target_runners": budget["target_runners"],
                "other_owlshour_repos_active_jobs": budget["external_owlshour_isolation"]["active_jobs"],
                "other_owlshour_repos_queued_jobs": budget["external_owlshour_isolation"]["queued_jobs"],
                "other_same_owner_active_jobs": budget["other_repos_active_jobs"],
                "pipeline_35state_active_jobs": budget["pipeline_active_jobs"],
                "legacy_drain_active_jobs": budget["legacy_drain"]["active_jobs"],
                "reserved_headroom": budget["reserved_headroom"],
                "max_pipeline_slots": budget["max_pipeline_slots"],
                "spare_slots_for_dispatch": budget["spare_slots_for_dispatch"],
                "feeder_pid": os.getpid(),
            }
            r2_ledger.ledger._atomic_write_json(r2_ledger.ledger.LEDGER_PATH, ledger_data)

            pending = get_pending_states_from_r2(ledger_data)
            totals = ledger_data["totals"]
            pool_tag = f"ORG({budget['target_owner']})" if budget["dedicated_org_pool"] else "SHARED(Owlshour)"
            log(
                f"STATUS [{pool_tag}]: R2={totals.get('r2_total_objects_all_prefixes', 0)} objs "
                f"({totals.get('r2_total_mib_all_prefixes', 0)} MiB) | "
                f"pipe={budget['pipeline_active_jobs']}/{budget['max_pipeline_slots']} spare={budget['spare_slots_for_dispatch']} | "
                f"owlshour_15st={budget['external_owlshour_isolation']['active_jobs']}(q={budget['external_owlshour_isolation']['queued_jobs']}) | "
                f"legacy_drain={budget['legacy_drain']['active_jobs']} | "
                f"pending: core={len(pending['core'])} lidar={len(pending['lidar'])} sat={len(pending['sat'])}"
            )

            spare = budget["spare_slots_for_dispatch"]
            active_wf_names = {r.get("workflow", "") for r in budget["pipeline_active_runs"]}
            now_ts = time.time()
            dispatched_this_pass = 0
            nat_ok = national_ready_in_r2()

            if not args.drain_only:
                # 1. Ensure Wave 0 National is complete before feeding Wave 1 Core
                if not nat_ok:
                    if "Stage Wave 0" not in " ".join(active_wf_names) and spare >= 1:
                        if now_ts - recently_dispatched.get("national", 0) > COOLDOWN_SEC:
                            url = dispatch_workflow(pipeline_repo, "stage-national.yml", {
                                "rebuild_tool_cache": "true",
                                "resume": "true",
                                "dry_run": "false",
                            })
                            recently_dispatched["national"] = now_ts
                            dispatched_this_pass += 1
                            spare -= 1
                            log(f"DISPATCHED stage-national.yml -> {url}")

                # 2. Feed Wave 1 Core batches (static max-parallel = wf_mp['core'], 1 job per state)
                # Strictly caps batch_sz <= min(wf_mp['core'], spare) so actual runners NEVER exceed spare!
                if nat_ok and pending["core"] and spare >= 1 and dispatched_this_pass < args.max_dispatches_per_pass:
                    if "Stage Wave 1 —" not in " ".join(active_wf_names):
                        avail_core = [
                            s for s in pending["core"]
                            if s not in inflight["core"] and (now_ts - recently_dispatched.get(f"core:{s}", 0) > COOLDOWN_SEC)
                        ]
                        if avail_core:
                            # When dedicated org has >=12 spare slots and LiDAR+Sat also want slots,
                            # cap Core batch at 6 so Core + LiDAR + Sat all run concurrently!
                            core_cap = wf_mp["core"]
                            if budget["dedicated_org_pool"] and spare >= 12 and pending["lidar"] and pending["sat"]:
                                core_cap = min(core_cap, 6)
                            batch_sz = min(core_cap, spare, len(avail_core))
                            batch = avail_core[:batch_sz]
                            url = dispatch_workflow(pipeline_repo, "stage-core.yml", {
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

                # 3. Feed Wave 1C LiDAR (exact worst-case slot cost <= wf_mp['lidar'] + base <= spare)
                if pending["lidar"] and spare >= 1 and dispatched_this_pass < args.max_dispatches_per_pass:
                    active_lidar_wf = sum(1 for r in budget["pipeline_active_runs"] if "Stage Wave 1C" in (r.get("workflow") or ""))
                    max_lidar_wf = 2 if budget["dedicated_org_pool"] else 1
                    if active_lidar_wf < max_lidar_wf:
                        avail_lidar = [
                            s for s in pending["lidar"]
                            if s not in inflight["lidar"] and (now_ts - recently_dispatched.get(f"lidar:{s}", 0) > COOLDOWN_SEC)
                        ]
                        if avail_lidar:
                            st_lidar = avail_lidar[0]
                            need_base, slot_cost = estimate_lidar_slots(st_lidar, wf_mp["lidar"])
                            if spare >= slot_cost:
                                url = dispatch_workflow(pipeline_repo, "stage-lidar.yml", {
                                    "states": st_lidar,
                                    "source": "mapterhorn",
                                    "include_base": "true" if need_base else "false",
                                    "max_parallel": str(wf_mp["lidar"]),
                                    "download_threads": "16",
                                    "resume": "true",
                                    "dry_run": "false",
                                })
                                recently_dispatched[f"lidar:{st_lidar}"] = now_ts
                                dispatched_this_pass += 1
                                spare -= slot_cost
                                log(f"DISPATCHED stage-lidar.yml state={st_lidar} include_base={need_base} real_slots={slot_cost} -> {url}")

                # 4. Feed Waves 2-3 HD + z17 Sat (exact part-bounded slot cost <= wf_mp['sat'] <= spare)
                if pending["sat"] and spare >= 1 and dispatched_this_pass < args.max_dispatches_per_pass:
                    active_sat_count = sum(1 for r in budget["pipeline_active_runs"] if "Stage Waves 2-3" in (r.get("workflow") or ""))
                    max_sat_wf = 2 if budget["dedicated_org_pool"] else (1 if budget["other_repos_active_jobs"] > 0 else 2)
                    if active_sat_count < max_sat_wf:
                        avail_sat = [
                            s for s in pending["sat"]
                            if s not in inflight["sat"] and (now_ts - recently_dispatched.get(f"sat:{s}", 0) > COOLDOWN_SEC)
                        ]
                        if avail_sat:
                            st_sat = avail_sat[0]
                            layers = "hd" if st_sat == "ak" else "hd,z17"
                            sat_slots = estimate_sat_slots(st_sat, layers, wf_mp["sat"])
                            if spare >= sat_slots:
                                url = dispatch_workflow(pipeline_repo, "stage-sat.yml", {
                                    "state": st_sat,
                                    "layers": layers,
                                    "regions": "all",
                                    "max_tiles_per_part": "160000",
                                    "threads": "8",
                                    "max_parallel": str(wf_mp["sat"]),
                                    "prefer_state_cog": "false",
                                    "resume": "true",
                                    "dry_run": "false",
                                })
                                recently_dispatched[f"sat:{st_sat}"] = now_ts
                                dispatched_this_pass += 1
                                spare -= sat_slots
                                log(f"DISPATCHED stage-sat.yml state={st_sat} layers={layers} real_slots={sat_slots} -> {url}")

            if not pending["core"] and not pending["lidar"] and not pending["sat"]:
                log("ALL 35 STATES COMPLETE ACROSS CORE, LIDAR, AND SAT!")
                state_str = "completed"
            elif args.drain_only:
                state_str = "awaiting_org_cutover_drain_only"
            elif dispatched_this_pass > 0:
                state_str = "dispatching"
            elif spare == 0:
                state_str = "at_target_capacity" if budget["dedicated_org_pool"] else "throttled_headroom_guard"
            else:
                state_str = "monitoring"

            feeder_status = {
                "schema_version": "1.1",
                "status": state_str,
                "pid": os.getpid(),
                "repo": pipeline_repo,
                "owner": budget["target_owner"],
                "dedicated_org_pool": budget["dedicated_org_pool"],
                "workflow_max_parallel": wf_mp,
                "poll_seconds": args.poll_seconds,
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "national_ready_in_r2": nat_ok,
                "slot_budget": {
                    "account_cap": budget["account_cap"],
                    "target_runners": budget["target_runners"],
                    "other_repos_active_jobs": budget["other_repos_active_jobs"],
                    "pipeline_active_jobs": budget["pipeline_active_jobs"],
                    "pipeline_queued_jobs": budget["pipeline_queued_jobs"],
                    "reserved_headroom": budget["reserved_headroom"],
                    "max_pipeline_slots": budget["max_pipeline_slots"],
                    "spare_slots_for_dispatch": budget["spare_slots_for_dispatch"],
                    "other_repos_active_runs": budget["other_repos_active_runs"],
                    "pipeline_active_runs": budget["pipeline_active_runs"],
                },
                "external_owlshour_isolation": budget["external_owlshour_isolation"],
                "legacy_drain": budget["legacy_drain"],
                "inflight_states": {k: sorted(v) for k, v in inflight.items()},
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
