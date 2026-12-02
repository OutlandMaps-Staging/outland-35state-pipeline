"""Master 35-State Job Orchestrator for Outland Maps' High-Speed Staging Pipeline.

Implements the locked `eng-sync` contract (`docs/ARCHITECTURE.md` §4.2 & §5.4):
- Reads `catalog/registry_35states.json`, `catalog/national_sources.json`,
  `catalog/sat_lidar_sources.json`, and `runs/state_progress.json`.
- Dispatches prioritized parallel waves across all 35 target states for:
  - Wave 0: National Bulk Bundle (`national`)
  - Wave 1: State Core (`core`) + LiDAR / 3DEP Terrain (`lidar`)
  - Wave 2: HD Satellite z14-16 / AK z14-15 (`hd`)
  - Wave 3: Ultra-HD Satellite z17 (`z17`, honoring AK `skipped_policy`)
- Supports `--mode local|github-actions|hybrid`, concurrency limits, automatic
  GitHub Free 20-slot guard (respecting active `outland-z17-builder` runs),
  exponential backoff retries, graceful resume & SIGINT/SIGTERM handling,
  strict local disk free-space enforcement (>= 15.0 GiB hard floor), and
  real-time MB/s + ETA reporting persisted atomically to `runs/state_progress.json`.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import datetime
import json
import os
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Callable

from pipeline.orchestrator.safety import (
    MIN_FREE_DISK_GIB,
    STAGING_BUCKET,
    TARGET_35_STATES,
    DiskSpaceGuardError,
    StagingIsolationError,
    check_disk_space,
    get_free_disk_bytes,
    redact_secrets,
    validate_state_code,
)
from pipeline.orchestrator import r2_sync

ROOT_DIR = Path(__file__).resolve().parents[2]
DEFAULT_REGISTRY_PATH = ROOT_DIR / "catalog" / "registry_35states.json"
DEFAULT_NATIONAL_CATALOG = ROOT_DIR / "catalog" / "national_sources.json"
DEFAULT_SAT_LIDAR_CATALOG = ROOT_DIR / "catalog" / "sat_lidar_sources.json"
DEFAULT_LEDGER_PATH = ROOT_DIR / "runs" / "state_progress.json"
DEFAULT_WORK_DIR = ROOT_DIR / "runs" / "scratch" / "orch_work"
DEFAULT_OUT_DIR = ROOT_DIR / "runs" / "scratch" / "orch_out"

DEFAULT_GH_PIPELINE_REPO = "Owlshour/outland-35state-pipeline"
ACTIVE_15STATE_GH_REPO = "Owlshour/outland-z17-builder"
GH_FREE_MAX_SLOTS = 20
GH_RESERVED_HEADROOM_SLOTS = 1

# Priority orderings across the exact 35 expansion states:
# 1. hunting-first: Top-12 Western/Hunting states (docs/ARCHITECTURE.md §4.2) -> bulk-fast -> remaining
PRIORITY_HUNTING_FIRST: tuple[str, ...] = (
    # Tier 1: Top-12 Western/Hunting high-value states
    "tx", "ca", "or", "wa", "mn", "mi", "pa", "ny", "nc", "ga", "mo", "ks",
    # Tier 2: Fast-win small / 100%-bulk states
    "ri", "de", "vt", "nh", "ct", "md", "nj", "ar", "me",
    # Tier 3: Remaining 14 states
    "nd", "ne", "wv", "ma", "ms", "ok", "la", "al", "sc", "ky", "tn", "il", "hi", "ak",
)

# 2. fast-first: Smallest / cleanest states first so verified artifacts land rapidly
PRIORITY_FAST_FIRST: tuple[str, ...] = (
    "ri", "de", "vt", "nh", "hi", "ct", "me", "nd", "ne", "wv",
    "nj", "md", "ar", "ma", "ms", "wa", "mn", "pa", "nc", "ny",
    "ks", "ok", "mo", "la", "al", "sc", "ga", "ky", "tn", "il",
    "mi", "or", "ca", "tx", "ak",
)

assert frozenset(PRIORITY_HUNTING_FIRST) == TARGET_35_STATES
assert frozenset(PRIORITY_FAST_FIRST) == TARGET_35_STATES

WAVE_LAYER_MAP: dict[int, tuple[str, ...]] = {
    0: ("national",),
    1: ("core", "lidar"),
    2: ("hd",),
    3: ("z17",),
}

VALID_LAYERS: frozenset[str] = frozenset({"national", "core", "lidar", "hd", "z17"})

# Calibrated mid-point estimated staged GiB per task (docs/ARCHITECTURE.md §4.1)
EST_LAYER_GIB: dict[str, float] = {
    "national": 7.6,
    "core": 2.75,
    "lidar": 5.45,
    "hd": 10.3,
    "z17": 23.7,
}

# Workflow filenames for GitHub Actions cloud fan-out
LAYER_WORKFLOW_MAP: dict[str, str] = {
    "national": "stage-national.yml",
    "core": "stage-core.yml",
    "lidar": "stage-lidar.yml",
    "hd": "stage-sat.yml",
    "z17": "stage-sat.yml",
}


def utc_now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def format_duration(seconds: float | None) -> str:
    if seconds is None or seconds < 0 or seconds == float("inf"):
        return "unknown"
    total = int(round(seconds))
    h, rem = divmod(total, 3600)
    m, s = divmod(rem, 60)
    if h > 0:
        return f"{h:d}h{m:02d}m{s:02d}s"
    if m > 0:
        return f"{m:d}m{s:02d}s"
    return f"{s:d}s"


@dataclasses.dataclass(frozen=True)
class OrchestratorTask:
    task_id: str
    wave: int
    layer: str  # national | core | lidar | hd | z17
    state: str  # "national" or 2-letter target state
    region: str | None = None
    estimated_bytes: int = 0
    policy_skip_reason: str | None = None

    @property
    def ledger_track(self) -> str:
        if self.layer in ("hd", "z17"):
            return "sat"
        return self.layer

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass
class TaskOutcome:
    task_id: str
    state: str
    layer: str
    status: str  # completed | skipped_existing | skipped_policy | failed | dispatched_gha | dry_run
    elapsed_sec: float = 0.0
    bytes_staged: int = 0
    objects_staged: int = 0
    throughput_mb_s: float = 0.0
    attempts: int = 1
    venue: str = "local"
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


# ---------------------------------------------------------------------------
# Atomic Progress Ledger Adapter (100% compatible with pipeline/ops/progress_ledger.py)
# ---------------------------------------------------------------------------

class ProgressLedgerStore:
    """Thread-safe atomic reader/writer for `runs/state_progress.json`."""

    def __init__(self, path: Path = DEFAULT_LEDGER_PATH, min_free_gb: float = MIN_FREE_DISK_GIB) -> None:
        self.path = Path(path)
        self.min_free_gb = float(min_free_gb)
        self._lock = threading.Lock()

    def _current_free_gb(self) -> float:
        drive = "C:\\" if os.name == "nt" else "/"
        return round(get_free_disk_bytes(drive) / (1024 ** 3), 2)

    def _atomic_write(self, data: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(dir=str(self.path.parent), prefix=".tmp_orch_ledger_", suffix=".json")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(data, fh, indent=2, ensure_ascii=False)
                fh.write("\n")
            os.replace(tmp_name, self.path)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise

    def _init_data(self) -> dict[str, Any]:
        now = utc_now_iso()
        free_gb = self._current_free_gb()
        return {
            "schema_version": "1.0",
            "created_at": now,
            "updated_at": now,
            "staging_target": f"r2://{STAGING_BUCKET}/",
            "disk_guard": {
                "drive": "C:" if os.name == "nt" else "/",
                "min_free_gb": self.min_free_gb,
                "current_free_gb": free_gb,
                "healthy": free_gb >= self.min_free_gb,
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
                for st in sorted(TARGET_35_STATES)
            },
        }

    def load(self) -> dict[str, Any]:
        with self._lock:
            if not self.path.exists():
                data = self._init_data()
                self._atomic_write(data)
                return data
            return json.loads(self.path.read_text(encoding="utf-8"))

    def _recompute(self, data: dict[str, Any]) -> None:
        free_gb = self._current_free_gb()
        dg = data.setdefault("disk_guard", {})
        dg["drive"] = "C:" if os.name == "nt" else "/"
        dg["min_free_gb"] = self.min_free_gb
        dg["current_free_gb"] = free_gb
        dg["healthy"] = free_gb >= self.min_free_gb
        data["staging_target"] = f"r2://{STAGING_BUCKET}/"
        data["updated_at"] = utc_now_iso()

        nat_done = sum(1 for v in (data.get("national") or {}).values() if v.get("status") == "completed")
        nat_bytes = sum(int(v.get("bytes", 0)) for v in (data.get("national") or {}).values())
        nat_objs = sum(int(v.get("objects", 0)) for v in (data.get("national") or {}).values())

        core_done = lidar_done = sat_done = 0
        st_bytes = st_objs = 0
        for st_data in (data.get("states") or {}).values():
            if st_data.get("core", {}).get("status") == "completed":
                core_done += 1
            if st_data.get("lidar", {}).get("status") == "completed":
                lidar_done += 1
            if st_data.get("sat", {}).get("status") in ("completed", "skipped_policy"):
                sat_done += 1
            for track in ("core", "lidar", "sat"):
                st_bytes += int(st_data.get(track, {}).get("bytes", 0))
                st_objs += int(st_data.get(track, {}).get("objects", 0))

        data["totals"] = {
            "states_total": len(data.get("states") or {}),
            "national_datasets_completed": nat_done,
            "core_states_completed": core_done,
            "lidar_states_completed": lidar_done,
            "sat_states_completed": sat_done,
            "staged_objects": nat_objs + st_objs,
            "staged_bytes": nat_bytes + st_bytes,
        }

    def update(self, mutator: Callable[[dict[str, Any]], None]) -> dict[str, Any]:
        with self._lock:
            data = json.loads(self.path.read_text(encoding="utf-8")) if self.path.exists() else self._init_data()
            mutator(data)
            self._recompute(data)
            self._atomic_write(data)
            return data

    def is_task_completed(self, task: OrchestratorTask) -> bool:
        data = self.load()
        if task.layer == "national":
            slot = (data.get("national") or {}).get("wave0_bundle") or {}
            return slot.get("status") == "completed"
        st_entry = (data.get("states") or {}).get(task.state) or {}
        track_slot = st_entry.get(task.ledger_track) or {}
        if task.layer in ("hd", "z17"):
            sub_status = (track_slot.get("sub_layers") or {}).get(task.layer)
            if sub_status in ("completed", "skipped_policy"):
                return True
            return track_slot.get("status") == "completed"
        return track_slot.get("status") == "completed"

    def mark_active(self, task: OrchestratorTask, venue: str, active: bool) -> None:
        def _mut(d: dict[str, Any]) -> None:
            jobs = [j for j in (d.get("active_jobs") or []) if j.get("task_id") != task.task_id]
            if active:
                jobs.append({
                    "task_id": task.task_id,
                    "state": task.state,
                    "layer": task.layer,
                    "venue": venue,
                    "started_at": utc_now_iso(),
                })
            d["active_jobs"] = jobs
        self.update(_mut)

    def record_outcome(
        self,
        task: OrchestratorTask,
        outcome: TaskOutcome,
        telemetry: dict[str, Any] | None = None,
    ) -> None:
        def _mut(d: dict[str, Any]) -> None:
            d["active_jobs"] = [j for j in (d.get("active_jobs") or []) if j.get("task_id") != task.task_id]
            now = utc_now_iso()
            norm_status = "completed" if outcome.status == "skipped_existing" else outcome.status
            if task.layer == "national":
                slot = d.setdefault("national", {}).setdefault("wave0_bundle", {})
                slot["status"] = norm_status
                if outcome.bytes_staged > 0:
                    slot["bytes"] = outcome.bytes_staged
                if outcome.objects_staged > 0:
                    slot["objects"] = outcome.objects_staged
                slot["note"] = redact_secrets(outcome.detail)
                slot["updated_at"] = now
            else:
                st_slot = d.setdefault("states", {}).setdefault(task.state, {})
                slot = st_slot.setdefault(task.ledger_track, {
                    "status": "pending", "bytes": 0, "objects": 0, "artifacts": [], "updated_at": None
                })
                if task.layer in ("hd", "z17"):
                    subs = slot.setdefault("sub_layers", {})
                    subs[task.layer] = norm_status
                    if norm_status == "failed":
                        slot["status"] = "failed"
                    elif subs.get("hd") == "completed" and subs.get("z17") in ("completed", "skipped_policy"):
                        slot["status"] = "completed"
                    elif norm_status in ("completed", "dispatched_gha"):
                        slot["status"] = "in_progress"
                    elif norm_status == "skipped_policy" and slot.get("status") == "pending":
                        slot["status"] = "skipped_policy"
                else:
                    slot["status"] = norm_status

                if outcome.bytes_staged > 0:
                    slot["bytes"] = max(int(slot.get("bytes", 0)), outcome.bytes_staged)
                if outcome.objects_staged > 0:
                    slot["objects"] = max(int(slot.get("objects", 0)), outcome.objects_staged)
                if outcome.throughput_mb_s > 0:
                    slot["throughput_mb_s"] = round(outcome.throughput_mb_s, 2)
                slot["note"] = redact_secrets(outcome.detail)
                slot["updated_at"] = now

            if telemetry is not None:
                d["orchestrator_telemetry"] = telemetry

        self.update(_mut)


# ---------------------------------------------------------------------------
# Live GitHub Actions Slot Guard (respects 20-slot GitHub Free concurrency cap)
# ---------------------------------------------------------------------------

def query_active_github_slots(
    repos: tuple[str, ...] = (ACTIVE_15STATE_GH_REPO, DEFAULT_GH_PIPELINE_REPO),
    timeout_sec: int = 15,
) -> dict[str, Any]:
    """Query active in-progress GitHub Actions jobs across repos via `gh` CLI (read-only)."""
    gh_bin = shutil.which("gh")
    if not gh_bin:
        return {"available": False, "active_runs": 0, "active_jobs": 0, "detail": "gh CLI not found"}

    total_runs = 0
    total_jobs = 0
    per_repo: dict[str, dict[str, int]] = {}

    for repo in repos:
        try:
            proc = subprocess.run(
                [gh_bin, "run", "list", "-R", repo, "--status", "in_progress", "--json", "databaseId"],
                capture_output=True,
                text=True,
                timeout=timeout_sec,
            )
            if proc.returncode != 0:
                per_repo[repo] = {"runs": 0, "jobs": 0}
                continue
            runs = json.loads(proc.stdout or "[]")
            repo_jobs = 0
            for r in runs:
                rid = r.get("databaseId")
                if not rid:
                    continue
                jproc = subprocess.run(
                    [gh_bin, "api", f"repos/{repo}/actions/runs/{rid}/jobs?per_page=100", "--jq", '[.jobs[] | select(.status=="in_progress")] | length'],
                    capture_output=True,
                    text=True,
                    timeout=timeout_sec,
                )
                if jproc.returncode == 0 and jproc.stdout.strip().isdigit():
                    repo_jobs += int(jproc.stdout.strip())
                else:
                    repo_jobs += 1
            per_repo[repo] = {"runs": len(runs), "jobs": repo_jobs}
            total_runs += len(runs)
            total_jobs += repo_jobs
        except Exception:
            per_repo[repo] = {"runs": 0, "jobs": 0}

    free_slots = max(0, GH_FREE_MAX_SLOTS - total_jobs - GH_RESERVED_HEADROOM_SLOTS)
    return {
        "available": True,
        "active_runs": total_runs,
        "active_jobs": total_jobs,
        "free_slots": free_slots,
        "cap": GH_FREE_MAX_SLOTS,
        "per_repo": per_repo,
    }


def compute_effective_max_parallel(
    requested: int,
    *,
    mode: str,
    auto_slot_guard: bool = True,
    slot_probe: dict[str, Any] | None = None,
) -> tuple[int, dict[str, Any]]:
    """Compute safe concurrency limit based on mode and live GitHub Actions occupancy."""
    req = max(1, int(requested))
    if mode == "local":
        # Protect local C: drive (37 GiB usable above 15 GiB floor) and 1 MiB/s uplink
        eff = min(req, 4)
        return eff, {"mode": "local", "requested": req, "effective": eff, "reason": "local_disk_uplink_cap"}

    if not auto_slot_guard:
        eff = min(req, 16)
        return eff, {"mode": mode, "requested": req, "effective": eff, "reason": "slot_guard_disabled"}

    probe = slot_probe if slot_probe is not None else query_active_github_slots()
    if not probe.get("available"):
        eff = min(req, 4)
        return eff, {"mode": mode, "requested": req, "effective": eff, "reason": "gh_unavailable_safe_default", "probe": probe}

    free_slots = int(probe.get("free_slots", 4))
    # Cap at 16 max so 4 slots stay available for CI / manifests / other repos
    eff = max(1, min(req, min(free_slots, 16)))
    return eff, {"mode": mode, "requested": req, "effective": eff, "probe": probe}


# ---------------------------------------------------------------------------
# Catalog Loading & Prioritized Wave Planning
# ---------------------------------------------------------------------------

def load_registry(path: Path = DEFAULT_REGISTRY_PATH) -> dict[str, dict[str, Any]]:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    states_map = raw.get("states") if isinstance(raw, dict) and "states" in raw else raw
    if not isinstance(states_map, dict):
        raise ValueError(f"Unexpected registry format in {path}")
    out: dict[str, dict[str, Any]] = {}
    for st, entry in states_map.items():
        validated = validate_state_code(st, allow_national=False)
        out[validated] = entry
    return out


def parse_states_arg(states_arg: str, registry: dict[str, dict[str, Any]], priority: str = "hunting-first") -> list[str]:
    if priority == "fast-first":
        order = list(PRIORITY_FAST_FIRST)
    elif priority == "alpha":
        order = sorted(TARGET_35_STATES)
    else:
        order = list(PRIORITY_HUNTING_FIRST)

    if states_arg.strip().lower() == "all":
        return [st for st in order if st in registry]

    requested = [validate_state_code(tok, allow_national=False) for tok in states_arg.split(",") if tok.strip()]
    seen: set[str] = set()
    ordered: list[str] = []
    for st in requested:
        if st not in seen:
            if st not in registry:
                raise KeyError(f"State {st!r} missing from registry")
            seen.add(st)
            ordered.append(st)
    return ordered


def resolve_layers(wave: int | None, layers_arg: str | None) -> list[str]:
    if layers_arg:
        layers = [x.strip().lower() for x in layers_arg.split(",") if x.strip()]
        bad = [x for x in layers if x not in VALID_LAYERS]
        if bad:
            raise ValueError(f"Unknown layer(s): {bad}; valid: {sorted(VALID_LAYERS)}")
        # Deduplicate preserving canonical wave order
        canonical = ("national", "core", "lidar", "hd", "z17")
        return [l for l in canonical if l in layers]
    if wave is not None:
        if wave not in WAVE_LAYER_MAP:
            raise ValueError(f"Invalid wave {wave}; expected 0, 1, 2, or 3")
        return list(WAVE_LAYER_MAP[wave])
    return ["national", "core", "lidar"]


def build_task_plan(
    states: list[str],
    layers: list[str],
    registry: dict[str, dict[str, Any]],
) -> list[OrchestratorTask]:
    """Generate ordered, wave-grouped OrchestratorTask items enforcing AK z17 policy."""
    tasks: list[OrchestratorTask] = []
    gib = 1024 ** 3

    if "national" in layers:
        tasks.append(
            OrchestratorTask(
                task_id="wave0_national",
                wave=0,
                layer="national",
                state="national",
                estimated_bytes=int(EST_LAYER_GIB["national"] * gib),
            )
        )

    for layer, wave_num in (("core", 1), ("lidar", 1), ("hd", 2), ("z17", 3)):
        if layer not in layers:
            continue
        for st in states:
            validate_state_code(st, allow_national=False)
            skip_reason = None
            est_bytes = int(EST_LAYER_GIB[layer] * gib)
            if layer == "z17" and st == "ak":
                skip_reason = "AK z17 skipped by policy (docs/ARCHITECTURE.md §3.3: rural AK capped at z14-15 Sentinel-2)"
                est_bytes = 0
            tasks.append(
                OrchestratorTask(
                    task_id=f"w{wave_num}_{st}_{layer}",
                    wave=wave_num,
                    layer=layer,
                    state=st,
                    estimated_bytes=est_bytes,
                    policy_skip_reason=skip_reason,
                )
            )
    return tasks


# ---------------------------------------------------------------------------
# Master Orchestrator Engine
# ---------------------------------------------------------------------------

class MasterOrchestrator:
    """Executes prioritized waves across local and/or GitHub Actions venues with telemetry."""

    def __init__(
        self,
        *,
        registry_path: Path = DEFAULT_REGISTRY_PATH,
        national_catalog: Path = DEFAULT_NATIONAL_CATALOG,
        sat_lidar_catalog: Path = DEFAULT_SAT_LIDAR_CATALOG,
        ledger_path: Path = DEFAULT_LEDGER_PATH,
        work_dir: Path = DEFAULT_WORK_DIR,
        out_dir: Path = DEFAULT_OUT_DIR,
        mode: str = "local",
        max_parallel: int = 4,
        auto_slot_guard: bool = True,
        min_free_gb: float = MIN_FREE_DISK_GIB,
        max_retries: int = 3,
        retry_base_sec: float = 2.0,
        resume: bool = True,
        check_r2: bool = False,
        dry_run: bool = False,
        gh_repo: str = DEFAULT_GH_PIPELINE_REPO,
        allow_gh_dispatch: bool = False,
        task_executor: Callable[[OrchestratorTask], TaskOutcome] | None = None,
    ) -> None:
        self.registry_path = Path(registry_path)
        self.national_catalog = Path(national_catalog)
        self.sat_lidar_catalog = Path(sat_lidar_catalog)
        self.ledger = ProgressLedgerStore(ledger_path, min_free_gb=min_free_gb)
        self.work_dir = Path(work_dir)
        self.out_dir = Path(out_dir)
        self.mode = mode
        self.requested_max_parallel = max(1, int(max_parallel))
        self.auto_slot_guard = auto_slot_guard
        self.min_free_gb = float(min_free_gb)
        self.min_free_bytes = int(self.min_free_gb * (1024 ** 3))
        self.max_retries = max(1, int(max_retries))
        self.retry_base_sec = float(retry_base_sec)
        self.resume = resume
        self.check_r2 = check_r2
        self.dry_run = dry_run
        self.gh_repo = gh_repo
        self.allow_gh_dispatch = allow_gh_dispatch
        self._custom_executor = task_executor
        self._stop_event = threading.Event()
        self._stats_lock = threading.Lock()
        self._start_mono = time.monotonic()
        self._bytes_done = 0
        self._tasks_done = 0
        self._tasks_failed = 0
        self._tasks_skipped = 0

    def request_stop(self) -> None:
        self._stop_event.set()

    def _log(self, msg: str) -> None:
        print(f"[{utc_now_iso()}] [orch] {redact_secrets(msg)}", flush=True)

    def _check_r2_completed(self, task: OrchestratorTask) -> bool:
        if not self.check_r2:
            return False
        try:
            if task.layer == "national":
                return r2_sync.object_exists("national/national_manifest.json", min_bytes=64) is not None

            manifest = r2_sync.read_json_object(f"states/{task.state}/staging_manifest.json")
            if not isinstance(manifest, dict):
                return False

            tier_key = {
                "core": "core",
                "lidar": "lidar",
                "hd": "sat_hd",
                "z17": "sat_z17",
            }.get(task.layer)
            if not tier_key:
                return False

            tiers = manifest.get("tiersStatus") or {}
            tier_state = tiers.get(tier_key)
            if tier_state not in ("complete", "skipped_policy"):
                return False

            if task.layer == "core":
                st = task.state
                required_core = {
                    f"{st}_basemap.pmtiles",
                    f"{st}_parcels.pmtiles",
                    f"{st}_public_hunt.pmtiles",
                    f"{st}_search.db",
                }
                verified_names = {
                    str(a.get("filename"))
                    for a in (manifest.get("artifacts") or [])
                    if isinstance(a, dict)
                    and a.get("dropInReady")
                    and a.get("verificationStatus") == "verified_r2"
                }
                return required_core.issubset(verified_names)
            return True
        except Exception:
            return False

    def _plan_local_sat_shards(
        self,
        task: OrchestratorTask,
        task_work: Path,
    ) -> tuple[list[tuple[str, int, str]], Path | None, bool]:
        """Run `pipeline.sat.cli plan` to enumerate all (region, part_index, layers) shards."""
        reg_geo: Path | None = None
        geo_dest = task_work / f"{task.state}_regions_buffered.geojson"
        try:
            r2_sync.download_file(
                f"states/{task.state}/regions/{task.state}_regions_buffered.geojson",
                geo_dest,
                required_free_floor_gib=self.min_free_gb,
            )
            if geo_dest.exists():
                reg_geo = geo_dest
        except Exception:
            reg_geo = None

        plan_path = task_work / f"sat_plan_{task.state}_{task.layer}.json"
        plan_cmd = [
            sys.executable, "-m", "pipeline.sat.cli", "plan",
            "--state", task.state,
            "--registry", str(self.registry_path),
            "--sat-catalog", str(self.sat_lidar_catalog),
            "--layers", task.layer,
            *(["--regions-geojson", str(reg_geo)] if reg_geo else []),
            "--out", str(plan_path),
        ]
        proc = self._run_subprocess(plan_cmd, timeout_sec=600)
        if proc.returncode != 0:
            err_tail = redact_secrets((proc.stderr or proc.stdout or "").strip()[-600:])
            raise RuntimeError(f"Satellite plan failed (rc={proc.returncode}) for {task.state}/{task.layer}: {err_tail}")

        plan_data = json.loads(plan_path.read_text(encoding="utf-8"))
        raw_shards = plan_data.get("parts") or plan_data.get("shards") or []
        shards: list[tuple[str, int, str]] = []
        skipped_count = 0
        for s in raw_shards:
            if not isinstance(s, dict):
                continue
            rid = str(s.get("region") or s.get("regionId") or "")
            if not rid:
                continue
            if task.region and rid != task.region:
                continue
            if s.get("skipped_policy"):
                skipped_count += 1
                continue
            part_idx = int(s.get("part_index", s.get("partIndex", 0)))
            shard_layers = str(s.get("layers") or task.layer)
            shards.append((rid, part_idx, shard_layers))

        all_skipped_by_policy = (len(shards) == 0 and skipped_count > 0)
        if not shards and not all_skipped_by_policy:
            raise RuntimeError(f"Satellite plan produced 0 runnable shards for {task.state}/{task.layer}")
        return shards, reg_geo, all_skipped_by_policy

    def _run_subprocess(self, cmd: list[str], *, timeout_sec: int = 7200) -> subprocess.CompletedProcess[str]:
        env = dict(os.environ)
        env["PYTHONPATH"] = str(ROOT_DIR) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
        return subprocess.run(
            cmd,
            cwd=str(ROOT_DIR),
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout_sec,
        )

    def _choose_venue(self, task: OrchestratorTask) -> str:
        if self.mode == "local":
            return "local"
        if self.mode == "github-actions":
            return "github-actions"
        # hybrid: run Wave 0 & small Core locally, heavy LiDAR / HD / z17 in cloud
        if task.layer in ("national", "core"):
            return "local"
        return "github-actions"

    def _execute_local(self, task: OrchestratorTask) -> TaskOutcome:
        task_work = self.work_dir / task.task_id
        task_out = self.out_dir / task.task_id
        task_work.mkdir(parents=True, exist_ok=True)
        task_out.mkdir(parents=True, exist_ok=True)

        # Hard disk free-space guard BEFORE launching any download/build!
        check_disk_space(
            self.work_dir,
            required_extra_bytes=0,
            min_free_bytes=self.min_free_bytes,
            cleanup_paths=(task_work, task_out),
        )

        t0 = time.monotonic()
        try:
            cmds: list[list[str]] = []
            if task.layer == "national":
                cmds.append([
                    sys.executable, "-m", "pipeline.core.cli", "fetch-national",
                    "--catalog", str(self.national_catalog),
                    "--work-dir", str(task_work),
                    "--out-dir", str(task_out),
                    "--upload-r2",
                    "--min-free-gb", str(self.min_free_gb),
                    *(["--resume"] if self.resume else []),
                ])
            elif task.layer == "core":
                cmds.append([
                    sys.executable, "-m", "pipeline.core.cli", "build-state",
                    "--state", task.state,
                    "--registry", str(self.registry_path),
                    "--national-catalog", str(self.national_catalog),
                    "--national-dir", f"r2://{STAGING_BUCKET}/national",
                    "--work-dir", str(task_work),
                    "--out-dir", str(task_out),
                    "--upload-r2",
                    "--cleanup",
                    "--min-free-gb", str(self.min_free_gb),
                    *(["--resume"] if self.resume else []),
                ])
                cmds.append([
                    sys.executable, "-m", "pipeline.lidar.engine", "build-base",
                    "--state", task.state,
                    "--out-dir", str(task_out),
                    "--download-threads", "16",
                    "--upload-r2",
                    "--cleanup",
                    "--min-free-gb", str(self.min_free_gb),
                    *(["--resume"] if self.resume else []),
                ])
                cmds.append([
                    sys.executable, "-m", "pipeline.sat.cli", "build-part",
                    "--state", task.state,
                    "--region", "r1",
                    "--layers", "sat_base",
                    "--sat-catalog", str(self.sat_lidar_catalog),
                    "--out-dir", str(task_out),
                    "--threads", "8",
                    "--upload-r2",
                    "--cleanup",
                    "--min-free-gb", str(self.min_free_gb),
                    *(["--resume"] if self.resume else []),
                ])
                cmds.append([
                    sys.executable, "-m", "pipeline.orchestrator.r2_sync", "publish-manifests",
                    "--state", task.state,
                    "--registry", str(self.registry_path),
                ])
            elif task.layer == "lidar":
                cmds.append([
                    sys.executable, "-m", "pipeline.lidar.engine", "build-base",
                    "--state", task.state,
                    "--out-dir", str(task_out),
                    "--download-threads", "16",
                    "--upload-r2",
                    "--cleanup",
                    "--min-free-gb", str(self.min_free_gb),
                    *(["--resume"] if self.resume else []),
                ])
                cmds.append([
                    sys.executable, "-m", "pipeline.lidar.engine", "build-hd",
                    "--state", task.state,
                    "--blocks", "all",
                    "--source", "auto",
                    "--out-dir", str(task_out),
                    "--download-threads", "16",
                    "--upload-r2",
                    "--cleanup",
                    "--min-free-gb", str(self.min_free_gb),
                    *(["--resume"] if self.resume else []),
                ])
                cmds.append([
                    sys.executable, "-m", "pipeline.orchestrator.r2_sync", "publish-manifests",
                    "--state", task.state,
                    "--registry", str(self.registry_path),
                ])
            elif task.layer in ("hd", "z17"):
                shards, reg_geo, all_skipped = self._plan_local_sat_shards(task, task_work)
                if all_skipped:
                    return TaskOutcome(
                        task_id=task.task_id,
                        state=task.state,
                        layer=task.layer,
                        status="skipped_policy",
                        elapsed_sec=round(time.monotonic() - t0, 2),
                        venue="local",
                        detail=f"All planned {task.layer} shards for {task.state} skipped by policy",
                    )
                for rid, part_idx, shard_layers in shards:
                    cmds.append([
                        sys.executable, "-m", "pipeline.sat.cli", "build-part",
                        "--state", task.state,
                        "--region", rid,
                        "--part-index", str(part_idx),
                        "--layers", shard_layers,
                        "--sat-catalog", str(self.sat_lidar_catalog),
                        "--out-dir", str(task_out),
                        "--threads", "8",
                        "--upload-r2",
                        "--cleanup",
                        "--min-free-gb", str(self.min_free_gb),
                        *(["--regions-geojson", str(reg_geo)] if reg_geo else []),
                        *(["--resume"] if self.resume else []),
                    ])
                cmds.append([
                    sys.executable, "-m", "pipeline.orchestrator.r2_sync", "publish-manifests",
                    "--state", task.state,
                    "--registry", str(self.registry_path),
                    *(["--regions-geojson", str(reg_geo)] if reg_geo else []),
                ])

            for cmd in cmds:
                check_disk_space(self.work_dir, min_free_bytes=self.min_free_bytes, cleanup_paths=(task_work, task_out))
                proc = self._run_subprocess(cmd)
                if proc.returncode != 0:
                    err_tail = redact_secrets((proc.stderr or proc.stdout or "").strip()[-600:])
                    raise RuntimeError(f"Command failed (rc={proc.returncode}): {' '.join(cmd[:5])} :: {err_tail}")

            elapsed = max(1e-6, time.monotonic() - t0)
            staged_bytes, staged_objs = self._measure_r2_staged(task)
            mb_s = (staged_bytes / (1024 * 1024)) / elapsed if staged_bytes > 0 else 0.0
            return TaskOutcome(
                task_id=task.task_id,
                state=task.state,
                layer=task.layer,
                status="completed",
                elapsed_sec=round(elapsed, 2),
                bytes_staged=staged_bytes,
                objects_staged=staged_objs,
                throughput_mb_s=round(mb_s, 2),
                venue="local",
                detail=f"Completed locally in {format_duration(elapsed)} ({staged_objs} objs, {staged_bytes / (1024**2):.1f} MiB)",
            )
        finally:
            shutil.rmtree(task_work, ignore_errors=True)
            shutil.rmtree(task_out, ignore_errors=True)

    def _execute_github_actions(self, task: OrchestratorTask, effective_parallel: int) -> TaskOutcome:
        wf = LAYER_WORKFLOW_MAP[task.layer]
        cmd = ["gh", "workflow", "run", wf, "-R", self.gh_repo]
        if task.layer == "national":
            cmd += ["-f", "resume=true"]
        elif task.layer == "core":
            cmd += ["-f", f"states={task.state}", "-f", f"max_parallel={effective_parallel}"]
        elif task.layer == "lidar":
            cmd += ["-f", f"states={task.state}", "-f", f"max_parallel={effective_parallel}"]
        elif task.layer in ("hd", "z17"):
            cmd += ["-f", f"state={task.state}", "-f", f"layers={task.layer}", "-f", f"max_parallel={effective_parallel}"]

        if not self.allow_gh_dispatch:
            return TaskOutcome(
                task_id=task.task_id,
                state=task.state,
                layer=task.layer,
                status="dry_run",
                venue="github-actions",
                detail=f"Gate-B staged command (pass --allow-gh-dispatch after remote repo push): {' '.join(cmd)}",
            )

        t0 = time.monotonic()
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        elapsed = round(time.monotonic() - t0, 2)
        if proc.returncode != 0:
            raise RuntimeError(redact_secrets(f"gh workflow run failed: {(proc.stderr or proc.stdout).strip()}"))
        return TaskOutcome(
            task_id=task.task_id,
            state=task.state,
            layer=task.layer,
            status="dispatched_gha",
            elapsed_sec=elapsed,
            venue="github-actions",
            detail=f"Dispatched {wf} on {self.gh_repo} (max_parallel={effective_parallel})",
        )

    def _measure_r2_staged(self, task: OrchestratorTask) -> tuple[int, int]:
        try:
            prefix = "national/" if task.layer == "national" else f"states/{task.state}/ready/"
            objs = r2_sync.list_objects(prefix)
            if task.layer == "lidar":
                objs = [o for o in objs if "_terrain_" in o["name"] or "_lidar_" in o["name"]]
            elif task.layer == "hd":
                objs = [o for o in objs if "_z14_16" in o["name"] or "_z14_15" in o["name"]]
            elif task.layer == "z17":
                objs = [o for o in objs if "_z17" in o["name"]]
            elif task.layer == "core":
                objs = [o for o in objs if not ("_terrain_hd_" in o["name"] or "_z14_16" in o["name"] or "_z17" in o["name"])]
            return sum(int(o["size_bytes"]) for o in objs), len(objs)
        except Exception:
            return 0, 0

    def _run_with_backoff(self, task: OrchestratorTask, effective_parallel: int) -> TaskOutcome:
        if task.policy_skip_reason:
            return TaskOutcome(
                task_id=task.task_id,
                state=task.state,
                layer=task.layer,
                status="skipped_policy",
                venue="policy",
                detail=task.policy_skip_reason,
            )

        if self.resume and (self.ledger.is_task_completed(task) or self._check_r2_completed(task)):
            return TaskOutcome(
                task_id=task.task_id,
                state=task.state,
                layer=task.layer,
                status="skipped_existing",
                venue="resume",
                detail="Already completed in ledger or R2 checkpoint",
            )

        if self.dry_run:
            venue = self._choose_venue(task)
            return TaskOutcome(
                task_id=task.task_id,
                state=task.state,
                layer=task.layer,
                status="dry_run",
                venue=venue,
                detail=f"[dry-run] Would execute {task.layer} for {task.state} via {venue}",
            )

        venue = self._choose_venue(task)
        self.ledger.mark_active(task, venue, active=True)
        last_err = ""
        for attempt in range(1, self.max_retries + 1):
            if self._stop_event.is_set():
                return TaskOutcome(
                    task_id=task.task_id,
                    state=task.state,
                    layer=task.layer,
                    status="failed",
                    attempts=attempt,
                    venue=venue,
                    detail="Interrupted by stop signal",
                )
            try:
                if self._custom_executor is not None:
                    outcome = self._custom_executor(task)
                elif venue == "github-actions":
                    outcome = self._execute_github_actions(task, effective_parallel)
                else:
                    outcome = self._execute_local(task)
                outcome.attempts = attempt
                return outcome
            except (StagingIsolationError, DiskSpaceGuardError) as fatal:
                # Safety violations are NEVER retried!
                self._log(f"FATAL safety abort on {task.task_id}: {fatal}")
                return TaskOutcome(
                    task_id=task.task_id,
                    state=task.state,
                    layer=task.layer,
                    status="failed",
                    attempts=attempt,
                    venue=venue,
                    detail=f"SAFETY_ABORT: {fatal}",
                )
            except Exception as exc:
                last_err = redact_secrets(str(exc))
                if attempt < self.max_retries:
                    delay = self.retry_base_sec * (2 ** (attempt - 1)) + random.uniform(0.0, 0.5)
                    self._log(f"Retry {attempt}/{self.max_retries} for {task.task_id} in {delay:.1f}s: {last_err[:180]}")
                    self._stop_event.wait(timeout=delay)

        return TaskOutcome(
            task_id=task.task_id,
            state=task.state,
            layer=task.layer,
            status="failed",
            attempts=self.max_retries,
            venue=venue,
            detail=f"Failed after {self.max_retries} attempts: {last_err[:300]}",
        )

    def _compute_telemetry(self, total_tasks: int, remaining_est_bytes: int, effective_parallel: int) -> dict[str, Any]:
        elapsed = max(1e-6, time.monotonic() - self._start_mono)
        mb_s = (self._bytes_done / (1024 * 1024)) / elapsed if self._bytes_done > 0 else 0.0
        eta_sec: float | None = None
        if mb_s > 0.01 and remaining_est_bytes > 0:
            eta_sec = (remaining_est_bytes / (1024 * 1024)) / mb_s
        elif self._tasks_done > 0 and total_tasks > (self._tasks_done + self._tasks_skipped + self._tasks_failed):
            avg_task_s = elapsed / self._tasks_done
            rem_tasks = total_tasks - (self._tasks_done + self._tasks_skipped + self._tasks_failed)
            eta_sec = (rem_tasks * avg_task_s) / max(1, effective_parallel)
        free_gb = round(get_free_disk_bytes("C:\\" if os.name == "nt" else "/") / (1024 ** 3), 2)
        return {
            "mode": self.mode,
            "effective_max_parallel": effective_parallel,
            "elapsed_sec": round(elapsed, 2),
            "tasks_total": total_tasks,
            "tasks_completed": self._tasks_done,
            "tasks_skipped": self._tasks_skipped,
            "tasks_failed": self._tasks_failed,
            "bytes_staged_session": self._bytes_done,
            "throughput_mb_s": round(mb_s, 2),
            "eta_sec": round(eta_sec, 1) if eta_sec is not None else None,
            "eta_human": format_duration(eta_sec),
            "free_disk_gb": free_gb,
            "updated_at": utc_now_iso(),
        }

    def run_plan(self, tasks: list[OrchestratorTask]) -> dict[str, Any]:
        """Execute a list of OrchestratorTask items wave-by-wave with bounded concurrency."""
        self._start_mono = time.monotonic()
        effective_parallel, slot_info = compute_effective_max_parallel(
            self.requested_max_parallel,
            mode=self.mode,
            auto_slot_guard=self.auto_slot_guard,
        )
        self._log(
            f"Starting plan: {len(tasks)} task(s), mode={self.mode}, "
            f"max_parallel={effective_parallel} (requested={self.requested_max_parallel}), "
            f"min_free_gb={self.min_free_gb}, dry_run={self.dry_run}"
        )

        # Group by wave number so Wave 0 finishes before Wave 1, etc.
        waves_ordered = sorted({t.wave for t in tasks})
        all_outcomes: list[TaskOutcome] = []
        remaining_est_bytes = sum(t.estimated_bytes for t in tasks)

        for wave_num in waves_ordered:
            if self._stop_event.is_set():
                break
            wave_tasks = [t for t in tasks if t.wave == wave_num]
            workers = 1 if wave_num == 0 else effective_parallel
            self._log(f"--- Wave {wave_num}: {len(wave_tasks)} task(s) (workers={workers}) ---")

            if self.dry_run or workers == 1:
                for task in wave_tasks:
                    if self._stop_event.is_set():
                        break
                    outcome = self._run_with_backoff(task, effective_parallel)
                    all_outcomes.append(outcome)
                    remaining_est_bytes = max(0, remaining_est_bytes - task.estimated_bytes)
                    self._tally_and_persist(task, outcome, len(tasks), remaining_est_bytes, effective_parallel)
            else:
                with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
                    fut_map = {ex.submit(self._run_with_backoff, t, effective_parallel): t for t in wave_tasks}
                    for fut in concurrent.futures.as_completed(fut_map):
                        task = fut_map[fut]
                        outcome = fut.result()
                        all_outcomes.append(outcome)
                        remaining_est_bytes = max(0, remaining_est_bytes - task.estimated_bytes)
                        self._tally_and_persist(task, outcome, len(tasks), remaining_est_bytes, effective_parallel)

        telemetry = self._compute_telemetry(len(tasks), remaining_est_bytes, effective_parallel)
        return {
            "staging_bucket": STAGING_BUCKET,
            "mode": self.mode,
            "dry_run": self.dry_run,
            "slot_guard": slot_info,
            "telemetry": telemetry,
            "outcomes": [o.to_dict() for o in all_outcomes],
        }

    def _tally_and_persist(
        self,
        task: OrchestratorTask,
        outcome: TaskOutcome,
        total_tasks: int,
        remaining_est_bytes: int,
        effective_parallel: int,
    ) -> None:
        with self._stats_lock:
            if outcome.status in ("completed", "dispatched_gha"):
                self._tasks_done += 1
                self._bytes_done += outcome.bytes_staged
            elif outcome.status in ("skipped_existing", "skipped_policy", "dry_run"):
                self._tasks_skipped += 1
            else:
                self._tasks_failed += 1
            telemetry = self._compute_telemetry(total_tasks, remaining_est_bytes, effective_parallel)

        if not self.dry_run:
            self.ledger.record_outcome(task, outcome, telemetry=telemetry)

        done_total = telemetry["tasks_completed"] + telemetry["tasks_skipped"] + telemetry["tasks_failed"]
        self._log(
            f"[{done_total}/{total_tasks}] {task.task_id}: {outcome.status} | "
            f"{telemetry['throughput_mb_s']:.2f} MB/s | ETA {telemetry['eta_human']} | "
            f"C: {telemetry['free_disk_gb']:.2f} GiB free | {outcome.detail[:120]}"
        )


# ---------------------------------------------------------------------------
# CLI Entrypoint
# ---------------------------------------------------------------------------

def _build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        prog="python -m pipeline.orchestrator.orchestrator",
        description="Outland Maps 35-State Master Wave Orchestrator (isolated outland-35state-staging).",
    )
    ap.add_argument("--mode", choices=["local", "github-actions", "hybrid"], default="local")
    ap.add_argument("--wave", type=int, choices=[0, 1, 2, 3], default=None, help="Wave shortcut (0=national, 1=core+lidar, 2=hd, 3=z17)")
    ap.add_argument("--layers", default=None, help="Comma-separated layers: national,core,lidar,hd,z17")
    ap.add_argument("--states", default="all", help="Comma-separated 2-letter target states or 'all'")
    ap.add_argument("--priority", choices=["hunting-first", "fast-first", "alpha"], default="hunting-first")
    ap.add_argument("--max-parallel", type=int, default=4, help="Max concurrent jobs (default 4 respecting 15-state z17 runs)")
    ap.add_argument("--no-auto-slot-guard", action="store_true", help="Disable live GitHub Actions 20-slot occupancy check")
    ap.add_argument("--min-free-gb", type=float, default=MIN_FREE_DISK_GIB, help="Minimum local free disk floor in GiB (default 15.0)")
    ap.add_argument("--max-retries", type=int, default=3)
    ap.add_argument("--no-resume", action="store_true", help="Do not skip tasks already marked completed")
    ap.add_argument("--check-r2", action="store_true", help="Also inspect R2 checkpoints for resume skipping")
    ap.add_argument("--dry-run", action="store_true", help="Plan and print schedule without executing or writing R2")
    ap.add_argument("--daemon", action="store_true", help="Loop until all tasks complete or interrupted")
    ap.add_argument("--poll-interval", type=int, default=60, help="Daemon sleep seconds between retry passes")
    ap.add_argument("--registry", default=str(DEFAULT_REGISTRY_PATH))
    ap.add_argument("--national-catalog", default=str(DEFAULT_NATIONAL_CATALOG))
    ap.add_argument("--sat-lidar-catalog", default=str(DEFAULT_SAT_LIDAR_CATALOG))
    ap.add_argument("--ledger", default=str(DEFAULT_LEDGER_PATH))
    ap.add_argument("--work-dir", default=str(DEFAULT_WORK_DIR))
    ap.add_argument("--out-dir", default=str(DEFAULT_OUT_DIR))
    ap.add_argument("--gh-repo", default=DEFAULT_GH_PIPELINE_REPO)
    ap.add_argument("--allow-gh-dispatch", action="store_true", help="Actually call `gh workflow run` (Gate-B opt-in)")
    ap.add_argument("--json-out", default=None, help="Write structured run summary JSON to this path")
    return ap


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        registry = load_registry(Path(args.registry))
        states = parse_states_arg(args.states, registry, priority=args.priority)
        layers = resolve_layers(args.wave, args.layers)
        tasks = build_task_plan(states, layers, registry)

        orch = MasterOrchestrator(
            registry_path=Path(args.registry),
            national_catalog=Path(args.national_catalog),
            sat_lidar_catalog=Path(args.sat_lidar_catalog),
            ledger_path=Path(args.ledger),
            work_dir=Path(args.work_dir),
            out_dir=Path(args.out_dir),
            mode=args.mode,
            max_parallel=args.max_parallel,
            auto_slot_guard=not args.no_auto_slot_guard,
            min_free_gb=args.min_free_gb,
            max_retries=args.max_retries,
            resume=not args.no_resume,
            check_r2=args.check_r2,
            dry_run=args.dry_run,
            gh_repo=args.gh_repo,
            allow_gh_dispatch=args.allow_gh_dispatch,
        )

        def _handle_signal(_sig, _frame) -> None:
            orch.request_stop()

        signal.signal(signal.SIGINT, _handle_signal)
        if hasattr(signal, "SIGTERM"):
            signal.signal(signal.SIGTERM, _handle_signal)

        while True:
            summary = orch.run_plan(tasks)
            if args.json_out:
                out_p = Path(args.json_out)
                out_p.parent.mkdir(parents=True, exist_ok=True)
                out_p.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
            failed = int(summary["telemetry"]["tasks_failed"])
            if not args.daemon or args.dry_run or failed == 0 or orch._stop_event.is_set():
                return 0 if failed == 0 else 1
            orch._log(f"Daemon pass finished with {failed} failed task(s); sleeping {args.poll_interval}s before retry...")
            orch._stop_event.wait(timeout=args.poll_interval)
    except Exception as exc:
        print(f"ERROR: {redact_secrets(str(exc))}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
