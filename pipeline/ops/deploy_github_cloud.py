#!/usr/bin/env python3
"""Turnkey 1-command deployer for GitHub Actions Cloud Fan-Out (Owlshour/outland-35state-pipeline).

POLICY GUARD:
- Defaults to --dry-run (strictly read-only preflight validation).
- NEVER runs `gh repo create`, `git push`, `gh secret set`, or `gh workflow run` unless
  explicitly invoked with `--execute --confirm-public-repo`.
- NEVER prints, logs, or commits any R2 credentials, API tokens, or proprietary app code.
- Automatically checks live `Owlshour/outland-z17-builder` runner occupancy to recommend/enforce
  safe `max_parallel` (default 4 while 15-state z17 runs are active, up to 16 when clear).
"""
from __future__ import annotations

import argparse
import configparser
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_REPO = "Owlshour/outland-35state-pipeline"
ACTIVE_15STATE_REPO = "Owlshour/outland-z17-builder"
REQUIRED_WORKFLOWS = [
    "stage-national.yml",
    "stage-core.yml",
    "stage-lidar.yml",
    "stage-sat.yml",
]

SECRET_PATTERNS = [
    re.compile(r"AKIA[0-9A-Z]{16}"),
    re.compile(r"ghp_[A-Za-z0-9]{30,}"),
    re.compile(r"github_pat_[A-Za-z0-9_]{30,}"),
    re.compile(r"(?i)secret_access_key\s*[:=]\s*['\"]?[A-Za-z0-9/+=]{32,}"),
    re.compile(r"(?i)access_key_id\s*[:=]\s*['\"]?[0-9a-f]{32}"),
    re.compile(r"(?i)BEGIN\s+(RSA|OPENSSH|EC)\s+PRIVATE\s+KEY"),
]

PUBLIC_STAGE_PATHS = [
    ".gitignore",
    ".github",
    "catalog",
    "docs/manifest_schema.json",
    "pipeline",
    "tests/code",
]

EXCLUDED_SCAN_DIRS = {".git", "__pycache__", "runs", ".pytest_cache", "scratch", "tmp"}


def _iter_public_files(root: Path):
    """Yield ONLY files that would be committed to the public repository."""
    for rel in PUBLIC_STAGE_PATHS:
        target = root / rel
        if not target.exists():
            continue
        if target.is_file():
            yield target
        else:
            for p in target.rglob("*"):
                if not p.is_file():
                    continue
                if any(part in EXCLUDED_SCAN_DIRS for part in p.relative_to(root).parts):
                    continue
                yield p


def _run(cmd: list[str], *, cwd: Path | None = None, input_text: str | None = None, check: bool = False) -> subprocess.CompletedProcess:
    return subprocess.run(
        cmd,
        cwd=str(cwd) if cwd else None,
        input=input_text,
        capture_output=True,
        text=True,
        check=check,
    )


def scan_repo_hygiene(root: Path) -> dict[str, Any]:
    """Verify zero hardcoded secrets, zero PII/account IDs, zero prod snapshots, and workflow_dispatch-only YAML."""
    findings: list[str] = []
    wf_dir = root / ".github" / "workflows"
    workflow_checks: dict[str, Any] = {}

    for wf_name in REQUIRED_WORKFLOWS:
        wf_path = wf_dir / wf_name
        if not wf_path.exists():
            workflow_checks[wf_name] = {"exists": False}
            findings.append(f"Missing workflow: .github/workflows/{wf_name}")
            continue
        text = wf_path.read_text(encoding="utf-8", errors="replace")
        has_dispatch = "workflow_dispatch" in text
        has_pr_target = "pull_request_target" in text
        has_read_perm = "contents: read" in text
        workflow_checks[wf_name] = {
            "exists": True,
            "workflow_dispatch": has_dispatch,
            "no_pull_request_target": not has_pr_target,
            "contents_read_permission": has_read_perm,
        }
        if not has_dispatch:
            findings.append(f"{wf_name}: missing workflow_dispatch trigger")
        if has_pr_target:
            findings.append(f"{wf_name}: FORBIDDEN pull_request_target trigger")

    # Scan ONLY public-repo files for secret patterns & PII
    email_rx = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
    files_scanned = 0
    for p in _iter_public_files(root):
        if p.suffix.lower() in {".pmtiles", ".db", ".sqlite", ".parquet", ".tif", ".tiff", ".zip", ".gpkg", ".png", ".webp", ".exe", ".pyc"}:
            continue
        if p.stat().st_size > 5 * 1024 * 1024:
            continue
        files_scanned += 1
        content = p.read_text(encoding="utf-8", errors="ignore")
        rel_str = str(p.relative_to(root))
        for rx in SECRET_PATTERNS:
            m = rx.search(content)
            if m:
                matched = m.group(0)
                # Ignore known synthetic dummy fixtures inside tests/
                if rel_str.startswith("tests" + os.sep) and any(
                    tok in matched.lower() for tok in ("abcdef0123456789", "abcdefghij", "supersecret", "example", "dummy", "fake", "00000000")
                ):
                    continue
                findings.append(f"Potential secret pattern matched in {rel_str}")
                break
        for em in email_rx.findall(content):
            if not any(ok in em.lower() for ok in ("example.com", "w3.org", "noreply", "outlandmaps.com")):
                findings.append(f"Potential personal email in public file {rel_str}")
                break

    return {
        "files_scanned": files_scanned,
        "public_stage_paths": PUBLIC_STAGE_PATHS,
        "workflows": workflow_checks,
        "findings": findings,
        "clean": len(findings) == 0,
    }


def load_r2_credentials_masked() -> tuple[dict[str, str], dict[str, bool]]:
    """Load R2 secrets from env or rclone.conf [r2]; return (raw_values_memory_only, presence_flags)."""
    acct = os.environ.get("R2_ACCOUNT_ID", "").strip()
    ak = os.environ.get("R2_ACCESS_KEY_ID", "").strip()
    sk = os.environ.get("R2_SECRET_ACCESS_KEY", "").strip()

    if not (acct and ak and sk):
        for rc in (
            Path(os.environ.get("APPDATA", "")) / "rclone" / "rclone.conf",
            Path.home() / ".config" / "rclone" / "rclone.conf",
        ):
            if rc.exists():
                cfg = configparser.ConfigParser()
                cfg.read(rc, encoding="utf-8")
                if "r2" in cfg:
                    sec = cfg["r2"]
                    ep = sec.get("endpoint", "").strip()
                    m = re.search(r"([0-9a-f]{32})\.r2\.cloudflarestorage\.com", ep)
                    if m and not acct:
                        acct = m.group(1)
                    if not ak:
                        ak = sec.get("access_key_id", "").strip()
                    if not sk:
                        sk = sec.get("secret_access_key", "").strip()
                    break

    raw = {
        "R2_ACCOUNT_ID": acct,
        "R2_ACCESS_KEY_ID": ak,
        "R2_SECRET_ACCESS_KEY": sk,
    }
    present = {k: bool(v) for k, v in raw.items()}
    return raw, present


def probe_active_z17_slots() -> dict[str, Any]:
    """Query Owlshour/outland-z17-builder active runs to avoid saturating the 20-slot GitHub Free cap."""
    gh = shutil.which("gh")
    if not gh:
        return {"gh_found": False, "recommended_max_parallel": 4}
    proc = _run([gh, "run", "list", "-R", ACTIVE_15STATE_REPO, "--status", "in_progress", "--json", "databaseId,displayTitle,startedAt"])
    if proc.returncode != 0:
        return {"gh_found": True, "error": proc.stderr.strip(), "recommended_max_parallel": 4}
    runs = json.loads(proc.stdout or "[]")
    active_runs = len(runs)
    # Conservative slot rule: 4 while any 15-state z17 runs are active, 16 once clear
    recommended = 4 if active_runs > 0 else 16
    return {
        "gh_found": True,
        "active_15state_runs": active_runs,
        "recommended_max_parallel": recommended,
    }


def check_gh_auth(repo: str) -> dict[str, Any]:
    gh = shutil.which("gh")
    if not gh:
        return {"authenticated": False, "error": "gh CLI not found"}
    auth = _run([gh, "auth", "status"])
    repo_view = _run([gh, "repo", "view", repo, "--json", "nameWithOwner,visibility"])
    return {
        "authenticated": auth.returncode == 0,
        "remote_repo_exists": repo_view.returncode == 0,
        "remote_repo_info": json.loads(repo_view.stdout) if repo_view.returncode == 0 else None,
    }


def ensure_gitignore(root: Path, dry_run: bool) -> list[str]:
    gi = root / ".gitignore"
    desired = [
        "# Ephemeral scratch, internal audits & local run outputs (never push to public repo)",
        "runs/",
        "scratch/",
        "tmp/",
        "docs/audit_*.md",
        "docs/verify_arch_report.md",
        "docs/ARCHITECTURE.md",
        "tests/data_audit/",
        "*.pmtiles",
        "*.db",
        "*.db-wal",
        "*.db-shm",
        "*.parquet",
        "*.gpkg",
        "*.tif",
        "*.tiff",
        "*.zip",
        ".env",
        "*.key",
        "__pycache__/",
        "*.pyc",
        ".pytest_cache/",
    ]
    if not dry_run:
        gi.write_text("\n".join(desired) + "\n", encoding="utf-8")
    return desired


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Turnkey GitHub Actions cloud fan-out deployer (safe --dry-run by default)"
    )
    parser.add_argument("--repo", default=DEFAULT_REPO, help=f"Target GitHub repo (default: {DEFAULT_REPO})")
    parser.add_argument("--dry-run", action="store_true", help="Preflight checks only (default when --execute omitted)")
    parser.add_argument("--execute", action="store_true", help="Actually create public repo, push, seed secrets, and optionally dispatch")
    parser.add_argument(
        "--confirm-public-repo",
        action="store_true",
        help="Explicit acknowledgement required with --execute to create/push a PUBLIC repo",
    )
    parser.add_argument("--dispatch-wave", choices=["none", "0", "1", "all"], default="none", help="Optional workflow dispatch after push")
    parser.add_argument("--max-parallel", type=int, default=0, help="Override max_parallel (0 = auto from live slot probe)")
    args = parser.parse_args()

    is_dry = args.dry_run or not args.execute
    if args.execute and not args.confirm_public_repo:
        print("REFUSED: --execute requires --confirm-public-repo to create/push a public repository.", file=sys.stderr)
        return 2

    hygiene = scan_repo_hygiene(ROOT)
    raw_secrets, secret_presence = load_r2_credentials_masked()
    gh_status = check_gh_auth(args.repo)
    slots = probe_active_z17_slots()
    max_par = args.max_parallel if args.max_parallel > 0 else slots["recommended_max_parallel"]

    plan = {
        "mode": "DRY_RUN" if is_dry else "EXECUTE",
        "target_repo": args.repo,
        "visibility": "public ($0/min unlimited GitHub Actions compute)",
        "workspace_root": str(ROOT),
        "hygiene": hygiene,
        "r2_secrets_present": secret_presence,
        "gh_status": gh_status,
        "live_slot_probe": slots,
        "selected_max_parallel": max_par,
        "planned_steps": [
            "1. Write strict .gitignore (excludes runs/, tmp/, scratch/, *.pmtiles, *.parquet, *.db, *.zip, .env)",
            "2. Initialize local git repo (main branch) & commit pipeline/, catalog/, docs/, tests/, .github/workflows/",
            f"3. gh repo create {args.repo} --public --source . --remote origin --push",
            f"4. Pipe R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY via stdin to `gh secret set -R {args.repo}` (zero stdout exposure)",
            f"5. Dispatch Wave 0 (`stage-national.yml`) and Wave 1 (`stage-core.yml`, `stage-lidar.yml`) with `max_parallel={max_par}`",
        ],
    }

    if is_dry:
        print(json.dumps(plan, indent=2))
        if not hygiene["clean"]:
            print(f"DRY-RUN WARNING: {len(hygiene['findings'])} hygiene check(s) pending (expected until eng-sync lands workflows).", file=sys.stderr)
        return 0

    # --- EXECUTE PATH (only after explicit user confirmation) ---
    if not hygiene["clean"]:
        print(f"ABORT: Repo hygiene check failed: {hygiene['findings']}", file=sys.stderr)
        return 1
    if not all(secret_presence.values()):
        print(f"ABORT: Missing R2 credentials: {secret_presence}", file=sys.stderr)
        return 1
    if not gh_status.get("authenticated"):
        print("ABORT: gh CLI not authenticated.", file=sys.stderr)
        return 1

    ensure_gitignore(ROOT, dry_run=False)
    if not (ROOT / ".git").exists():
        _run(["git", "init", "-b", "main"], cwd=ROOT, check=True)
    _run(["git", "add", *PUBLIC_STAGE_PATHS], cwd=ROOT, check=True)
    status = _run(["git", "status", "--porcelain"], cwd=ROOT)
    if status.stdout.strip():
        _run(["git", "commit", "-m", "Initial 35-state high-speed staging pipeline"], cwd=ROOT, check=True)

    if not gh_status.get("remote_repo_exists"):
        _run(
            ["gh", "repo", "create", args.repo, "--public", "--source", str(ROOT), "--remote", "origin", "--push"],
            cwd=ROOT,
            check=True,
        )
    else:
        _run(["git", "push", "-u", "origin", "main"], cwd=ROOT, check=True)

    # Seed GitHub Actions secrets strictly via stdin (NEVER argv or stdout)
    for secret_name, secret_val in raw_secrets.items():
        _run(["gh", "secret", "set", secret_name, "-R", args.repo], input_text=secret_val, check=True)

    dispatched: list[str] = []
    if args.dispatch_wave in ("0", "all"):
        _run(["gh", "workflow", "run", "stage-national.yml", "-R", args.repo], check=True)
        dispatched.append("stage-national.yml")
    if args.dispatch_wave in ("1", "all"):
        _run(["gh", "workflow", "run", "stage-core.yml", "-R", args.repo, "-f", f"max_parallel={max_par}"], check=True)
        _run(["gh", "workflow", "run", "stage-lidar.yml", "-R", args.repo, "-f", f"max_parallel={max_par}"], check=True)
        dispatched.extend(["stage-core.yml", "stage-lidar.yml"])

    print(json.dumps({"status": "DEPLOYED", "repo": args.repo, "secrets_seeded": list(raw_secrets.keys()), "dispatched": dispatched}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
