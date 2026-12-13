#!/usr/bin/env python3
"""Fast parallel 5-minute speed & runner health check for Outland 35-state pipeline."""
from __future__ import annotations

import concurrent.futures
import subprocess
from datetime import datetime, timezone

import requests

REPOS = [
    "OutlandMaps-Staging/outland-35state-pipeline",
    "Owlshour/outland-35state-pipeline",
]


def main() -> None:
    d = requests.get("http://127.0.0.1:8787/api/live", timeout=10).json()
    h = d["hero"]
    print(f"SPEED 5m:  {h['speed_5m_mb_s']:.2f} MB/s ({h['speed_5m_gib_hr']:.1f} GiB/hr, +{h['bytes_last_5m_mib']:.1f} MiB, {h['objs_last_5m']} objs)")
    print(f"SPEED 15m: {h['rolling_mb_s']:.2f} MB/s (+{h['bytes_last_15m_mib']:.1f} MiB, {h['objs_last_15m']} objs) | 1h: +{h['bytes_last_60m_gib']:.2f} GiB")
    print(f"TOTAL:     {h['staged_gib']:.2f} / {h['target_gib']:.1f} GiB ({h['bytes_pct']:.2f}%) | objs={h['total_objects']}")
    print("5m bars:  ", [(b["label"], b["mb_s"], b["mib"], b["objs"]) for b in h.get("speed_5m_buckets", [])])

    tok = subprocess.check_output(["gh", "auth", "token"], text=True).strip()
    hdr = {"Authorization": f"Bearer {tok}", "Accept": "application/vnd.github+json"}
    now = datetime.now(timezone.utc)

    active_runs: list[tuple[str, dict]] = []
    for repo in REPOS:
        runs = requests.get(
            f"https://api.github.com/repos/{repo}/actions/runs?per_page=50&exclude_pull_requests=true",
            headers=hdr,
            timeout=15,
        ).json().get("workflow_runs", [])
        for r in runs:
            if r.get("status") != "completed":
                active_runs.append((repo, r))

    def fetch_jobs(item: tuple[str, dict]):
        repo, r = item
        jobs = requests.get(
            f"https://api.github.com/repos/{repo}/actions/runs/{r['id']}/jobs?per_page=100",
            headers=hdr,
            timeout=15,
        ).json().get("jobs", [])
        return repo, r, jobs

    per_repo = {repo: [0, 0] for repo in REPOS}
    by_sha: dict[str, int] = {}
    long_jobs: list[tuple] = []
    recent_fails: list[tuple] = []

    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
        for repo, r, jobs in ex.map(fetch_jobs, active_runs):
            sha = r["head_sha"][:7]
            for j in jobs:
                st = j.get("status")
                if st == "in_progress":
                    per_repo[repo][0] += 1
                    by_sha[sha] = by_sha.get(sha, 0) + 1
                    if j.get("started_at"):
                        t0 = datetime.fromisoformat(j["started_at"].replace("Z", "+00:00"))
                        mins = (now - t0).total_seconds() / 60.0
                        if mins >= 120:
                            long_jobs.append((repo.split("/")[0], r["id"], sha, r["display_title"], j["name"], round(mins, 1)))
                elif st in ("queued", "waiting", "pending"):
                    per_repo[repo][1] += 1
                elif j.get("conclusion") == "failure" and j.get("completed_at"):
                    t1 = datetime.fromisoformat(j["completed_at"].replace("Z", "+00:00"))
                    if (now - t1).total_seconds() <= 900:
                        recent_fails.append((repo.split("/")[0], r["id"], sha, r["display_title"], j["id"], j["name"], j["completed_at"]))

    tot_r = sum(v[0] for v in per_repo.values())
    tot_q = sum(v[1] for v in per_repo.values())
    for repo, (rr, qq) in per_repo.items():
        print(f"REPO {repo.split('/')[0]:19s}: {rr} running, {qq} queued")
    print(f"TOTAL RUNNERS: {tot_r}/40 running, {tot_q} queued | by_sha={by_sha}")
    if long_jobs:
        print("LONG JOBS (>=120m):")
        for x in sorted(long_jobs, key=lambda y: -y[5]):
            print(" ", x)
    if recent_fails:
        print("RECENT FAILS (<=15m):")
        for x in recent_fails:
            print(" ", x)


if __name__ == "__main__":
    main()
