#!/usr/bin/env python3
"""Measure local baseline hardware, disk, tooling, and network throughput.

Writes results to runs/baseline_env.json (never logs secrets).
"""
from __future__ import annotations

import importlib
import json
import os
import platform
import shutil
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT_PATH = ROOT / "runs" / "baseline_env.json"

PYTHON_PACKAGES = [
    "boto3",
    "requests",
    "aiohttp",
    "httpx",
    "rasterio",
    "shapely",
    "pyproj",
    "geopandas",
    "duckdb",
    "pyarrow",
    "PIL",
    "numpy",
    "pmtiles",
    "mercantile",
    "scipy",
    "fiona",
    "osgeo",
    "pyogrio",
    "pystac_client",
    "planetary_computer",
    "pytest",
    "zstandard",
    "orjson",
    "tqdm",
]

CLI_TOOLS = [
    "python",
    "pip",
    "git",
    "gh",
    "rclone",
    "aws",
    "wrangler",
    "curl",
    "gdalinfo",
    "gdalwarp",
    "ogr2ogr",
    "tippecanoe",
    "pmtiles",
    "osmium",
    "aria2c",
    "docker",
    "wsl",
]


def probe_network() -> dict:
    results: dict = {}
    # Download 50 MB from Cloudflare speed endpoint
    dl_bytes = 50_000_000
    try:
        req = urllib.request.Request(
            f"https://speed.cloudflare.com/__down?bytes={dl_bytes}",
            headers={"User-Agent": "outland-35state-baseline/1.0"},
        )
        t0 = time.perf_counter()
        with urllib.request.urlopen(req, timeout=45) as resp:
            data = resp.read()
        dt = time.perf_counter() - t0
        actual = len(data)
        results["download"] = {
            "bytes": actual,
            "seconds": round(dt, 3),
            "mib_per_s": round((actual / (1024 * 1024)) / dt, 2),
            "mbps": round((actual * 8) / (dt * 1e6), 1),
            "gb_per_hour": round((actual / (1024**3)) / (dt / 3600.0), 1),
        }
    except Exception as exc:
        results["download"] = {"error": str(exc)}

    # Upload 10 MB to Cloudflare speed endpoint
    ul_bytes = 10_000_000
    try:
        payload = b"0" * ul_bytes
        req = urllib.request.Request(
            "https://speed.cloudflare.com/__up",
            data=payload,
            method="POST",
            headers={
                "User-Agent": "outland-35state-baseline/1.0",
                "Content-Type": "application/octet-stream",
            },
        )
        t0 = time.perf_counter()
        with urllib.request.urlopen(req, timeout=45) as resp:
            resp.read()
        dt = time.perf_counter() - t0
        results["upload"] = {
            "bytes": ul_bytes,
            "seconds": round(dt, 3),
            "mib_per_s": round((ul_bytes / (1024 * 1024)) / dt, 2),
            "mbps": round((ul_bytes * 8) / (dt * 1e6), 1),
            "gb_per_hour": round((ul_bytes / (1024**3)) / (dt / 3600.0), 2),
        }
    except Exception as exc:
        results["upload"] = {"error": str(exc)}

    return results


def main() -> int:
    disk = shutil.disk_usage("C:\\" if os.name == "nt" else "/")
    py_pkgs = {}
    for pkg in PYTHON_PACKAGES:
        try:
            mod = importlib.import_module(pkg)
            py_pkgs[pkg] = getattr(mod, "__version__", "installed")
        except Exception:
            py_pkgs[pkg] = None

    cli = {cmd: shutil.which(cmd) for cmd in CLI_TOOLS}

    report = {
        "measured_at": datetime.now(timezone.utc).isoformat(),
        "platform": {
            "system": platform.system(),
            "release": platform.release(),
            "machine": platform.machine(),
            "processor": platform.processor(),
            "cpu_count_logical": os.cpu_count(),
            "python_version": sys.version.split()[0],
        },
        "disk_c": {
            "total_gb": round(disk.total / (1024**3), 2),
            "used_gb": round(disk.used / (1024**3), 2),
            "free_gb": round(disk.free / (1024**3), 2),
            "min_free_guard_gb": 15.0,
            "usable_scratch_gb": round(max(0.0, disk.free / (1024**3) - 15.0), 2),
        },
        "network_baseline": probe_network(),
        "cli_tools": cli,
        "python_packages": py_pkgs,
    }

    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUT_PATH.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
