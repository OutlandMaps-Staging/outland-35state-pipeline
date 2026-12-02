"""Disk safety guards, 35-state isolation checks, atomic checkpoints, and manifest helpers.

Integrates directly with `pipeline.orchestrator.safety` when present (with an
identical fail-closed fallback so `pipeline.lidar` stays self-contained in tests).
"""

from __future__ import annotations

import datetime
import hashlib
import json
import os
import re
import shutil
import tempfile
from pathlib import Path
from typing import Any, Optional

DEFAULT_MIN_FREE_GB: float = 15.0
BYTES_PER_GIB: int = 1024 ** 3
MAX_LIDAR_BLOCK_BYTES: int = 2_050_000_000  # 1.91 GiB hard cap (split z7 -> z8, NEVER z9)
MIN_LIDAR_BLOCK_BYTES: int = 16_384         # Drop empty/ocean blocks < 16 KiB

try:
    from pipeline.orchestrator.safety import (
        ALLOWED_BUCKETS,
        DEFAULT_STAGING_POLICY,
        EXISTING_15_STATES,
        MIN_FREE_DISK_GIB,
        SAFE_OBJECT_KEY_RE,
        STAGING_BUCKET,
        TARGET_35_STATES,
        DiskSpaceGuardError,
        StagingIsolationError,
        StagingPolicy,
        redact_secrets,
        validate_staging_target,
        validate_state_code,
    )
except ImportError:
    EXISTING_15_STATES = frozenset({
        "mt", "id", "wy", "co", "nm", "ut",
        "wi", "az", "nv", "sd", "ia", "in", "oh", "fl", "va",
    })
    TARGET_35_STATES = frozenset({
        "ak", "al", "ar", "ca", "ct", "de", "ga", "hi", "il", "ks",
        "ky", "la", "ma", "md", "me", "mi", "mn", "mo", "ms", "nc",
        "nd", "ne", "nh", "nj", "ny", "ok", "or", "pa", "ri", "sc",
        "tn", "tx", "vt", "wa", "wv",
    })
    STAGING_BUCKET = "outland-35state-staging"
    ALLOWED_BUCKETS = frozenset({STAGING_BUCKET})
    MIN_FREE_DISK_GIB = DEFAULT_MIN_FREE_GB
    SAFE_OBJECT_KEY_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,127}\.(pmtiles|db|json)$")

    class StagingIsolationError(RuntimeError):
        """Raised when a target bucket, key, or state violates 15-state prod isolation."""

    class DiskSpaceGuardError(RuntimeError):
        """Raised when local free disk space is below the required safety floor."""

    StagingPolicy = None  # type: ignore[assignment]
    DEFAULT_STAGING_POLICY = None  # type: ignore[assignment]

    def validate_state_code(state_code: str, *, allow_national: bool = False) -> str:
        st = (state_code or "").strip().lower()
        if allow_national and st == "national":
            return st
        if st in EXISTING_15_STATES:
            raise StagingIsolationError(f"BLOCKED: state {st!r} is an existing 15-state prod state.")
        if st not in TARGET_35_STATES:
            raise StagingIsolationError(f"BLOCKED: state {st!r} is not in TARGET_35_STATES.")
        return st

    def validate_staging_target(
        bucket: str,
        key: str,
        policy: Any = None,
        operation: str = "write",
    ) -> tuple[str, str]:
        if bucket != STAGING_BUCKET:
            raise StagingIsolationError(f"BLOCKED: bucket {bucket!r} != {STAGING_BUCKET!r}")
        if not key or "\\" in key or ".." in key.split("/") or key.startswith("/") or key.endswith("/"):
            raise StagingIsolationError(f"BLOCKED: unsafe staging key {key!r}")
        if not key.startswith(("national/", "states/", "checkpoints/", "benchmarks/", "tmp/")):
            raise StagingIsolationError(f"BLOCKED: key {key!r} outside allowed staging prefixes")
        parts = key.split("/")
        if parts[0] in ("states", "checkpoints") and len(parts) >= 2:
            validate_state_code(parts[1], allow_national=(parts[0] == "checkpoints"))
        return bucket, key

    def redact_secrets(text: str) -> str:
        text = re.sub(r"([?&](?:sig|st|se|sp|sv|sr|skoid|sktid|skt|ske|sks|skv)=)[^&\s'\"]+", r"\1[REDACTED]", text)
        return text


# Backward-compatible alias retained from Turn-1 scaffold
DiskSpaceError = DiskSpaceGuardError


def utc_now_iso() -> str:
    """Return ISO-8601 UTC timestamp with trailing 'Z' matching docs/manifest_schema.json."""
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def detect_runner_venue() -> str:
    """Return schema-valid runnerVenue ('github_actions' or 'local_windows')."""
    if os.environ.get("GITHUB_ACTIONS", "").lower() == "true":
        return "github_actions"
    return "local_windows"


def get_free_space_bytes(path: Path | str) -> int:
    """Return free bytes available on the filesystem containing path."""
    target = Path(path).resolve()
    probe = target
    while not probe.exists() and probe.parent != probe:
        probe = probe.parent
    usage = shutil.disk_usage(probe)
    return int(usage.free)


def check_disk_free_space(
    path: Path | str,
    min_free_gb: float = DEFAULT_MIN_FREE_GB,
    projected_write_bytes: int = 0,
    cleanup_paths: list[Path] | None = None,
) -> float:
    """Assert that filesystem free space stays >= min_free_gb even after projected_write_bytes.

    If violated and cleanup_paths are provided, deletes those scratch paths first and re-checks.
    Returns current free GiB on success; raises DiskSpaceGuardError otherwise.
    """
    free_bytes = get_free_space_bytes(path)
    min_free_bytes = int(float(min_free_gb) * BYTES_PER_GIB)
    remaining_after = free_bytes - max(0, int(projected_write_bytes))
    if remaining_after < min_free_bytes and cleanup_paths:
        for cp in cleanup_paths:
            try:
                if cp.is_dir():
                    shutil.rmtree(cp, ignore_errors=True)
                elif cp.exists():
                    cp.unlink(missing_ok=True)
            except OSError:
                pass
        free_bytes = get_free_space_bytes(path)
        remaining_after = free_bytes - max(0, int(projected_write_bytes))

    free_gib = free_bytes / BYTES_PER_GIB
    if remaining_after < min_free_bytes:
        rem_gib = remaining_after / BYTES_PER_GIB
        raise DiskSpaceGuardError(
            f"Disk safety guard triggered at {path}: free={free_gib:.2f} GiB, "
            f"projected_after={rem_gib:.2f} GiB < required floor {min_free_gb:.2f} GiB"
        )
    return free_gib


class ManagedTempDir:
    """Context manager creating a temp directory with pre-check and guaranteed cleanup."""

    def __init__(
        self,
        prefix: str = "outland_lidar_",
        base_dir: Optional[Path | str] = None,
        min_free_gb: float = DEFAULT_MIN_FREE_GB,
        projected_write_bytes: int = 0,
    ) -> None:
        self.prefix = prefix
        self.base_dir = Path(base_dir) if base_dir is not None else None
        self.min_free_gb = min_free_gb
        self.projected_write_bytes = projected_write_bytes
        self.path: Optional[Path] = None

    def __enter__(self) -> Path:
        root = self.base_dir or Path(tempfile.gettempdir())
        root.mkdir(parents=True, exist_ok=True)
        check_disk_free_space(
            root,
            min_free_gb=self.min_free_gb,
            projected_write_bytes=self.projected_write_bytes,
        )
        self.path = Path(tempfile.mkdtemp(prefix=self.prefix, dir=str(root)))
        return self.path

    def __exit__(self, exc_type, exc, tb) -> None:
        if self.path is not None and self.path.exists():
            shutil.rmtree(self.path, ignore_errors=True)
        self.path = None


def compute_sha256(path: Path | str, chunk_size: int = 4 * 1024 * 1024) -> str:
    """Stream-compute lowercase SHA-256 hex digest of a file."""
    h = hashlib.sha256()
    with Path(path).open("rb") as fh:
        while True:
            chunk = fh.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def build_shard_checkpoint(
    *,
    shard_id: str,
    state_code: str,
    layer_type: str,
    status: str,
    r2_key: Optional[str] = None,
    size_bytes: Optional[int] = None,
    sha256: Optional[str] = None,
    elapsed_sec: Optional[float] = None,
    throughput_tiles_per_sec: Optional[float] = None,
    throughput_mb_per_sec: Optional[float] = None,
    region_id: Optional[str] = None,
    part_index: Optional[int] = None,
    part_total: Optional[int] = None,
    error_message: Optional[str] = None,
) -> dict[str, Any]:
    """Construct a schema-valid ShardCheckpoint matching docs/manifest_schema.json."""
    st = validate_state_code(state_code, allow_national=True)
    if r2_key is not None:
        validate_staging_target(STAGING_BUCKET, r2_key, operation="write")
    return {
        "manifestKind": "shard_checkpoint",
        "schemaVersion": "1.0.0",
        "shardId": shard_id,
        "stateCode": st,
        "regionId": region_id,
        "layerType": layer_type,
        "partIndex": part_index,
        "partTotal": part_total,
        "status": status,
        "r2Key": r2_key,
        "sizeBytes": int(size_bytes) if size_bytes is not None else None,
        "sha256": sha256,
        "elapsedSec": round(float(elapsed_sec), 3) if elapsed_sec is not None else None,
        "throughputTilesPerSec": round(float(throughput_tiles_per_sec), 3) if throughput_tiles_per_sec is not None else None,
        "throughputMbPerSec": round(float(throughput_mb_per_sec), 3) if throughput_mb_per_sec is not None else None,
        "runnerVenue": detect_runner_venue(),
        "errorMessage": redact_secrets(str(error_message))[:500] if error_message else None,
        "updatedAtUtc": utc_now_iso(),
    }


def build_artifact_record(
    *,
    state_code: str,
    layer_type: str,
    filename: str,
    r2_key: str,
    size_bytes: int,
    sha256: str,
    bbox: list[float],
    zoom_range: tuple[int, int],
    tile_count: int,
    elevation_stats: dict[str, Any],
    provider: str,
    source_type: str,
    source_urls: list[str],
    license_name: str,
    block_key: Optional[str] = None,
    verification_status: str = "verified_local",
    notes: Optional[str] = None,
) -> dict[str, Any]:
    """Construct a schema-valid ArtifactRecord matching docs/manifest_schema.json."""
    st = validate_state_code(state_code, allow_national=False)
    validate_staging_target(STAGING_BUCKET, r2_key, operation="write")
    if not SAFE_OBJECT_KEY_RE.match(filename):
        raise StagingIsolationError(f"Filename violates SAFE_OBJECT_KEY_RE: {filename!r}")
    now = utc_now_iso()
    artifact_id = Path(filename).stem.lower()
    is_png = elevation_stats.get("encoding") == "terrarium_rgb_png"
    fmt = "pmtiles_png_terrarium" if is_png else "pmtiles_webp_lossless_terrarium"
    comp = "png" if is_png else "webp_lossless_vp8l"
    return {
        "artifactId": artifact_id,
        "stateCode": st,
        "regionId": None,
        "blockKey": block_key,
        "layerType": layer_type,
        "format": fmt,
        "dropInReady": r2_key.startswith(f"states/{st}/ready/"),
        "r2Bucket": STAGING_BUCKET,
        "r2Key": r2_key,
        "filename": filename,
        "sizeBytes": int(size_bytes),
        "sha256": sha256,
        "bbox": [round(float(v), 6) for v in bbox],
        "crs": "EPSG:3857",
        "verticalDatum": elevation_stats.get("verticalDatum", "NAVD88"),
        "zoomRange": {"minZoom": int(zoom_range[0]), "maxZoom": int(zoom_range[1])},
        "tileCount": int(tile_count),
        "featureCount": None,
        "vectorLayers": None,
        "rasterStats": {
            "tilePixels": int(elevation_stats.get("tilePixels", 512)),
            "compression": comp,
            "webpQuality": None,
            "channels": 3,
            "partIndex": None,
            "partTotal": None,
            "nodataOmittedTiles": 0,
            "httpErrorTiles": 0,
        },
        "elevationStats": elevation_stats,
        "pmtilesVerified": True,
        "provenance": {
            "provider": provider,
            "sourceType": source_type,
            "urls": source_urls[:20],
            "license": license_name,
            "datasetVersion": None,
            "acquisitionYears": [],
            "fetchedAtUtc": now,
            "notes": notes,
        },
        "verificationStatus": verification_status,
        "verifiedAtUtc": now if verification_status in ("verified_local", "verified_r2") else None,
        "createdAtUtc": now,
    }


class CheckpointStore:
    """Atomic local JSON checkpoint ledger + per-shard ShardCheckpoint files."""

    def __init__(self, path: Path | str) -> None:
        self.path = Path(path)
        self.data: dict[str, Any] = self._load()

    def _load(self) -> dict[str, Any]:
        if self.path.exists():
            try:
                loaded = json.loads(self.path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    loaded.setdefault("completed", {})
                    loaded.setdefault("failed", {})
                    return loaded
            except (json.JSONDecodeError, OSError):
                pass
        return {
            "schemaVersion": "1.0.0",
            "updatedAt": None,
            "completed": {},
            "failed": {},
        }

    def is_completed(self, shard_id: str) -> bool:
        return shard_id in self.data.get("completed", {})

    def get_completed(self, shard_id: str) -> Optional[dict[str, Any]]:
        val = self.data.get("completed", {}).get(shard_id)
        return val if isinstance(val, dict) else None

    def mark_completed(self, shard_id: str, meta: dict[str, Any]) -> None:
        self.data.setdefault("completed", {})[shard_id] = {
            **meta,
            "completedAt": utc_now_iso(),
        }
        self.data.get("failed", {}).pop(shard_id, None)
        self.save()

    def mark_failed(self, shard_id: str, error: str) -> None:
        self.data.setdefault("failed", {})[shard_id] = {
            "error": redact_secrets(str(error))[:500],
            "failedAt": utc_now_iso(),
        }
        self.save()

    def save(self) -> None:
        self.data["updatedAt"] = utc_now_iso()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(f"{self.path.name}.{os.getpid()}.tmp")
        tmp.write_text(json.dumps(self.data, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        tmp.replace(self.path)


def write_shard_checkpoint_file(checkpoint_dir: Path, checkpoint: dict[str, Any]) -> Path:
    """Atomically persist a standalone schema-valid ShardCheckpoint JSON file."""
    checkpoint_dir.mkdir(parents=True, exist_ok=True)
    out = checkpoint_dir / f"{checkpoint['shardId']}.json"
    tmp = out.with_name(f"{out.name}.{os.getpid()}.tmp")
    tmp.write_text(json.dumps(checkpoint, indent=2) + "\n", encoding="utf-8")
    tmp.replace(out)
    return out
