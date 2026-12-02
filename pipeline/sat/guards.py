"""Safety, disk-space, temp-cleanup, state-isolation, and license guards for `pipeline/sat/`.

Integrates directly with `pipeline.orchestrator.safety` (locked in `docs/ARCHITECTURE.md` §2.2 & §2.3)
and adds satellite-specific source/license guards (blocking requester-pays AWS NAIP buckets,
Maxar NextView Hawaii layers, and Alaska SPOT/SDMI layers).
"""

from __future__ import annotations

import os
import re
import shutil
import tempfile
from contextlib import contextmanager
from pathlib import Path
from typing import Iterable, Iterator

from pipeline.orchestrator.safety import (
    ALLOWED_BUCKETS,
    ALLOWED_PREFIXES,
    DEFAULT_STAGING_POLICY,
    EXISTING_15_STATES,
    MIN_FREE_DISK_BYTES,
    MIN_FREE_DISK_GIB,
    SAFE_OBJECT_KEY_RE,
    STAGING_BUCKET,
    TARGET_35_STATES,
    DiskSpaceGuardError,
    StagingIsolationError,
    StagingPolicy,
    check_disk_space,
    get_free_disk_bytes,
    redact_secrets,
    validate_staging_target,
    validate_state_code,
)

# Forbidden imagery sources: HTTP 403 RequesterPays AWS buckets & commercial EULA layers.
FORBIDDEN_IMAGERY_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "AWS NAIP RequesterPays bucket (HTTP 403)",
        re.compile(r"(?i)(?:s3://|https?://)(?:naip-(?:analytic|visualization|source))(?:\.|/)"),
    ),
    (
        "AWS Sentinel-2 JP2 RequesterPays bucket (use free https://sentinel-cogs.s3.us-west-2.amazonaws.com/ COGs)",
        re.compile(r"(?i)(?:s3://|https?://)sentinel-s2-l2a(?:\.|/)"),
    ),
    (
        "Hawaii Maxar/DigitalGlobe NextView commercial EULA imagery",
        re.compile(r"(?i)geodata\.hawaii\.gov.*(?:Vivid_2022|Vivid_2020|WV2_2018)"),
    ),
    (
        "Alaska SDMI BDL (unreachable + commercially licensed SPOT imagery)",
        re.compile(r"(?i)gis\.dnr\.alaska\.gov/terrapixel/cubeserv/OIM_BDL"),
    ),
    (
        "NOAA CoastalImagery token-gated endpoint (HTTP 499)",
        re.compile(r"(?i)coast\.noaa\.gov/.*CoastalImagery"),
    ),
)

LEGACY_IMAGESERVER_RE = re.compile(
    r"(?i)imagery\.nationalmap\.gov/.*USGSNAIPPlus/ImageServer"
)


class ForbiddenImagerySourceError(RuntimeError):
    """Raised when a forbidden requester-pays, commercial EULA, or deprecated source is requested."""


def assert_allowed_imagery_source(
    url: str,
    *,
    allow_legacy_imageserver: bool = False,
) -> str:
    """Verify that an imagery URL does not violate requester-pays or commercial EULA policies."""
    u = (url or "").strip()
    if not u:
        raise ForbiddenImagerySourceError("Imagery URL must be non-empty.")
    for reason, pat in FORBIDDEN_IMAGERY_PATTERNS:
        if pat.search(u):
            raise ForbiddenImagerySourceError(
                f"BLOCKED imagery URL ({reason}): {redact_secrets(u)}"
            )
    if not allow_legacy_imageserver and LEGACY_IMAGESERVER_RE.search(u):
        raise ForbiddenImagerySourceError(
            "BLOCKED deprecated slow USGSNAIPPlus/ImageServer for bulk acquisition "
            "(pass allow_legacy_imageserver=True only inside legacy benchmarks or tiny HRO fallback)."
        )
    return u


def enforce_disk_floor(
    path: str | Path,
    *,
    min_free_gb: float = MIN_FREE_DISK_GIB,
    required_extra_bytes: int = 0,
    cleanup_paths: Iterable[str | Path] = (),
) -> int:
    """Enforce disk free-space floor (default >= 15.0 GiB), cleaning up scratch before aborting."""
    min_free_bytes = int(max(0.0, float(min_free_gb)) * (1024 ** 3))
    return check_disk_space(
        path=path,
        required_extra_bytes=required_extra_bytes,
        min_free_bytes=min_free_bytes,
        cleanup_paths=cleanup_paths,
    )


def validate_sat_r2_key(state_code: str, filename: str, *, bucket: str = STAGING_BUCKET) -> tuple[str, str]:
    """Validate that a satellite artifact targets ONLY outland-35state-staging/states/{st}/ready/{filename}."""
    st = validate_state_code(state_code, allow_national=False)
    key = f"states/{st}/ready/{filename}"
    return validate_staging_target(bucket, key, policy=DEFAULT_STAGING_POLICY, operation="write")


def validate_sat_checkpoint_key(state_code: str, shard_id: str, *, bucket: str = STAGING_BUCKET) -> tuple[str, str]:
    """Validate that a satellite checkpoint targets ONLY outland-35state-staging/checkpoints/{st}/{shard_id}.json."""
    st = validate_state_code(state_code, allow_national=False)
    key = f"checkpoints/{st}/{shard_id}.json"
    return validate_staging_target(bucket, key, policy=DEFAULT_STAGING_POLICY, operation="write")


def validate_sat_smoke_tmp_key(state_code: str, filename: str, *, bucket: str = STAGING_BUCKET) -> tuple[str, str]:
    """Validate that truncated smoke-cap artifacts target ONLY ephemeral tmp/smoke/{st}/{filename}."""
    st = validate_state_code(state_code, allow_national=False)
    key = f"tmp/smoke/{st}/{filename}"
    return validate_staging_target(bucket, key, policy=DEFAULT_STAGING_POLICY, operation="write")


@contextmanager
def managed_temp_dir(
    base_dir: str | Path | None = None,
    *,
    prefix: str = "outland_sat_",
    min_free_gb: float = MIN_FREE_DISK_GIB,
    required_extra_bytes: int = 0,
) -> Iterator[Path]:
    """Create a temporary directory guarded by the disk-space floor and guaranteed to be deleted."""
    root = Path(base_dir).resolve() if base_dir else Path(tempfile.gettempdir()).resolve()
    root.mkdir(parents=True, exist_ok=True)
    enforce_disk_floor(root, min_free_gb=min_free_gb, required_extra_bytes=required_extra_bytes)
    td = Path(tempfile.mkdtemp(prefix=prefix, dir=str(root)))
    try:
        yield td
    finally:
        shutil.rmtree(td, ignore_errors=True)


def safe_unlink(path: str | Path | None) -> None:
    """Best-effort immediate file/directory deletion for strict disk hygiene."""
    if path is None:
        return
    p = Path(path)
    try:
        if p.is_file() or p.is_symlink():
            p.unlink(missing_ok=True)
        elif p.is_dir():
            shutil.rmtree(p, ignore_errors=True)
    except OSError:
        pass


def detect_runner_venue() -> str:
    """Identify execution venue matching manifest_schema.json#/$defs/ShardCheckpoint.runnerVenue."""
    if os.environ.get("GITHUB_ACTIONS", "").lower() == "true":
        return "github_actions"
    return "local_windows"


__all__ = [
    "ALLOWED_BUCKETS",
    "ALLOWED_PREFIXES",
    "DEFAULT_STAGING_POLICY",
    "EXISTING_15_STATES",
    "FORBIDDEN_IMAGERY_PATTERNS",
    "MIN_FREE_DISK_BYTES",
    "MIN_FREE_DISK_GIB",
    "SAFE_OBJECT_KEY_RE",
    "STAGING_BUCKET",
    "TARGET_35_STATES",
    "DiskSpaceGuardError",
    "ForbiddenImagerySourceError",
    "StagingIsolationError",
    "StagingPolicy",
    "assert_allowed_imagery_source",
    "check_disk_space",
    "detect_runner_venue",
    "enforce_disk_floor",
    "get_free_disk_bytes",
    "managed_temp_dir",
    "redact_secrets",
    "safe_unlink",
    "validate_sat_checkpoint_key",
    "validate_sat_r2_key",
    "validate_sat_smoke_tmp_key",
    "validate_staging_target",
    "validate_state_code",
]
