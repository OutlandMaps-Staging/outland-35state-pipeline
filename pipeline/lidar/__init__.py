"""Outland Maps 35-State High-Speed LiDAR & USGS 3DEP Terrain Acquisition Engine.

Owned by eng-lidar. Strictly isolated to pipeline/lidar/.
Implements the locked contract in docs/ARCHITECTURE.md §3.4 & §5.3.
"""

from __future__ import annotations

__version__ = "1.0.0"

from .guards import (
    DEFAULT_MIN_FREE_GB,
    MAX_LIDAR_BLOCK_BYTES,
    MIN_LIDAR_BLOCK_BYTES,
    CheckpointStore,
    DiskSpaceError,
    DiskSpaceGuardError,
    ManagedTempDir,
    StagingIsolationError,
    check_disk_free_space,
    compute_sha256,
)
from .terrarium import (
    TERRARIUM_OFFSET,
    DirectTerrariumPMTilesWriter,
    decode_terrarium_bytes,
    decode_terrarium_rgb,
    encode_terrarium_png,
    encode_terrarium_rgb,
    encode_terrarium_webp,
    is_lossless_webp,
    validate_elevation_grid,
    verify_terrarium_pmtiles,
)

_LAZY_ENGINE_EXPORTS = frozenset({
    "plan_state_lidar",
    "build_terrain_base",
    "build_terrain_hd",
    "run_benchmark",
})


def __getattr__(name: str):
    """Lazily expose engine entrypoints so `python -m pipeline.lidar.engine` emits zero runpy warning."""
    if name in _LAZY_ENGINE_EXPORTS:
        from . import engine
        return getattr(engine, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted(set(globals()) | _LAZY_ENGINE_EXPORTS)


__all__ = [
    "__version__",
    "plan_state_lidar",
    "build_terrain_base",
    "build_terrain_hd",
    "run_benchmark",
    "DEFAULT_MIN_FREE_GB",
    "MAX_LIDAR_BLOCK_BYTES",
    "MIN_LIDAR_BLOCK_BYTES",
    "CheckpointStore",
    "DiskSpaceError",
    "DiskSpaceGuardError",
    "ManagedTempDir",
    "StagingIsolationError",
    "check_disk_free_space",
    "compute_sha256",
    "TERRARIUM_OFFSET",
    "DirectTerrariumPMTilesWriter",
    "decode_terrarium_bytes",
    "decode_terrarium_rgb",
    "encode_terrarium_png",
    "encode_terrarium_rgb",
    "encode_terrarium_webp",
    "is_lossless_webp",
    "validate_elevation_grid",
    "verify_terrarium_pmtiles",
]
