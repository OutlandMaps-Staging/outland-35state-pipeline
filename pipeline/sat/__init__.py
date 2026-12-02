"""Outland Maps 35-State High-Speed HD Satellite Acquisition Engine (`pipeline/sat/`).

Required public exports per locked `docs/ARCHITECTURE.md` §5.2:
  - `plan_state_sat`
  - `build_sat_part`
  - `DirectPMTilesWriter`
"""

from pipeline.sat.benchmark_sat import run_sat_benchmark
from pipeline.sat.cog_engine import build_sat_part, downsample_2x2_masked, plan_state_sat
from pipeline.sat.guards import (
    DiskSpaceGuardError,
    ForbiddenImagerySourceError,
    StagingIsolationError,
    assert_allowed_imagery_source,
    enforce_disk_floor,
    validate_sat_checkpoint_key,
    validate_sat_r2_key,
)
from pipeline.sat.pmtiles_stream import DirectPMTilesWriter, PMTilesWriteResult, verify_sat_pmtiles
from pipeline.sat.sources import resolve_imagery_route

__version__ = "1.0.0"

__all__ = [
    "DirectPMTilesWriter",
    "DiskSpaceGuardError",
    "ForbiddenImagerySourceError",
    "PMTilesWriteResult",
    "StagingIsolationError",
    "__version__",
    "assert_allowed_imagery_source",
    "build_sat_part",
    "downsample_2x2_masked",
    "enforce_disk_floor",
    "plan_state_sat",
    "resolve_imagery_route",
    "run_sat_benchmark",
    "validate_sat_checkpoint_key",
    "validate_sat_r2_key",
    "verify_sat_pmtiles",
]
