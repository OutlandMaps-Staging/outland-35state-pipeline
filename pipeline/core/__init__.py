"""Outland Maps 35-State Fast Pipeline — Core & Vector Acquisition Engine (`pipeline.core`).

Public exports per locked `docs/ARCHITECTURE.md` §5.1:
- `fetch_national(...)`
- `build_state_core(...)`
- `CoreConfig`
- `probe_capabilities()`
"""

from .config import (
    CoreConfig,
    DiskSpaceError,
    DiskSpaceGuardError,
    StagingIsolationError,
    probe_capabilities,
)
from .national_bulk import fetch_national, fetch_national_async
from .state_harvester import build_state_core, build_state_core_async

__version__ = "1.0.0"

__all__ = [
    "CoreConfig",
    "DiskSpaceError",
    "DiskSpaceGuardError",
    "StagingIsolationError",
    "build_state_core",
    "build_state_core_async",
    "fetch_national",
    "fetch_national_async",
    "probe_capabilities",
]
