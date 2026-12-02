"""Distributed Orchestrator & Cloud/R2 Sync package for Outland Maps 35-state pipeline.

Modules:
- safety: Hard-enforced 15-state production isolation, staging bucket/prefix
  allowlist (`outland-35state-staging`), local disk free-space floor (>= 15 GiB),
  and secret/SAS redaction.
- r2_sync: Zero-disk-overflow streaming uploader (64 MiB multipart, SHA-256
  metadata + HEAD verification + immediate local temp cleanup) and schema-valid
  manifest/checkpoint publisher.
- orchestrator: Master 35-state multi-wave parallel job dispatcher with live
  GitHub Actions slot awareness, backoff retries, and real-time MB/s + ETA.
"""

from __future__ import annotations

import importlib
from typing import Any

__all__ = [
    "safety",
    "r2_sync",
    "orchestrator",
]


def __getattr__(name: str) -> Any:
    if name in __all__:
        return importlib.import_module(f"{__name__}.{name}")
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
