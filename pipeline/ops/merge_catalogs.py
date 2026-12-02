#!/usr/bin/env python3
"""Merge and validate the 5 scout cohort JSON files into catalog/registry_35states.json.

Strict invariants enforced:
1. Exact 35 target states present (no missing states, no duplicates across cohorts).
2. ZERO overlap with the 15 existing Outland Maps states.
3. Validated schema fields (name, agency, unitLabel, bbox, regions, seedPlaces, URLs).
4. Clean handling of Alaska antimeridian / multi-part bboxes.
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
CATALOG_DIR = ROOT / "catalog"
DEFAULT_OUTPUT = CATALOG_DIR / "registry_35states.json"

EXISTING_15_STATES = frozenset({
    "mt", "id", "wy", "co", "ut", "nm",
    "wi", "az", "nv", "sd", "ia", "in", "oh", "fl", "va",
})

TARGET_35_STATES = frozenset({
    # West / Pacific / Plains-West (7)
    "ak", "ca", "hi", "nd", "ne", "or", "wa",
    # South-Central / Plains (7)
    "ar", "ks", "la", "mo", "ms", "ok", "tx",
    # Midwest / Appalachia (7)
    "il", "ky", "mi", "mn", "pa", "tn", "wv",
    # Southeast / Mid-Atlantic (7)
    "al", "de", "ga", "md", "nc", "nj", "sc",
    # Northeast / New England (7)
    "ct", "ma", "me", "nh", "ny", "ri", "vt",
})

assert len(EXISTING_15_STATES) == 15
assert len(TARGET_35_STATES) == 35
assert EXISTING_15_STATES.isdisjoint(TARGET_35_STATES)

EXPECTED_COHORTS = [
    ("west", "cohort_west.json", {"ak", "ca", "hi", "nd", "ne", "or", "wa"}),
    ("southcentral", "cohort_southcentral.json", {"ar", "ks", "la", "mo", "ms", "ok", "tx"}),
    ("midwest", "cohort_midwest.json", {"il", "ky", "mi", "mn", "pa", "tn", "wv"}),
    ("southeast", "cohort_southeast.json", {"al", "de", "ga", "md", "nc", "nj", "sc"}),
    ("northeast", "cohort_northeast.json", {"ct", "ma", "me", "nh", "ny", "ri", "vt"}),
]

REQUIRED_STATE_FIELDS = ("name", "agency", "unitLabel", "bbox", "regions", "seedPlaces")


def _extract_state_map(raw: Any, source_name: str) -> dict[str, dict[str, Any]]:
    """Support either top-level {state_code: {...}} or wrapped {'states': {...}}."""
    if not isinstance(raw, dict):
        raise ValueError(f"{source_name}: top-level JSON must be an object")

    candidate = raw.get("states") if isinstance(raw.get("states"), dict) else raw
    out: dict[str, dict[str, Any]] = {}
    for k, v in candidate.items():
        if k.startswith("_") or k in {"metadata", "meta", "cohort", "generated_at", "schema_version", "notes", "summary"}:
            continue
        code = k.strip().lower()
        if len(code) == 2 and code.isalpha() and isinstance(v, dict):
            out[code] = v
    return out


def _validate_bbox(bbox: Any, label: str, allow_antimeridian: bool = False) -> list[str]:
    errs: list[str] = []
    if not isinstance(bbox, list) or len(bbox) != 4:
        return [f"{label}: bbox must be a 4-element list [minLon, minLat, maxLon, maxLat]"]
    try:
        min_lon, min_lat, max_lon, max_lat = [float(x) for x in bbox]
    except (TypeError, ValueError):
        return [f"{label}: bbox contains non-numeric coordinates"]

    if not (-180.0 <= min_lon <= 180.0 and -180.0 <= max_lon <= 180.0):
        # Allow extended longitude (e.g. -190 or +190) only for antimeridian Alaska if documented
        if not (allow_antimeridian and -195.0 <= min_lon <= 195.0 and -195.0 <= max_lon <= 195.0):
            errs.append(f"{label}: longitude out of bounds ({min_lon}, {max_lon})")
    if not (-90.0 <= min_lat < max_lat <= 90.0):
        errs.append(f"{label}: latitude invalid ({min_lat}, {max_lat})")
    if not allow_antimeridian and min_lon >= max_lon:
        errs.append(f"{label}: min_lon ({min_lon}) >= max_lon ({max_lon})")
    return errs


def _validate_state(code: str, entry: dict[str, Any], cohort_name: str) -> tuple[list[str], list[str]]:
    errors: list[str] = []
    warnings: list[str] = []
    allow_am = code == "ak"

    for field in REQUIRED_STATE_FIELDS:
        if field not in entry or entry[field] is None:
            errors.append(f"{code}: missing required field '{field}'")

    if "bbox" in entry:
        errors.extend(_validate_bbox(entry["bbox"], f"{code}.bbox", allow_antimeridian=allow_am))

    regions = entry.get("regions")
    if isinstance(regions, list):
        if len(regions) == 0:
            errors.append(f"{code}: regions list is empty")
        seen_rids = set()
        for idx, reg in enumerate(regions):
            if not isinstance(reg, dict):
                errors.append(f"{code}.regions[{idx}]: must be an object")
                continue
            rid = reg.get("id")
            if not rid:
                errors.append(f"{code}.regions[{idx}]: missing 'id'")
            elif rid in seen_rids:
                errors.append(f"{code}.regions: duplicate region id '{rid}'")
            else:
                seen_rids.add(rid)
            if "bbox" in reg:
                errors.extend(_validate_bbox(reg["bbox"], f"{code}.regions[{rid or idx}].bbox", allow_antimeridian=allow_am))
            else:
                errors.append(f"{code}.regions[{rid or idx}]: missing 'bbox'")

    seed_places = entry.get("seedPlaces")
    if isinstance(seed_places, list) and len(seed_places) == 0:
        warnings.append(f"{code}: seedPlaces is empty")

    # Check source coverage (informational warnings if gaps exist)
    has_parcel = bool(entry.get("bulkParcelUrl") or entry.get("parcelUrls"))
    has_gmu = bool(entry.get("bulkGmuUrl") or entry.get("gmuUrl"))
    has_pub = bool(entry.get("bulkPublicLandUrls") or entry.get("publicLandUrls"))
    if not has_parcel:
        warnings.append(f"{code}: no parcel source (bulkParcelUrl or parcelUrls) — check notes")
    if not has_gmu:
        warnings.append(f"{code}: no GMU/hunt unit source (bulkGmuUrl or gmuUrl)")
    if not has_pub:
        warnings.append(f"{code}: no state-specific publicLandUrls (will rely on national PAD-US)")

    entry.setdefault("cohort", cohort_name)
    return errors, warnings


def merge_catalogs(catalog_dir: Path, output_path: Path, strict_cohorts: bool = True) -> dict[str, Any]:
    merged: dict[str, dict[str, Any]] = {}
    errors: list[str] = []
    warnings: list[str] = []
    cohort_stats: dict[str, Any] = {}

    for cohort_name, filename, expected_codes in EXPECTED_COHORTS:
        fpath = catalog_dir / filename
        if not fpath.exists():
            errors.append(f"Missing cohort file: {fpath}")
            continue
        try:
            raw = json.loads(fpath.read_text(encoding="utf-8"))
        except Exception as exc:
            errors.append(f"Invalid JSON in {filename}: {exc}")
            continue

        state_map = _extract_state_map(raw, filename)
        found_codes = set(state_map.keys())
        cohort_stats[cohort_name] = {
            "file": filename,
            "found_count": len(found_codes),
            "states": sorted(found_codes),
        }

        if strict_cohorts:
            missing_in_cohort = expected_codes - found_codes
            extra_in_cohort = found_codes - expected_codes
            if missing_in_cohort:
                errors.append(f"{filename}: missing expected states {sorted(missing_in_cohort)}")
            if extra_in_cohort:
                errors.append(f"{filename}: unexpected states {sorted(extra_in_cohort)}")

        for code, entry in state_map.items():
            if code in EXISTING_15_STATES:
                errors.append(f"{filename}: FORBIDDEN overlap with existing 15-state prod set: '{code}'")
                continue
            if code not in TARGET_35_STATES:
                errors.append(f"{filename}: state '{code}' is not in the 35 target states")
                continue
            if code in merged:
                errors.append(f"Duplicate state '{code}' across cohort files")
                continue

            st_errs, st_warns = _validate_state(code, dict(entry), cohort_name)
            errors.extend(st_errs)
            warnings.extend(st_warns)
            merged[code] = dict(entry)
            merged[code]["cohort"] = cohort_name

    # Global exact-35 verification
    missing_global = TARGET_35_STATES - set(merged.keys())
    overlap_global = EXISTING_15_STATES & set(merged.keys())
    if missing_global:
        errors.append(f"Global missing states ({len(missing_global)}): {sorted(missing_global)}")
    if overlap_global:
        errors.append(f"Global overlap with existing 15 states: {sorted(overlap_global)}")
    if len(merged) != 35:
        errors.append(f"Expected exactly 35 states, got {len(merged)}")

    # Sort deterministically by state code
    ordered = {code: merged[code] for code in sorted(merged.keys())}

    # Compute bulk vs REST summary
    bulk_parcel_states = sorted(c for c, v in ordered.items() if v.get("bulkParcelUrl"))
    rest_only_parcel_states = sorted(c for c, v in ordered.items() if not v.get("bulkParcelUrl") and v.get("parcelUrls"))
    no_parcel_states = sorted(c for c, v in ordered.items() if not v.get("bulkParcelUrl") and not v.get("parcelUrls"))
    total_regions = sum(len(v.get("regions", [])) for v in ordered.values())

    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "state_count": len(ordered),
        "existing_15_overlap": sorted(overlap_global),
        "total_regions": total_regions,
        "bulk_parcel_count": len(bulk_parcel_states),
        "bulk_parcel_states": bulk_parcel_states,
        "rest_only_parcel_count": len(rest_only_parcel_states),
        "rest_only_parcel_states": rest_only_parcel_states,
        "no_parcel_count": len(no_parcel_states),
        "no_parcel_states": no_parcel_states,
        "cohorts": cohort_stats,
        "error_count": len(errors),
        "warning_count": len(warnings),
        "errors": errors,
        "warnings": warnings,
    }

    if errors:
        return summary

    # Write clean MontanaFree-compatible top-level state dict (with _meta ignored by readers or separate summary file)
    # Keep registry_35states.json matching MontanaFree/scripts/states/registry.json structure:
    # top-level keys = lowercase 2-letter state codes!
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(ordered, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    # Write merge verification report alongside runs/
    report_path = ROOT / "runs" / "catalog_merge_report.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description="Merge 5 scout cohort JSONs into catalog/registry_35states.json")
    parser.add_argument("--catalog-dir", type=Path, default=CATALOG_DIR)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--check-only", action="store_true", help="Validate without writing output")
    args = parser.parse_args()

    out = args.output
    if args.check_only:
        out = ROOT / "runs" / "_check_only_registry.tmp.json"

    summary = merge_catalogs(args.catalog_dir, out)
    if args.check_only and out.exists():
        out.unlink()

    print(json.dumps(summary, indent=2))
    if summary["error_count"] > 0:
        print(f"FAILED: {summary['error_count']} validation error(s)", file=sys.stderr)
        return 1
    print(f"SUCCESS: Merged {summary['state_count']} states ({summary['total_regions']} regions) -> {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
