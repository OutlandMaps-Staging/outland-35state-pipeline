"""Drop-in compatible schema normalization, GeoParquet I/O, and SQLite FTS5 search DB builders.

Implements all Outland Maps Core contracts verified in `docs/audit_core.md`,
`docs/ARCHITECTURE.md` §3.2 & §6.1, and `docs/manifest_schema.json`:
- Parcels (`parcels` layer + GeoParquet) honoring per-state `parcelFieldHints`, NC lowercase
  aliases, explicit `stateCode`, and null-omission.
- Exact 10 legacy `public_hunt` layers (`public_lands`, `mt_gmu`, `elk_zones`,
  `motorized_rules`, `mt_bma`, `wilderness` [lowercase `wildernessname`], `usfs_trails`
  [populated `lengthMiles`], `usfs_mvum`, `mt_burns`, `mt_fwp_access` [polygon->point centroid]).
- SC `Pub_Access='Closed'` / PAD-US `Pub_Access='XA'` private-easement filtering.
- Single-thread SQLite 3 FTS5 (`unicode61 remove_diacritics 2`, `journal_mode=DELETE`,
  `VACUUM`, read-only verified) with USGS GNIS + hunt/public + deduped rural/entity parcels.
"""

from __future__ import annotations

import csv
import datetime
import io
import json
import math
import re
import sqlite3
import zipfile
from pathlib import Path
from typing import Any, Iterable

import pyarrow as pa
import pyarrow.parquet as pq
from shapely import from_wkb, to_wkb
from shapely.geometry import Point, mapping, shape

CURRENT_YEAR = datetime.datetime.now(datetime.timezone.utc).year

GOV_KEYWORDS: tuple[str, ...] = (
    "UNITED STATES", "U S A", "USA ", "BUREAU OF LAND", "FOREST SERVICE", "USFS", "BLM",
    "STATE OF ", "DEPT OF NATURAL", "FISH AND WILDLIFE", "GAME AND FISH", "NATIONAL PARK",
    "CITY OF ", "TOWN OF ", "COUNTY OF ", "SCHOOL DISTRICT", "TRUST LAND",
    "DEPARTMENT OF ", "COMMONWEALTH OF ", "BOARD OF REGENTS", "CORPS OF ENGINEERS",
    "FISH & WILDLIFE", "WILDLIFE RESOURCES", "PARKS AND WILDLIFE", "CONSERVATION COMMISSION",
)

AGENCY_MAP: dict[str, str] = {
    "USFS": "USFS", "FS": "USFS", "FOREST SERVICE": "USFS", "USDA FOREST SERVICE": "USFS",
    "BLM": "BLM", "BUREAU OF LAND MANAGEMENT": "BLM",
    "NPS": "NPS", "NATIONAL PARK": "NPS", "NATIONAL PARK SERVICE": "NPS",
    "FWS": "USFWS", "USFWS": "USFWS", "FISH AND WILDLIFE": "USFWS",
    "U.S. FISH AND WILDLIFE SERVICE": "USFWS",
    "DOD": "DOD", "MIL": "DOD", "MILITARY": "DOD", "ARMY": "DOD", "AIR FORCE": "DOD",
    "NAVY": "DOD", "USACE": "DOD", "CORPS OF ENGINEERS": "DOD",
    "BIA": "TRIBAL", "TRIBAL": "TRIBAL", "INDIAN": "TRIBAL", "NATIVE": "TRIBAL",
    "BOR": "USBR", "USBR": "USBR", "RECLAMATION": "USBR", "BUREAU OF RECLAMATION": "USBR",
    "ST": "STATE", "STAT": "STATE", "STATE": "STATE", "ASLD": "STATE", "TRUST": "STATE",
    "SDNR": "STATE", "SFW": "STATE", "SPRK": "STATE", "SLB": "STATE", "SDOT": "STATE",
    "LOCAL": "LOCAL", "LG": "LOCAL", "LOC": "LOCAL", "COUNTY": "LOCAL",
    "CNTY": "LOCAL", "CITY": "LOCAL", "REG": "LOCAL", "MUNI": "LOCAL",
    "NGO": "NGO", "TNC": "NGO", "PVT_NGO": "NGO",
}

_AGENCY_PATTERNS = [
    (re.compile(rf"\b{re.escape(k)}\b"), v)
    for k, v in sorted(AGENCY_MAP.items(), key=lambda kv: len(kv[0]), reverse=True)
]

PRIVATE_CODES: frozenset[str] = frozenset({"PVT", "PRI", "PRIVATE", "UND", "UNKNOWN", "UNK", ""})
CLOSED_ACCESS_VALUES: frozenset[str] = frozenset({
    "XA", "CLOSED", "NO ACCESS", "NO PUBLIC ACCESS", "RESTRICTED_PRIVATE", "PRIVATE",
})

# Canonical wildlife agency codes matching manifest_schema.json pattern `^[A-Z0-9_]{2,16}$`
STATE_WILDLIFE_AGENCY_CODES: dict[str, str] = {
    "ak": "ADFG", "al": "ADCNR", "ar": "AGFC", "ca": "CDFW", "ct": "CTDEEP",
    "de": "DNREC", "ga": "GADNR", "hi": "DLNR_DOFAW", "il": "IDNR", "ks": "KDWP",
    "ky": "KDFWR", "la": "LDWF", "ma": "MASSWILDLIFE", "md": "MDDNR", "me": "MDIFW",
    "mi": "MDNR", "mn": "MNDNR", "mo": "MDC", "ms": "MDWFP", "nc": "NCWRC",
    "nd": "NDGF", "ne": "NGPC", "nh": "NHFG", "nj": "NJDEP", "ny": "NYSDEC",
    "ok": "ODWC", "or": "ODFW", "pa": "PGC", "ri": "RIDEM", "sc": "SCDNR",
    "tn": "TWRA", "tx": "TPWD", "vt": "VTFW", "wa": "WDFW", "wv": "WVDNR",
}

# Exact 10 legacy public_hunt source layers (audit_core.md §1.4)
PUBLIC_HUNT_LAYERS: tuple[str, ...] = (
    "public_lands",
    "mt_gmu",
    "elk_zones",
    "motorized_rules",
    "mt_bma",
    "wilderness",
    "usfs_trails",
    "usfs_mvum",
    "mt_burns",
    "mt_fwp_access",
)

# Mapping from GNIS feature_class to Outland Maps `places.kind`
GNIS_CLASS_TO_KIND: dict[str, str] = {
    "Populated Place": "CITY",
    "Civil": "TOWN",
    "Locale": "TOWN",
    "Summit": "PEAK",
    "Ridge": "PEAK",
    "Range": "PEAK",
    "Pillar": "PEAK",
    "Cliff": "PEAK",
    "Crater": "PEAK",
    "Gap": "PASS",
    "Valley": "CANYON",
    "Basin": "CANYON",
    "Flat": "CANYON",
    "Bench": "CANYON",
    "Plain": "CANYON",
    "Slope": "CANYON",
    "Stream": "STREAM",
    "Canal": "STREAM",
    "Channel": "STREAM",
    "Gut": "STREAM",
    "Rapids": "STREAM",
    "Falls": "STREAM",
    "Spring": "STREAM",
    "Bend": "STREAM",
    "Crossing": "STREAM",
    "Lake": "LAKE",
    "Reservoir": "LAKE",
    "Bay": "LAKE",
    "Cove": "LAKE",
    "Harbor": "LAKE",
    "Swamp": "LAKE",
    "Dam": "LAKE",
    "Sea": "LAKE",
    "Park": "PARK",
    "Forest": "PARK",
    "Woods": "PARK",
    "Trail": "PARK",
    "Island": "PLACE",
    "Beach": "PLACE",
    "Cape": "PLACE",
    "Bar": "PLACE",
    "Glacier": "PLACE",
    "Arch": "PLACE",
    "Area": "PLACE",
    "Arroyo": "STREAM",
    "Lava": "PLACE",
    "Well": "PLACE",
}

# EPSG:4326 PROJJSON metadata for GeoParquet 1.1.0 compliance
EPSG_4326_PROJJSON: dict[str, Any] = {
    "$schema": "https://proj.org/schemas/v0.7/projjson.schema.json",
    "type": "GeographicCRS",
    "name": "WGS 84",
    "datum": {
        "type": "GeodeticReferenceFrame",
        "name": "World Geodetic System 1984",
        "ellipsoid": {
            "name": "WGS 84",
            "semi_major_axis": 6378137,
            "inverse_flattening": 298.257223563,
        },
    },
    "coordinate_system": {
        "subtype": "ellipsoidal",
        "axis": [
            {"name": "Geodetic longitude", "abbreviation": "lon", "direction": "east", "unit": "degree"},
            {"name": "Geodetic latitude", "abbreviation": "lat", "direction": "north", "unit": "degree"},
        ],
    },
    "id": {"authority": "EPSG", "code": 4326},
}


def derive_wildlife_agency_code(state_code: str, raw_agency: str | None = None) -> str:
    """Return canonical `[A-Z0-9_]{2,16}` state wildlife agency code for manifests & public_lands."""
    st = state_code.strip().lower()
    if st in STATE_WILDLIFE_AGENCY_CODES:
        return STATE_WILDLIFE_AGENCY_CODES[st]
    cleaned = re.sub(r"[^A-Z0-9]+", "_", (raw_agency or "STATE").upper()).strip("_")
    return (cleaned[:16] or "STATE") if len(cleaned) >= 2 else "STATE"


def clean_str(val: Any) -> str | None:
    if val is None:
        return None
    if isinstance(val, float) and math.isnan(val):
        return None
    s = str(val).strip()
    if not s or s.lower() in ("null", "none", "n/a", "<null>", "unknown", "nan", "nd", "-"):
        return None
    return s


def get_prop_ci(props: dict[str, Any], *keys: str) -> Any:
    if not props:
        return None
    for k in keys:
        if k in props and props[k] is not None:
            return props[k]
    low = {k.lower(): v for k, v in props.items()}
    for k in keys:
        lk = k.lower()
        if lk in low and low[lk] is not None:
            return low[lk]
    return None


def _parse_float(raw: Any) -> float | None:
    if raw is None:
        return None
    try:
        fv = float(str(raw).replace(",", "").replace("$", "").strip())
        if math.isfinite(fv):
            return fv
    except (TypeError, ValueError):
        pass
    return None


def fmt_money(val: Any) -> str | None:
    fv = _parse_float(val)
    if fv is None or fv <= 0:
        return None
    return f"${int(round(fv)):,}"


def normalize_agency(raw: str | None, fallback: str = "PUBLIC") -> str:
    up = (raw or "").upper().strip()
    if not up:
        return fallback
    if up in AGENCY_MAP:
        return AGENCY_MAP[up]
    for pat, code in _AGENCY_PATTERNS:
        if pat.search(up):
            return code
    # Preserve valid short agency codes (e.g., TPWD, NCWRC, CTDEEP, AGFC)
    compact = re.sub(r"[^A-Z0-9_]+", "", up)
    if 2 <= len(compact) <= 16 and compact not in PRIVATE_CODES:
        return compact
    return fallback


def is_closed_or_private_public_land(props: dict[str, Any]) -> bool:
    """Reject private/unknown land or explicitly closed conservation easements (PAD-US XA, SC Closed)."""
    pub_access = clean_str(get_prop_ci(props, "Pub_Access", "PUB_ACCESS", "PUBLIC_ACCESS", "ACCESS"))
    if pub_access and pub_access.upper() in CLOSED_ACCESS_VALUES:
        return True
    can_hunt = clean_str(get_prop_ci(props, "CanHunt", "HUNTING_PERMITTED", "HUNTING"))
    if can_hunt and can_hunt.upper() in ("NO", "N", "CLOSED", "FALSE", "0"):
        # Only reject if explicitly marked closed AND it's a private easement/access record
        if pub_access and "CLOSED" in pub_access.upper():
            return True
    return False


def compute_bbox(geom: dict[str, Any] | None) -> tuple[float, float, float, float] | None:
    if not geom:
        return None
    minx = miny = 1e9
    maxx = maxy = -1e9

    def walk(coords: Any) -> None:
        nonlocal minx, miny, maxx, maxy
        if not coords:
            return
        if isinstance(coords[0], (int, float)):
            x, y = float(coords[0]), float(coords[1])
            if math.isfinite(x) and math.isfinite(y):
                if x < minx:
                    minx = x
                if x > maxx:
                    maxx = x
                if y < miny:
                    miny = y
                if y > maxy:
                    maxy = y
        else:
            for sub in coords:
                walk(sub)

    walk(geom.get("coordinates"))
    if minx > maxx:
        return None
    return (round(minx, 6), round(miny, 6), round(maxx, 6), round(maxy, 6))


def approx_centroid(geom: dict[str, Any] | None) -> tuple[float, float] | None:
    """Return `(lat, lon)` representative point (prefers interior point via Shapely)."""
    if not geom:
        return None
    gtype = geom.get("type")
    if gtype == "Point":
        coords = geom.get("coordinates") or []
        if len(coords) >= 2:
            return (round(float(coords[1]), 5), round(float(coords[0]), 5))
    try:
        shp = shape(geom)
        if not shp.is_empty:
            pt = shp.representative_point()
            if math.isfinite(pt.x) and math.isfinite(pt.y):
                return (round(float(pt.y), 5), round(float(pt.x), 5))
    except Exception:
        pass
    bb = compute_bbox(geom)
    if not bb:
        return None
    return (round((bb[1] + bb[3]) * 0.5, 5), round((bb[0] + bb[2]) * 0.5, 5))


def _haversine_miles(lon1: float, lat1: float, lon2: float, lat2: float) -> float:
    r_miles = 3958.7613
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = (
        math.sin(dlat * 0.5) ** 2
        + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(dlon * 0.5) ** 2
    )
    return 2.0 * r_miles * math.asin(min(1.0, math.sqrt(max(0.0, a))))


def geodesic_length_miles(geom: dict[str, Any] | None) -> float | None:
    """Compute WGS84 geodesic length in miles for LineString / MultiLineString geometries."""
    if not geom:
        return None
    gtype = geom.get("type")
    coords = geom.get("coordinates") or []
    lines: list[list[Any]] = []
    if gtype == "LineString":
        lines = [coords]
    elif gtype == "MultiLineString":
        lines = list(coords)
    else:
        return None

    total = 0.0
    for line in lines:
        if not line or len(line) < 2:
            continue
        for i in range(len(line) - 1):
            p1, p2 = line[i], line[i + 1]
            if len(p1) >= 2 and len(p2) >= 2:
                total += _haversine_miles(float(p1[0]), float(p1[1]), float(p2[0]), float(p2[1]))
    return round(total, 2) if total > 0 else 0.0


def _ring_signed_area2(ring: list[list[float]]) -> float:
    if len(ring) < 3:
        return 0.0
    total = 0.0
    n = len(ring)
    for i in range(n):
        x1, y1 = ring[i][0], ring[i][1]
        x2, y2 = ring[(i + 1) % n][0], ring[(i + 1) % n][1]
        total += x1 * y2 - x2 * y1
    return total


def _point_in_ring(x: float, y: float, ring: list[list[float]]) -> bool:
    inside = False
    n = len(ring)
    for i in range(n):
        x1, y1 = ring[i][0], ring[i][1]
        x2, y2 = ring[(i + 1) % n][0], ring[(i + 1) % n][1]
        if ((y1 > y) != (y2 > y)) and (x < (x2 - x1) * (y - y1) / ((y2 - y1) or 1e-15) + x1):
            inside = not inside
    return inside


def esri_rings_to_geojson(rings: list[Any] | None) -> dict[str, Any] | None:
    """Convert Esri JSON polygon rings (CW exterior, CCW hole) into RFC 7946 Polygon/MultiPolygon."""
    exteriors: list[tuple[float, list[list[float]]]] = []
    holes: list[list[list[float]]] = []
    for raw in rings or []:
        if not raw or len(raw) < 3:
            continue
        ring = [[float(pt[0]), float(pt[1])] for pt in raw]
        if ring[0] != ring[-1]:
            ring.append(ring[0])
        if len(ring) < 4:
            continue
        area2 = _ring_signed_area2(ring)
        if area2 < 0:
            exteriors.append((abs(area2), list(reversed(ring))))
        elif area2 > 0:
            holes.append(list(reversed(ring)))
    if not exteriors and holes:
        exteriors = [(abs(_ring_signed_area2(r)), list(reversed(r))) for r in holes]
        holes = []
    if not exteriors:
        return None

    polygons: list[list[list[list[float]]]] = [[ext] for _, ext in exteriors]
    ext_meta = []
    for idx, (area, ext) in enumerate(exteriors):
        xs = [p[0] for p in ext]
        ys = [p[1] for p in ext]
        ext_meta.append((idx, area, min(xs), min(ys), max(xs), max(ys), ext))

    for hole in holes:
        if len(polygons) == 1:
            polygons[0].append(hole)
            continue
        hx, hy = hole[0][0], hole[0][1]
        best_idx = None
        best_area = float("inf")
        for idx, area, minx, miny, maxx, maxy, ext in ext_meta:
            if minx <= hx <= maxx and miny <= hy <= maxy and _point_in_ring(hx, hy, ext):
                if area < best_area:
                    best_area = area
                    best_idx = idx
        polygons[best_idx if best_idx is not None else 0].append(hole)

    if len(polygons) == 1:
        return {"type": "Polygon", "coordinates": polygons[0]}
    return {"type": "MultiPolygon", "coordinates": polygons}


def esri_to_geojson(raw: dict[str, Any]) -> list[dict[str, Any]]:
    feats: list[dict[str, Any]] = []
    for f in raw.get("features") or []:
        g = f.get("geometry") or {}
        geom = None
        if "rings" in g:
            geom = esri_rings_to_geojson(g["rings"])
        elif "paths" in g:
            geom = {"type": "MultiLineString", "coordinates": g["paths"]}
        elif "x" in g and "y" in g:
            geom = {"type": "Point", "coordinates": [float(g["x"]), float(g["y"])]}
        if geom:
            feats.append({"type": "Feature", "geometry": geom, "properties": f.get("attributes") or {}})
    return feats


def derive_projected_parcel_out_fields(state_cfg: dict[str, Any]) -> str:
    """Return explicit ArcGIS `outFields` column list (preferring `parcelOutFields`, then `parcelFieldHints`)."""
    explicit = str(state_cfg.get("parcelOutFields") or "").strip()
    if explicit and explicit != "*":
        return explicit
    hints = state_cfg.get("parcelFieldHints")
    if isinstance(hints, dict):
        seen: set[str] = set()
        cols: list[str] = []
        for group in ("id", "owner", "address", "mailing", "acres", "muni"):
            for col in hints.get(group) or []:
                c = str(col).strip()
                if c and c.lower() not in seen:
                    seen.add(c.lower())
                    cols.append(c)
        if cols:
            return ",".join(cols)
    return "*"


def _merge_hint_keys(hints: dict[str, list[str]] | None, hint_group: str, defaults: tuple[str, ...]) -> tuple[str, ...]:
    if not hints:
        return defaults
    extra = hints.get(hint_group) or []
    if not extra:
        return defaults
    seen: set[str] = set()
    ordered: list[str] = []
    for k in (*extra, *defaults):
        lk = k.lower()
        if lk not in seen:
            seen.add(lk)
            ordered.append(k)
    return tuple(ordered)


_DEFAULT_OWNER_KEYS: tuple[str, ...] = (
    "OWNERNME1", "OWNERNAME", "OWNER_NAME", "PRIMARY_OWNER", "OWNNAME", "OWNNAME1",
    "OWNER1", "OWNER", "ONAME", "OWN_NAME", "NAM1", "FEEOWNER", "TAXPAYER", "TAX_NAME", "NAME",
)
_DEFAULT_SITUS_KEYS: tuple[str, ...] = (
    "SITEADRESS", "SITEADD", "SITUS", "SITUS_ADDR", "SITUS_ADDRESS", "PHY_ADDR1",
    "PROP_ADDR", "PROPERTY_ADDR", "ADDRESS", "PARCEL_ADD", "PARCEL_ADDR", "LOC_ADDR",
    "FULLADDR", "SITE_ADDR", "LOCATION", "PROP_LOC", "E911ADDR", "E911DESC", "ADRLABEL",
)
_DEFAULT_MAIL_KEYS: tuple[str, ...] = (
    "PSTLADRESS", "MAILADD", "MAILADDR", "MAIL_ADDR", "OWN_ADDR1", "OWNER_ADDR",
    "MAILING_AD", "MAIL_ADD1", "MAILING_ADDRESS", "OWNADDR", "ADDRGL1",
)
_DEFAULT_COUNTY_KEYS: tuple[str, ...] = (
    "CONAME", "CNTYNAME", "COUNTY", "COUNTY_NAME", "LOCALITY", "CO_NAME",
    "CNTY_NAME", "TOWN_NAME", "MUNI_NAME", "TOWN", "TNAME", "TOWNCODE",
)
_DEFAULT_ID_KEYS: tuple[str, ...] = (
    "PARCELID", "PARCELNO", "PARCEL_ID", "PARNO", "ALTPARNO", "PIN", "APN", "PARCEL_NO",
    "VGIN_QPID", "STATE_PARCEL_ID", "STATE_ID", "PROP_ID", "MAP_PAR_ID", "LOC_ID",
    "SPAN", "PARCID", "SBL", "PRINT_KEY", "PLATLOT", "TMK", "UNIQUEGISID", "MAP_BK_LOT", "PID",
)
_DEFAULT_ACRES_KEYS: tuple[str, ...] = (
    "GISACRES", "GIS_ACRES", "ACRES", "ACRESGL", "DEEDACRES", "DEEDAC", "CALC_ACRE",
    "CALC_ACRES", "CALCACRES", "LAND_ACRES", "LOT_SIZE", "ACREAGE", "CACREAGE",
    "TOTACRES", "LEGAL_AREA", "ACRES_POLY",
)
_EXTRA_PARCEL_KEYS: tuple[str, ...] = (
    "CAREOF", "CARE_OF", "OWN_CO", "CO_OWNER", "OWNNAME2", "OWNER2", "ADD_OWNER",
    "PROPTYPE", "PROP_TYPE", "PARCELTYPE", "LANDUSE", "USE_DESC", "CLASS_DESC", "OWNERSHIP_TYPE",
    "TOTALVALUE", "TOT_VAL", "ASSESSVALUE", "MKT_VAL", "TOTAL_VALUE", "AV_TOTAL",
    "LANDVALUE", "LAND_VAL", "LAND_VALUE", "AV_LAND",
    "BLDGVALUE", "IMPR_VAL", "BLDG_VAL", "BUILDING_VALUE", "AV_BLDG",
    "TAXYEAR", "TAX_YEAR", "ASSESS_YR", "YR_ASSESSED",
    "SUBDIV", "SUBDIVISION", "SUB_NAME", "PLAT_NAME",
    "TRS", "TRS_SECTION", "PLSS", "SEC_TWP_RNG",
    "LEGAL", "LEGAL_DESC", "LEGALDESC", "LEGAL_DESCRIPTION",
    "LND_SQFOOT", "SQFT", "LOT_SQFT", "AREA_SQFT",
)


def parcel_relevant_column_names(field_hints: dict[str, list[str]] | None = None) -> list[str]:
    """Return all candidate raw column names inspected by `normalize_parcel_properties()`.

    Used to prune wide statewide FGDB/GPKG/SHP parcel schemas (often 80-150 columns)
    down to only fields relevant to Outland Maps, cutting I/O and memory dramatically.
    """
    seen: set[str] = set()
    cols: list[str] = []
    if isinstance(field_hints, dict):
        for group in ("id", "owner", "address", "mailing", "acres", "muni"):
            for k in field_hints.get(group) or []:
                c = str(k).strip()
                if c and c.lower() not in seen:
                    seen.add(c.lower())
                    cols.append(c)
    for group_keys in (
        _DEFAULT_OWNER_KEYS,
        _DEFAULT_SITUS_KEYS,
        _DEFAULT_MAIL_KEYS,
        _DEFAULT_COUNTY_KEYS,
        _DEFAULT_ID_KEYS,
        _DEFAULT_ACRES_KEYS,
        _EXTRA_PARCEL_KEYS,
    ):
        for k in group_keys:
            if k.lower() not in seen:
                seen.add(k.lower())
                cols.append(k)
    return cols


def normalize_parcel_properties(
    props: dict[str, Any],
    geom: dict[str, Any],
    state_upper: str,
    fallback_id: str,
    field_hints: dict[str, list[str]] | None = None,
) -> tuple[dict[str, Any], tuple[float, float, float, float] | None]:
    """Normalize raw parcel attributes to Outland Maps' exact parcel schema (`audit_core.md` §1.3)."""
    owner_keys = _merge_hint_keys(field_hints, "owner", _DEFAULT_OWNER_KEYS)
    situs_keys = _merge_hint_keys(field_hints, "address", _DEFAULT_SITUS_KEYS)
    mail_keys = _merge_hint_keys(field_hints, "mailing", _DEFAULT_MAIL_KEYS)
    county_keys = _merge_hint_keys(field_hints, "muni", _DEFAULT_COUNTY_KEYS)
    id_keys = _merge_hint_keys(field_hints, "id", _DEFAULT_ID_KEYS)
    acres_keys = _merge_hint_keys(field_hints, "acres", _DEFAULT_ACRES_KEYS)

    owner = clean_str(get_prop_ci(props, *owner_keys)) or "Private Landowner"
    situs = clean_str(get_prop_ci(props, *situs_keys))
    mailing = clean_str(get_prop_ci(props, *mail_keys))
    county = clean_str(get_prop_ci(props, *county_keys))
    pid = clean_str(get_prop_ci(props, *id_keys)) or fallback_id

    care_of = clean_str(get_prop_ci(props, "CAREOF", "CARE_OF", "OWN_CO", "CO_OWNER", "OWNNAME2", "OWNER2", "ADD_OWNER"))
    prop_type = clean_str(get_prop_ci(props, "PROPTYPE", "PROP_TYPE", "PARCELTYPE", "LANDUSE", "USE_DESC", "CLASS_DESC", "OWNERSHIP_TYPE"))
    total_val = fmt_money(get_prop_ci(props, "TOTALVALUE", "TOT_VAL", "ASSESSVALUE", "MKT_VAL", "TOTAL_VALUE", "AV_TOTAL"))
    land_val = fmt_money(get_prop_ci(props, "LANDVALUE", "LAND_VAL", "LAND_VALUE", "AV_LAND"))
    bldg_val = fmt_money(get_prop_ci(props, "BLDGVALUE", "IMPR_VAL", "BLDG_VAL", "BUILDING_VALUE", "AV_BLDG"))
    tax_yr = clean_str(get_prop_ci(props, "TAXYEAR", "TAX_YEAR", "ASSESS_YR", "YR_ASSESSED"))
    subdiv = clean_str(get_prop_ci(props, "SUBDIV", "SUBDIVISION", "SUB_NAME", "PLAT_NAME"))
    trs = clean_str(get_prop_ci(props, "TRS", "TRS_SECTION", "PLSS", "SEC_TWP_RNG"))
    legal = clean_str(get_prop_ci(props, "LEGAL", "LEGAL_DESC", "LEGALDESC", "LEGAL_DESCRIPTION"))
    if legal and len(legal) > 220:
        legal = legal[:217] + "..."

    acres: float | None = None
    acres_raw = get_prop_ci(props, *acres_keys)
    fv = _parse_float(acres_raw)
    if fv is not None and fv > 0:
        acres = round(fv, 2)
    if acres is None:
        sqft_raw = get_prop_ci(props, "LND_SQFOOT", "SQFT", "LOT_SQFT", "AREA_SQFT")
        sfv = _parse_float(sqft_raw)
        if sfv is not None and sfv > 0:
            acres = round(sfv / 43560.0, 2)

    is_gov = any(kw in owner.upper() for kw in GOV_KEYWORDS)
    if not is_gov and prop_type and any(kw in prop_type.upper() for kw in ("PUBLIC", "FEDERAL", "STATE", "EXEMPT GOV", "MUNICIPAL")):
        is_gov = True

    bb = compute_bbox(geom)
    out_props = {
        "parcelId": pid,
        "ownerName": owner,
        "isGov": is_gov,
        "stateCode": state_upper,
        "countyName": county,
        "acres": acres,
        "situsAddress": situs,
        "mailingAddress": mailing,
        "careOf": care_of,
        "propertyType": prop_type,
        "totalValue": total_val,
        "landValue": land_val,
        "buildingValue": bldg_val,
        "taxYear": tax_yr,
        "subdivision": subdiv,
        "trsSection": trs,
        "legalDescription": legal,
        "bbox": f"{bb[0]},{bb[1]},{bb[2]},{bb[3]}" if bb else None,
    }
    return ({k: v for k, v in out_props.items() if v is not None}, bb)


def normalize_public_land_feature(
    feat: dict[str, Any],
    *,
    state_name: str,
    agency_override: str = "AUTO",
) -> dict[str, Any] | None:
    """Normalize a PAD-US / BLM SMA / state public-land feature into `{agencyCode, unitName}`."""
    geom = feat.get("geometry")
    if not geom:
        return None
    p = feat.get("properties") or {}
    if is_closed_or_private_public_land(p):
        return None

    raw_ag = clean_str(
        get_prop_ci(
            p,
            "ADMIN_AGENCY_CODE", "Mang_Name", "Own_Name", "Mang_Type", "ADM_MANAGE",
            "OWNER", "AGENCY", "MANAGER", "MANAGING_AGENCY", "OWNER_TYPE",
        )
    ) or ""
    if agency_override == "AUTO":
        if raw_ag.upper() in PRIVATE_CODES:
            return None
        code = normalize_agency(raw_ag, "PUBLIC")
    else:
        code = normalize_agency(agency_override, agency_override)

    unit = (
        clean_str(
            get_prop_ci(
                p,
                "Unit_Nm", "Loc_Nm", "ADMIN_UNIT_NAME", "NAME", "PROP_NAME", "PROPERTY_NAME",
                "UNIT_NAME", "AREA_NAME", "FOREST_NAME", "SITE_NAME", "WMA_NAME", "ORGNAME", "Des_Tp",
            )
        )
        or f"{state_name} {code} Land"
    )
    return {
        "type": "Feature",
        "geometry": geom,
        "properties": {"agencyCode": code, "unitName": unit},
    }


def normalize_gmu_feature(
    feat: dict[str, Any],
    *,
    unit_label: str,
) -> dict[str, Any] | None:
    """Normalize a state GMU/WMU/DMU/Zone feature into `{districtNumber, districtName, region}`."""
    geom = feat.get("geometry")
    if not geom:
        return None
    p = feat.get("properties") or {}
    num = (
        clean_str(
            get_prop_ci(
                p,
                "GMU", "WMU", "WMU_ID", "DMU", "WMD", "UNIT", "UNIT_ID", "ZONE", "ZONE_ID",
                "DISTRICT", "AREA", "SUBUNIT", "HUNT_UNIT", "DPA", "NAME", "UNIT_NAME", "OBJECTID",
            )
        )
        or ""
    )
    raw_nm = clean_str(
        get_prop_ci(p, "NAME", "UNIT_NAME", "DMU_NAME", "GMU_NAME", "WMU_NAME", "ZONE_NAME", "LABEL", "SUBUNIT")
    )
    if raw_nm:
        nm = raw_nm if unit_label.lower() in raw_nm.lower() else f"{unit_label} {raw_nm}"
    else:
        nm = f"{unit_label} {num}".strip() if num else unit_label
    reg = clean_str(get_prop_ci(p, "REGION", "REG", "DISTRICT_REGION", "AREA_NAME")) or ""
    return {
        "type": "Feature",
        "geometry": geom,
        "properties": {"districtNumber": num or nm, "districtName": nm, "region": reg},
    }


def normalize_bma_feature(
    feat: dict[str, Any],
    *,
    agency: str,
    polyline_buffer_deg: float = 0.00025,
) -> dict[str, Any] | None:
    """Normalize walk-in hunting / BMA / easement feature. Lightly buffers polylines (e.g. AK 17(b))."""
    geom = feat.get("geometry")
    if not geom:
        return None
    gtype = geom.get("type")
    if gtype in ("LineString", "MultiLineString") and polyline_buffer_deg > 0:
        try:
            shp = shape(geom)
            if not shp.is_empty:
                geom = mapping(shp.buffer(polyline_buffer_deg))
        except Exception:
            pass
    p = feat.get("properties") or {}
    name = (
        clean_str(
            get_prop_ci(
                p,
                "BMA_NAME", "NAME", "SITE_NAME", "AREA_NAME", "TRACT_NAME", "PROP_NAME",
                "EASEMENT_ID", "EIN", "CASEFILE", "WIA_NAME", "WIHA_NAME",
            )
        )
        or f"{agency} Walk-In Area"
    )
    num = clean_str(get_prop_ci(p, "BMA_NUM", "TRACT_ID", "SITE_ID", "ID", "EIN", "OBJECTID")) or ""
    perm = clean_str(get_prop_ci(p, "PERMISSION", "ACCESS_TYPE", "HUNT_TYPE", "PROGRAM", "SEASON")) or "Walk-In Access"
    pdf = clean_str(get_prop_ci(p, "PDF_URL", "MAP_URL", "URL", "HYPERLINK")) or ""
    return {
        "type": "Feature",
        "geometry": geom,
        "properties": {"bmaName": name, "bmaNumber": num, "permissionType": perm, "pdfMapUrl": pdf},
    }


def normalize_wilderness_feature(feat: dict[str, Any]) -> dict[str, Any] | None:
    """Normalize NWPS/USFS wilderness feature with lowercase `wildernessname` + `gis_acres`."""
    geom = feat.get("geometry")
    if not geom:
        return None
    p = feat.get("properties") or {}
    name = clean_str(get_prop_ci(p, "wildernessname", "NAME", "WILDERNESS", "UNIT_NAME"))
    if not name:
        return None
    acres = _parse_float(get_prop_ci(p, "gis_acres", "ACRES", "GIS_ACRES", "CALC_ACRES"))
    return {
        "type": "Feature",
        "geometry": geom,
        "properties": {
            "wildernessname": name,
            "gis_acres": round(acres, 1) if acres is not None else 0.0,
        },
    }


def normalize_trail_feature(feat: dict[str, Any]) -> dict[str, Any] | None:
    """Normalize USFS trail feature and ALWAYS populate `lengthMiles` (fixing prod defect #5)."""
    geom = feat.get("geometry")
    if not geom:
        return None
    p = feat.get("properties") or {}
    tname = clean_str(get_prop_ci(p, "trail_name", "TRAIL_NAME", "NAME")) or ""
    tno = clean_str(get_prop_ci(p, "trail_no", "TRAIL_NO", "ID")) or ""
    moto_raw = str(get_prop_ci(p, "terra_motorized", "TERRA_MOTORIZED", "MOTORIZED") or "").upper()
    moto = moto_raw in ("Y", "YES", "1", "TRUE", "OPEN")
    seg_len = _parse_float(get_prop_ci(p, "segment_length", "SEGMENT_LENGTH", "LENGTH_MILES", "MILES"))
    if seg_len is not None and seg_len > 0:
        length_mi = round(seg_len, 2)
    else:
        length_mi = geodesic_length_miles(geom)
    return {
        "type": "Feature",
        "geometry": geom,
        "properties": {
            "trailName": tname or (f"Trail #{tno}" if tno else "USFS Trail"),
            "trailNumber": tno,
            "trailClass": str(get_prop_ci(p, "trail_class", "TRAIL_CLASS") or ""),
            "motorized": moto,
            "lengthMiles": length_mi,
        },
    }


def normalize_mvum_feature(feat: dict[str, Any]) -> dict[str, Any] | None:
    """Normalize USFS MVUM road/trail feature."""
    geom = feat.get("geometry")
    if not geom:
        return None
    p = feat.get("properties") or {}
    rid = clean_str(get_prop_ci(p, "ID", "ROAD_ID", "RTE_NO", "TRAIL_NO")) or ""
    rnm = clean_str(get_prop_ci(p, "NAME", "ROAD_NAME", "TRAIL_NAME")) or ""
    sym = clean_str(get_prop_ci(p, "SYMBOL_NAME", "DESIGNATION", "MVUM_SYMBOL")) or "Designated Motorized Road"
    seas = clean_str(get_prop_ci(p, "SEASONAL", "SEASONAL_NOTE", "DATES_OPEN")) or ""
    is_s = ("SEASONAL" in sym.upper()) or (seas.lower() not in ("", "n", "no", "none", "yearlong"))
    return {
        "type": "Feature",
        "geometry": geom,
        "properties": {
            "roadId": rid,
            "roadName": rnm or (f"FR {rid}" if rid else "USFS Road"),
            "designation": sym,
            "seasonal": is_s,
            "seasonalNote": seas or ("Seasonal" if is_s else "Yearlong"),
            "surface": str(get_prop_ci(p, "SURFACETYPE", "SURFACE_TYPE", "SURFACE") or ""),
            "maintLevel": str(get_prop_ci(p, "OPERATIONALMAINTLEVEL", "OPER_MAINT_LEVEL", "MAINT_LEVEL") or ""),
        },
    }


def normalize_burn_feature(feat: dict[str, Any], *, current_year: int = CURRENT_YEAR) -> dict[str, Any] | None:
    """Normalize NIFC historic wildfire perimeter (`FIRE_YEAR >= 2000`, `GIS_ACRES >= 25`)."""
    geom = feat.get("geometry")
    if not geom:
        return None
    p = feat.get("properties") or {}
    yr_raw = get_prop_ci(p, "FIRE_YEAR", "FIREYEAR", "attr_FireDiscoveryDateTime", "poly_CreateDate", "YEAR")
    if yr_raw is None:
        return None
    try:
        m = re.search(r"(19|20)\d{2}", str(yr_raw))
        if not m:
            return None
        yr = int(m.group(0))
    except (TypeError, ValueError):
        return None
    acres = _parse_float(get_prop_ci(p, "GIS_ACRES", "poly_GISAcres", "ACRES", "TOTAL_ACRES")) or 0.0
    if yr < 2000 or (0 < acres < 25):
        return None
    fn = (clean_str(get_prop_ci(p, "INCIDENT", "poly_IncidentName", "FIRE_NAME", "NAME")) or "Wildfire").title()
    age = max(0, current_year - yr)
    band = "recent" if age <= 5 else ("prime" if age <= 12 else "older")
    return {
        "type": "Feature",
        "geometry": geom,
        "properties": {
            "fireName": fn,
            "fireYear": yr,
            "acres": int(round(acres)),
            "burnBand": band,
            "label": f"{fn} ({yr})",
        },
    }


def normalize_access_feature(
    feat: dict[str, Any],
    *,
    agency: str,
    default_site_type: str = "WMA",
) -> dict[str, Any] | None:
    """Normalize public access feature into a Point (`mt_fwp_access`), converting polygons to centroids."""
    geom = feat.get("geometry")
    if not geom:
        return None
    ctr = approx_centroid(geom)
    if not ctr:
        return None
    lat, lon = ctr
    p = feat.get("properties") or {}
    sname = (
        clean_str(
            get_prop_ci(
                p,
                "NAME", "SITE_NAME", "PROP_NAME", "PROPERTY_NAME", "AREA_NAME",
                "WMA_NAME", "UNIT_NAME", "ACCESS_NAME", "FACILITY", "RAMP_NAME", "PARK_NAME", "LABEL",
            )
        )
        or f"{agency} Public Access"
    )
    stype_raw = (clean_str(get_prop_ci(p, "SITE_TYPE", "TYPE", "CATEGORY", "FACILITY_TYPE")) or "").upper()
    if any(k in stype_raw for k in ("BOAT", "FISH", "RAMP", "LAUNCH", "FAS")):
        site_type = "FAS"
    elif "PARK" in stype_raw:
        site_type = "PARK"
    else:
        site_type = default_site_type
    boat = clean_str(get_prop_ci(p, "BOAT", "BOAT_RAMP", "BOAT_LAUNCH", "BOATING")) or ""
    camp = clean_str(get_prop_ci(p, "CAMPING", "CAMP")) or ""
    return {
        "type": "Feature",
        "geometry": {"type": "Point", "coordinates": [lon, lat]},
        "properties": {
            "siteName": sname,
            "siteType": site_type,
            "boatFacility": boat,
            "camping": camp,
            "hunting": "Yes",
            "huntAccess": f"{agency} Public Access",
        },
    }


class StreamingGeoParquetWriter:
    """Bounded-memory EPSG:4326 Zstd GeoParquet v1.1.0 writer for fixed schemas.

    Flushes fixed-size Arrow row groups directly to disk (default 25,000 rows,
    ~15-30 MiB peak RAM even for 5M+ statewide parcel files) and writes the
    final GeoParquet v1.1.0 `geo` footer metadata (`bbox`, `geometry_types`,
    EPSG:4326 PROJJSON) on `close()` without rewriting any data bytes.
    """

    def __init__(
        self,
        out_path: Path,
        columns_schema: list[tuple[str, pa.DataType]],
        *,
        compression: str = "zstd",
        batch_size: int = 25_000,
    ) -> None:
        self.out_path = Path(out_path)
        self.out_path.parent.mkdir(parents=True, exist_ok=True)
        self.columns_schema = list(columns_schema)
        self.compression = compression
        self.batch_size = max(1, int(batch_size))

        fields = [pa.field(name, dtype) for name, dtype in self.columns_schema]
        fields.append(pa.field("geometry", pa.binary()))
        self._schema = pa.schema(fields)
        self._writer = pq.ParquetWriter(
            self.out_path,
            self._schema,
            compression=self.compression,
            store_schema=False,
        )
        self._buf_cols: dict[str, list[Any]] = {name: [] for name, _ in self.columns_schema}
        self._buf_wkb: list[bytes] = []
        self._geom_types: set[str] = set()
        self._minx = 1e9
        self._miny = 1e9
        self._maxx = -1e9
        self._maxy = -1e9
        self.row_count: int = 0
        self.bbox: list[float] | None = None
        self._closed: bool = False

    def __enter__(self) -> "StreamingGeoParquetWriter":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        if not self._closed:
            if exc_type is None:
                self.close()
            else:
                self.abort()

    def write_feature(
        self,
        feature: dict[str, Any],
        *,
        geom_shape: Any | None = None,
    ) -> bool:
        """Append one GeoJSON feature dict; flushes a row group automatically when full."""
        if self._closed:
            raise RuntimeError("Cannot write to a closed StreamingGeoParquetWriter")
        g = feature.get("geometry")
        if not g and geom_shape is None:
            return False
        try:
            shp = geom_shape if geom_shape is not None else shape(g)
            if shp.is_empty:
                return False
            wkb = to_wkb(shp)
            b = shp.bounds
        except Exception:
            return False

        if b[0] < self._minx:
            self._minx = b[0]
        if b[1] < self._miny:
            self._miny = b[1]
        if b[2] > self._maxx:
            self._maxx = b[2]
        if b[3] > self._maxy:
            self._maxy = b[3]
        self._geom_types.add(shp.geom_type)

        props = feature.get("properties") or {}
        for name, dtype in self.columns_schema:
            v = props.get(name)
            if v is not None:
                if pa.types.is_string(dtype):
                    v = str(v)
                elif pa.types.is_boolean(dtype):
                    v = bool(v)
                elif pa.types.is_integer(dtype):
                    try:
                        v = int(v)
                    except (TypeError, ValueError):
                        v = None
                elif pa.types.is_floating(dtype):
                    try:
                        v = float(v)
                    except (TypeError, ValueError):
                        v = None
            self._buf_cols[name].append(v)
        self._buf_wkb.append(wkb)
        self.row_count += 1

        if len(self._buf_wkb) >= self.batch_size:
            self._flush()
        return True

    def _flush(self) -> None:
        if not self._buf_wkb:
            return
        arrays: dict[str, pa.Array] = {
            name: pa.array(self._buf_cols[name], type=dtype)
            for name, dtype in self.columns_schema
        }
        arrays["geometry"] = pa.array(self._buf_wkb, type=pa.binary())
        self._writer.write_table(pa.table(arrays, schema=self._schema))
        for lst in self._buf_cols.values():
            lst.clear()
        self._buf_wkb.clear()

    def close(self) -> tuple[int, list[float] | None]:
        """Flush remaining rows, embed GeoParquet v1.1.0 footer metadata, and close."""
        if self._closed:
            return self.row_count, self.bbox
        self._flush()
        if self.row_count == 0:
            empty_arrays: dict[str, pa.Array] = {
                name: pa.array([], type=dtype)
                for name, dtype in self.columns_schema
            }
            empty_arrays["geometry"] = pa.array([], type=pa.binary())
            self._writer.write_table(pa.table(empty_arrays, schema=self._schema))
        self.bbox = (
            [round(self._minx, 6), round(self._miny, 6), round(self._maxx, 6), round(self._maxy, 6)]
            if self.row_count > 0 and self._minx <= self._maxx
            else None
        )
        geo_meta: dict[str, Any] = {
            "version": "1.1.0",
            "primary_column": "geometry",
            "columns": {
                "geometry": {
                    "encoding": "WKB",
                    "geometry_types": sorted(self._geom_types),
                    "crs": EPSG_4326_PROJJSON,
                }
            },
        }
        if self.bbox:
            geo_meta["columns"]["geometry"]["bbox"] = self.bbox
        self._writer.add_key_value_metadata({
            b"geo": json.dumps(geo_meta, separators=(",", ":")).encode("utf-8"),
        })
        self._writer.close()
        self._closed = True
        return self.row_count, self.bbox

    def abort(self) -> None:
        """Close and delete partial Parquet file after an aborted stream."""
        if not self._closed:
            try:
                self._writer.close()
            except Exception:
                pass
            self._closed = True
        self.out_path.unlink(missing_ok=True)


def write_geoparquet(
    features: Iterable[dict[str, Any]],
    out_path: Path,
    *,
    columns_schema: list[tuple[str, pa.DataType]] | None = None,
    compression: str = "zstd",
) -> tuple[int, list[float] | None]:
    """Write GeoJSON Feature iterable into an EPSG:4326 Zstd GeoParquet v1.1.0 file.

    Returns `(row_count, bbox_4)` where `bbox_4` is `[minx, miny, maxx, maxy]` or None if empty.
    Writes a valid schema-complete 0-row GeoParquet when `features` is empty.
    """
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    if columns_schema:
        with StreamingGeoParquetWriter(out_path, columns_schema, compression=compression) as writer:
            for f in features:
                writer.write_feature(f)
        return writer.row_count, writer.bbox

    feat_list = list(features)
    geom_wkb: list[bytes | None] = []
    geom_types: set[str] = set()
    minx = miny = 1e9
    maxx = maxy = -1e9
    prop_rows: list[dict[str, Any]] = []

    for f in feat_list:
        g = f.get("geometry")
        if not g:
            continue
        try:
            shp = shape(g)
            if shp.is_empty:
                continue
            wkb = to_wkb(shp)
            b = shp.bounds
            if b[0] < minx:
                minx = b[0]
            if b[1] < miny:
                miny = b[1]
            if b[2] > maxx:
                maxx = b[2]
            if b[3] > maxy:
                maxy = b[3]
            geom_types.add(shp.geom_type)
            geom_wkb.append(wkb)
            prop_rows.append(f.get("properties") or {})
        except Exception:
            continue

    n_rows = len(geom_wkb)
    bbox = [round(minx, 6), round(miny, 6), round(maxx, 6), round(maxy, 6)] if n_rows > 0 and minx <= maxx else None

    col_names: list[str] = []
    seen_c: set[str] = set()
    for pr in prop_rows:
        for k in pr:
            if k != "geometry" and k not in seen_c:
                seen_c.add(k)
                col_names.append(k)
    arrays: dict[str, pa.Array] = {}
    for c in col_names:
        vals = [pr.get(c) for pr in prop_rows]
        # Normalize mixed types cleanly to string if heterogeneous
        non_null_types = {type(v) for v in vals if v is not None}
        if len(non_null_types) > 1 and not (non_null_types <= {int, float}):
            vals = [str(v) if v is not None else None for v in vals]
        arrays[c] = pa.array(vals)
    arrays["geometry"] = pa.array(geom_wkb, type=pa.binary())
    table = pa.table(arrays)

    geo_meta: dict[str, Any] = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {
            "geometry": {
                "encoding": "WKB",
                "geometry_types": sorted(geom_types),
                "crs": EPSG_4326_PROJJSON,
            }
        },
    }
    if bbox:
        geo_meta["columns"]["geometry"]["bbox"] = bbox

    existing_meta = dict(table.schema.metadata or {})
    existing_meta[b"geo"] = json.dumps(geo_meta, separators=(",", ":")).encode("utf-8")
    table = table.replace_schema_metadata(existing_meta)
    pq.write_table(table, out_path, compression=compression)
    return n_rows, bbox


def read_geoparquet_features(path: Path) -> list[dict[str, Any]]:
    """Read a GeoParquet file back into GeoJSON Feature dicts."""
    table = pq.read_table(path)
    if table.num_rows == 0:
        return []
    geom_col = "geometry"
    meta = table.schema.metadata or {}
    if b"geo" in meta:
        try:
            gm = json.loads(meta[b"geo"].decode("utf-8"))
            geom_col = gm.get("primary_column") or geom_col
        except Exception:
            pass
    if geom_col not in table.column_names:
        for cand in ("geometry", "SHAPE", "geom", "wkb_geometry"):
            if cand in table.column_names:
                geom_col = cand
                break
    prop_cols = [c for c in table.column_names if c != geom_col]
    py_cols = {c: table[c].to_pylist() for c in prop_cols}
    wkb_list = table[geom_col].to_pylist()

    out: list[dict[str, Any]] = []
    for i, wkb in enumerate(wkb_list):
        if not wkb:
            continue
        try:
            shp = from_wkb(wkb)
            if shp.is_empty:
                continue
            props = {c: py_cols[c][i] for c in prop_cols if py_cols[c][i] is not None}
            out.append({"type": "Feature", "geometry": mapping(shp), "properties": props})
        except Exception:
            continue
    return out


# Full US state FIPS & name maps for 2026 USGS GNIS (which uses `state_name` + `state_numeric`, no `state_alpha`)
_FIPS_TO_USPS: dict[str, str] = {
    "01": "AL", "02": "AK", "04": "AZ", "05": "AR", "06": "CA", "08": "CO", "09": "CT",
    "10": "DE", "11": "DC", "12": "FL", "13": "GA", "15": "HI", "16": "ID", "17": "IL",
    "18": "IN", "19": "IA", "20": "KS", "21": "KY", "22": "LA", "23": "ME", "24": "MD",
    "25": "MA", "26": "MI", "27": "MN", "28": "MS", "29": "MO", "30": "MT", "31": "NE",
    "32": "NV", "33": "NH", "34": "NJ", "35": "NM", "36": "NY", "37": "NC", "38": "ND",
    "39": "OH", "40": "OK", "41": "OR", "42": "PA", "44": "RI", "45": "SC", "46": "SD",
    "47": "TN", "48": "TX", "49": "UT", "50": "VT", "51": "VA", "53": "WA", "54": "WV",
    "55": "WI", "56": "WY",
}
_STATE_NAME_TO_USPS: dict[str, str] = {
    "ALABAMA": "AL", "ALASKA": "AK", "ARIZONA": "AZ", "ARKANSAS": "AR", "CALIFORNIA": "CA",
    "COLORADO": "CO", "CONNECTICUT": "CT", "DELAWARE": "DE", "DISTRICT OF COLUMBIA": "DC",
    "FLORIDA": "FL", "GEORGIA": "GA", "HAWAII": "HI", "IDAHO": "ID", "ILLINOIS": "IL",
    "INDIANA": "IN", "IOWA": "IA", "KANSAS": "KS", "KENTUCKY": "KY", "LOUISIANA": "LA",
    "MAINE": "ME", "MARYLAND": "MD", "MASSACHUSETTS": "MA", "MICHIGAN": "MI", "MINNESOTA": "MN",
    "MISSISSIPPI": "MS", "MISSOURI": "MO", "MONTANA": "MT", "NEBRASKA": "NE", "NEVADA": "NV",
    "NEW HAMPSHIRE": "NH", "NEW JERSEY": "NJ", "NEW MEXICO": "NM", "NEW YORK": "NY",
    "NORTH CAROLINA": "NC", "NORTH DAKOTA": "ND", "OHIO": "OH", "OKLAHOMA": "OK", "OREGON": "OR",
    "PENNSYLVANIA": "PA", "RHODE ISLAND": "RI", "SOUTH CAROLINA": "SC", "SOUTH DAKOTA": "SD",
    "TENNESSEE": "TN", "TEXAS": "TX", "UTAH": "UT", "VERMONT": "VT", "VIRGINIA": "VA",
    "WASHINGTON": "WA", "WEST VIRGINIA": "WV", "WISCONSIN": "WI", "WYOMING": "WY",
}


def parse_gnis_zip_for_states(
    gnis_zip_path: Path,
    target_states_upper: set[str] | None = None,
) -> list[dict[str, Any]]:
    """Parse USGS GNIS `DomesticNames_AllStates_Text.zip` or `DomesticNames_National_Text.zip`."""
    rows: list[dict[str, Any]] = []
    with zipfile.ZipFile(gnis_zip_path, "r") as zf:
        txt_members = [m for m in zf.namelist() if m.lower().endswith(".txt") and "domesticnames" in m.lower()]
        if not txt_members:
            txt_members = [m for m in zf.namelist() if m.lower().endswith(".txt")]

        for member in txt_members:
            m_st = re.search(r"_([A-Z]{2})\.txt$", member, re.IGNORECASE)
            file_st = m_st.group(1).upper() if m_st else ""
            if target_states_upper is not None and file_st and file_st not in target_states_upper:
                continue

            with zf.open(member, "r") as raw_fh:
                text_fh = io.TextIOWrapper(raw_fh, encoding="utf-8-sig", errors="replace", newline="")
                reader = csv.DictReader(text_fh, delimiter="|")
                if not reader.fieldnames:
                    continue
                for r in reader:
                    st = (r.get("state_alpha") or r.get("STATE_ALPHA") or "").strip().upper()
                    if len(st) != 2:
                        fips = (r.get("state_numeric") or r.get("STATE_NUMERIC") or "").strip().zfill(2)
                        st = _FIPS_TO_USPS.get(fips, "")
                    if len(st) != 2:
                        sname = (r.get("state_name") or r.get("STATE_NAME") or "").strip().upper()
                        st = _STATE_NAME_TO_USPS.get(sname, file_st)
                    if target_states_upper is not None and st not in target_states_upper:
                        continue
                    fclass = (r.get("feature_class") or r.get("FEATURE_CLASS") or "").strip()
                    kind = GNIS_CLASS_TO_KIND.get(fclass)
                    if not kind:
                        continue
                    name = clean_str(r.get("feature_name") or r.get("FEATURE_NAME"))
                    if not name:
                        continue
                    lat = _parse_float(r.get("prim_lat_dec") or r.get("PRIM_LAT_DEC"))
                    lon = _parse_float(r.get("prim_long_dec") or r.get("PRIM_LONG_DEC"))
                    if lat is None or lon is None or (lat == 0.0 and lon == 0.0):
                        continue
                    if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
                        continue
                    county = clean_str(r.get("county_name") or r.get("COUNTY_NAME"))
                    elev_ft = _parse_float(r.get("elev_in_ft") or r.get("ELEV_IN_FT"))
                    sub_parts = []
                    if county:
                        sub_parts.append(f"{county} County")
                    sub_parts.append(fclass)
                    if elev_ft is not None and elev_ft > 0 and kind in ("PEAK", "PASS"):
                        sub_parts.append(f"{int(round(elev_ft)):,} ft")
                    subtitle = " \u2022 ".join(sub_parts)
                    rows.append({
                        "state_alpha": st,
                        "title": name,
                        "subtitle": subtitle,
                        "kind": kind,
                        "lat": round(lat, 5),
                        "lon": round(lon, 5),
                    })
    return rows


def init_search_db(db_path: Path, seed_places: list[Any] | None = None, reset: bool = True) -> sqlite3.Connection:
    """Create `{st}_search.db` with Outland Maps' exact FTS5 schema (single-thread only!)."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if reset and db_path.exists():
        db_path.unlink()
    for sidecar in (db_path.with_name(db_path.name + "-wal"), db_path.with_name(db_path.name + "-shm")):
        sidecar.unlink(missing_ok=True)
    conn = sqlite3.connect(str(db_path))
    cur = conn.cursor()
    cur.execute("PRAGMA journal_mode=OFF;")
    cur.execute("PRAGMA synchronous=OFF;")
    cur.execute(
        "CREATE TABLE IF NOT EXISTS places ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "title TEXT NOT NULL, "
        "subtitle TEXT NOT NULL, "
        "kind TEXT NOT NULL, "
        "lat REAL NOT NULL, "
        "lon REAL NOT NULL);"
    )
    cur.execute(
        "CREATE VIRTUAL TABLE IF NOT EXISTS places_fts USING fts5("
        "title, subtitle, kind, content='places', content_rowid='id', "
        "tokenize='unicode61 remove_diacritics 2');"
    )
    if reset and seed_places:
        cur.executemany(
            "INSERT INTO places(title, subtitle, kind, lat, lon) VALUES (?,?,?,?,?)",
            seed_places,
        )
    conn.commit()
    return conn


def finalize_search_db(conn: sqlite3.Connection, db_path: Path | None = None) -> dict[str, Any]:
    """Rebuild FTS5, switch to DELETE journal mode, VACUUM, close, and verify read-only access."""
    cur = conn.cursor()
    cur.execute("INSERT INTO places_fts(places_fts) VALUES('rebuild');")
    conn.commit()
    cur.execute("PRAGMA journal_mode=DELETE;")
    cur.execute("VACUUM;")
    conn.commit()
    total_rows = int(cur.execute("SELECT COUNT(*) FROM places;").fetchone()[0])
    by_kind = {
        str(k): int(v)
        for k, v in cur.execute("SELECT kind, COUNT(*) FROM places GROUP BY kind;").fetchall()
    }
    conn.close()

    read_only_ok = True
    if db_path is not None:
        for sidecar in (db_path.with_name(db_path.name + "-wal"), db_path.with_name(db_path.name + "-shm")):
            if sidecar.exists():
                sidecar.unlink(missing_ok=True)
        ro = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            ic = ro.execute("PRAGMA integrity_check;").fetchone()
            read_only_ok = bool(ic and ic[0] == "ok")
        finally:
            ro.close()

    return {
        "totalRows": total_rows,
        "byKind": by_kind,
        "ftsRebuilt": True,
        "readOnlyVerified": read_only_ok,
    }
