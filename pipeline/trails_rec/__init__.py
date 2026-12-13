"""Outland Maps Phase 1 Trails & Riding Destinations ETL package.

Strict ODbL Collective Database isolation:
- `gov_builder.py` produces 100% Public-Domain / Non-ODbL packs (`{st}_trails_gov.*`).
- `osm_builder.py` produces 100% Pure-ODbL 1.0 packs (`{st}_trails_osm.*`).
- `common_trails.py` provides shared R2 routing, SQLite FTS5 search DB builder,
  fast PMTiles v3 MVT compiler, and 50-state geometry/Wilderness clip helpers.
"""
