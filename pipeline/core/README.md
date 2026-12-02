# `pipeline/core` — Core & Vector Acquisition Engine

Owned by `eng-core`. Built against locked `docs/ARCHITECTURE.md` (§2, §3.2, §5.1, §6.1) and `docs/manifest_schema.json`.

## Modules
- `config.py`: `CoreConfig`, `probe_capabilities()`, `pmtiles`/`tippecanoe`/`tile-join` binary discovery, and fail-closed safety delegation to `pipeline.orchestrator.safety`.
- `schema.py`: Drop-in compatible parcel, 10-layer `public_hunt`, GeoParquet v1.1.0, USGS GNIS, and single-thread SQLite FTS5 (`unicode61 remove_diacritics 2`, `journal_mode=DELETE`) normalizers.
- `download.py`: Cohort-hardened async downloader (multi-connection Range, strict no-Range on `/api/download/v1/` and `/api/v3/datasets/`, HTTP `202` polling, CloudFront browser UA fallback, `files.hawaii.gov` sequential pacing, disk guard).
- `arcgis_fast.py`: Continuous-queue async parallel OID-range ArcGIS harvester with column projection, GeoJSON->EsriJSON fallback, slice checkpointing, and `<= 2%` error gate.
- `vector_tiler.py`: Dual-backend PMTiles v3 MVT compiler (`tippecanoe` on Linux/GHA + pure-Python spec-compliant MVT v2.1 Hilbert-clustered fallback on Windows, verified with `pmtiles verify`).
- `national_bulk.py`: Wave 0 national bulk downloader, GeoParquet normalizer, 35-state TIGER 2025 2-mi buffered polygon generator, OpenFreeMap version pinner, `NationalManifest` emitter, and fast per-state spatial splitter.
- `state_harvester.py`: Bulk-first + REST fallback state Core builder, all 5 Hard QA Gates (run before R2 upload), `StateStagingManifest` + `DropInProdManifest` + `checksums.sha256` emitter.
- `cli.py`: `python -m pipeline.core.cli {fetch-national|build-state|benchmark|probe}`.
