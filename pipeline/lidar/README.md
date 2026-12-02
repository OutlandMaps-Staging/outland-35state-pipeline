# `pipeline/lidar/` — USGS 3DEP LiDAR & High-Res Terrain Acquisition Engine

Owner: `eng-lidar` | Contract: [`docs/ARCHITECTURE.md`](../../docs/ARCHITECTURE.md) §3.4 & §5.3

## Architecture & Guarantees

1. **Exact Drop-In Client Compatibility (`engine.html`):**
   - **Zero pre-rendered hillshade/slope/aspect/contour PMTiles** (100% client-side in `engine.html`).
   - **512×512 RGB Lossless WebP (`VP8L`) Terrarium** (`elev_m = R*256 + G + B/256 - 32768`) written directly into Hilbert-clustered **PMTiles v3** with tight geographic header bounds (`DirectTerrariumPMTilesWriter` — zero SQLite `.mbtiles` intermediate!).
   - **Naming & Size Rules:**
     - Base terrain: `{st}_terrain_z0_12.pmtiles` (`z0–12`).
     - HD LiDAR/3DEP terrain: `{st}_terrain_hd_{6|7|8}-{x}-{y}.pmtiles` (`z13–14`, `<= 2,050,000,000` B; pre-flight directory check auto-splits oversize `z7` -> `z8` BEFORE downloading; **NEVER `z9`**; discards empty ocean blocks `< 16,384` B).

2. **Dual High-Throughput Engines (100% Native Windows + Linux):**
   - **`mapterhorn` (`mapterhorn.py`):** Async pooled HTTP Range PMTiles v3 extractor (16–32 concurrent connections, Hilbert byte-range coalescing, **HTTP/2 enabled — NO `GODEBUG=http2client=0`**) + instant local slicing from cached US `z0–12` PMTiles + optional Go `pmtiles extract` fast-path on Linux GHA. Covers all 35 states including AK (antimeridian-safe) & HI.
   - **`prd-tnm` (`cog_3dep.py` + `sources.py`):** Direct free USGS `s3://prd-tnm` 1m DEM COGs + AK 5m IFSAR composited void-free over `USGS_Seamless_DEM_13.vrt` (~10m) & AK 30m/60m VRTs. Automatically picks optimal internal COG overview IFD, decodes float32 LZW/Deflate/Zstd + Predictor-3 via Pillow C `libtiff` (zero GDAL/rasterio required locally), handles UTM NAD83/WGS84, NAD83 geographic, and Alaska Albers (`EPSG:3338`) projections, normalizes vertical units to orthometric meters, and masks NoData prior to bilinear sampling.
   - **Requester-Pays & Stale-Source Guards:** Hard-blocks `s3://usgs-lidar/` (403 RequesterPays) and `s3://naip-*`, and excludes frozen MPC `3dep-lidar-dtm`/`3dep-seamless` for primary bare-earth DEMs.

3. **Safety, Checkpointing & QA (`guards.py` + `terrarium.py`):**
   - Fail-closed 35-state isolation & `outland-35state-staging` allowlist via `pipeline.orchestrator.safety` + `r2_sync`.
   - Strict `>= 15.0 GiB` free disk floor (`check_disk_free_space`) + guaranteed `ManagedTempDir` cleanup.
   - Schema-valid `ShardCheckpoint` & `ArtifactRecord` emission (`docs/manifest_schema.json`).
   - Post-build binary + pixel QA (`verify_terrarium_pmtiles`: `PMTiles v3`, `clustered=1`, `VP8L`, `512×512`, `-100m <= elev_m <= 6250m`, zero `-9999`/`-32768` NoData cliffs).

## CLI Usage

```bash
python -m pipeline.lidar.engine plan --state wa --out plan_wa.json
python -m pipeline.lidar.engine build-base --state ri --out-dir ./tmp_out --resume
python -m pipeline.lidar.engine build-hd --state wa --bbox -122.90,47.00,-122.84,47.06 --source prd-tnm --out-dir ./tmp_out
python -m pipeline.lidar.engine build-hd --state wa --block 7-20-45 --source mapterhorn --out-dir ./tmp_out --upload-r2 --cleanup --resume
python -m pipeline.lidar.engine benchmark --bbox -122.90,47.00,-122.70,47.15 --state wa --out bench_lidar.json
```
