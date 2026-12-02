# HD Satellite Acquisition Engine (`pipeline/sat/`)

High-speed, resume-safe, direct-COG-to-PMTiles satellite imagery pipeline for Outland Maps' 35-state expansion (`docs/ARCHITECTURE.md` §3.3 & §5.2).

## Key Speedups vs. 15-State Pipeline
1. **Single-Pass Direct-COG Pyramid (`--layers hd,z17`)**: Reads Microsoft Planetary Computer USDA NAIP COGs (HTTP/2 range reads, multi-cycle compositing for partial-year states `me`/`nd`/`wv`) ONCE per `z14` super-tile (`2048x2048`) to emit `z17` (`q=74`) AND in-memory masked 2x2 downsampled `z16 -> z15 -> z14` (`q=75`) — eliminating slow `USGSImageryOnly` tile-by-tile scraping (`3.5h/region`) and deprecated `USGSNAIPPlus/ImageServer` (`0.015 MB/s`).
2. **Standalone Fast Overview Mode (`--layers hd`)**: Reads directly from COG internal overviews at `1024x1024` (or `512x512` for AK `z14-15`), cutting pixel/network volume 4x–16x.
3. **Zero-MBTiles Direct Hilbert-Clustered PMTiles v3 Writer (`pmtiles_stream.py`)**: Schedules `z14` super-tiles in Hilbert order through a zero-barrier continuous `ThreadPoolExecutor` + reorder buffer straight into `DirectPMTilesWriter` (`clustered=1`, `int_comp=gzip`, `tile_comp=none`, `tile_type=webp`, tight header bbox, inline streaming SHA-256). Cuts peak scratch disk in half (eliminating SQLite `.mbtiles` + `pmtiles convert` + extra SHA-256 read pass) and supports durable intra-part resume-after-interrupt!
4. **Geographic Routing & Policy Guards (`sources.py`, `guards.py`)**:
   - **33 CONUS states + HI Big Island**: Planetary Computer NAIP COGs (opt-in `--prefer-state-cog` for KY `s3://kyfromabove` & VT `s3://vtopendata-prd`).
   - **Alaska (`ak`)**: AWS Open Data `s3://sentinel-cogs` Sentinel-2 L2A 10m COGs (antimeridian-safe, Copernicus Open Data), statewide HD capped at `z14-15`, statewide `z17` skipped by policy (`skipped_policy`).
   - **Hawaii outer islands**: Sentinel-2 + `USGSImageryOnly` up to `z16`, `z17` skipped by policy; blocks Maxar NextView (`Vivid_2022`/`WV2_2018`), AK SDMI SPOT, and AWS NAIP requester-pays buckets (`403`).
   - **Production Isolation & Disk Guard**: Hard-locked to the 35 expansion states & `outland-35state-staging`, enforcing `>= 15.0 GiB` local free space floor.

## Modules
- `pmtiles_stream.py`: `DirectPMTilesWriter` (Hilbert-clustered streaming PMTiles v3 + resumable journal + inline SHA-256) & `verify_sat_pmtiles`.
- `guards.py`: Disk floor (`>= 15 GiB`), managed temp cleanup, R2/state isolation, and requester-pays / commercial EULA URL blocklist.
- `sources.py`: MPC NAIP STAC (multi-cycle quad compositing), AWS Earth Search Sentinel-2 L2A COGs, KY/VT state COGs, and `resolve_imagery_route`.
- `cog_engine.py`: `plan_state_sat`, `build_sat_part`, continuous zero-barrier worker pool, and vectorized masked 2x2 pyramid downsampler.
- `benchmark_sat.py`: Head-to-head micro-benchmark (`NEW` vs `OLD v2 MBTiles` vs `OLD v1 USGSNAIPPlus/ImageServer` vs `OLD USGSImageryOnly`).
- `cli.py`: `python -m pipeline.sat.cli {plan|build-part|benchmark|verify}`.
