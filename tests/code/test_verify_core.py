"""Independent verification & live smoke-test suite for eng-core (pipeline/core/)."""
from __future__ import annotations

import asyncio
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import validators as V
import pipeline.core as core_pkg
from pipeline.core import arcgis_fast, cli, config, download, national_bulk, schema, state_harvester


class TestEngCoreStaticAndSafety(unittest.TestCase):
    def test_static_safety_scan(self):
        res = V.scan_directory_safety(ROOT / "pipeline" / "core")
        self.assertTrue(res.ok, res.errors)

    def test_required_exports(self):
        for name in ("fetch_national", "build_state_core", "CoreConfig", "probe_capabilities"):
            self.assertTrue(hasattr(core_pkg, name), f"Missing required export: {name}")

    def test_prod15_states_rejected_and_disk_guard(self):
        for st in ("mt", "id", "wy", "co", "fl", "va"):
            with self.assertRaises(config.StagingIsolationError):
                config.validate_state_code(st)
        r = V.verify_disk_guard_callable(config.assert_disk_space, "C:\\", min_free_gb=15.0)
        self.assertTrue(r.ok, r.errors)

    def test_cohort_download_and_schema_rules(self):
        # ArcGIS Hub v1/v3 MUST avoid Range
        self.assertTrue(download.must_avoid_range("https://hub.arcgis.com/api/download/v1/items/abc/gpkg"))
        self.assertTrue(download.must_avoid_range("https://hub.arcgis.com/api/v3/datasets/xyz/downloads/data"))
        self.assertTrue(download.must_avoid_range("https://example.com/a.zip", accept_ranges=False))
        self.assertFalse(download.must_avoid_range("https://s3.amazonaws.com/bucket/file.parquet"))

        # Multi-URL normalization (MS 2-part list)
        self.assertEqual(download.normalize_url_list(["https://a", "https://b"]), ["https://a", "https://b"])
        self.assertEqual(download.normalize_url_list("https://a"), ["https://a"])
        self.assertEqual(download.normalize_url_list(None), [])

        # NC lowercase aliases
        props, bb = schema.normalize_parcel_properties(
            {"ownname": "JANE DOE", "siteadd": "100 MAIN ST", "mailadd": "PO BOX 1", "parno": "NC-99", "gisacres": 42.5},
            {"type": "Polygon", "coordinates": [[[-79, 35], [-78.9, 35], [-78.9, 35.1], [-79, 35.1], [-79, 35]]]},
            state_upper="NC",
            fallback_id="NC-1",
        )
        self.assertEqual(props["ownerName"], "JANE DOE")
        self.assertEqual(props["parcelId"], "NC-99")
        self.assertEqual(props["situsAddress"], "100 MAIN ST")
        self.assertEqual(props["mailingAddress"], "PO BOX 1")
        self.assertEqual(props["stateCode"], "NC")

        # SC Closed / PAD-US XA easement filter
        self.assertIsNone(schema.normalize_public_land_feature(
            {"type": "Feature", "geometry": {"type": "Polygon", "coordinates": [[[-80, 34], [-79.9, 34], [-79.9, 34.1], [-80, 34]]]}, "properties": {"Pub_Access": "Closed", "Unit_Nm": "Private Easement"}},
            state_name="South Carolina",
        ))
        self.assertIsNone(schema.normalize_public_land_feature(
            {"type": "Feature", "geometry": {"type": "Polygon", "coordinates": [[[-80, 34], [-79.9, 34], [-79.9, 34.1], [-80, 34]]]}, "properties": {"Pub_Access": "XA", "Mang_Name": "NGO"}},
            state_name="South Carolina",
        ))

        # USFS trails geodesic lengthMiles populated
        tr = schema.normalize_trail_feature({
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-122.0, 47.0], [-122.0, 47.05]]},
            "properties": {"TRAIL_NAME": "Ridge Trail", "TRAIL_NO": "101"},
        })
        self.assertIsNotNone(tr)
        self.assertGreater(tr["properties"]["lengthMiles"], 3.0)

        # Polygon access -> Point centroid (mt_fwp_access)
        acc = schema.normalize_access_feature({
            "type": "Feature",
            "geometry": {"type": "Polygon", "coordinates": [[[-90, 45], [-89.9, 45], [-89.9, 45.1], [-90, 45.1], [-90, 45]]]},
            "properties": {"WMA_NAME": "North Marsh WMA"},
        }, agency="MNDNR")
        self.assertIsNotNone(acc)
        self.assertEqual(acc["geometry"]["type"], "Point")

        # Wilderness lowercase wildernessname
        w = schema.normalize_wilderness_feature({
            "type": "Feature",
            "geometry": {"type": "Polygon", "coordinates": [[[-120, 44], [-119.9, 44], [-119.9, 44.1], [-120, 44]]]},
            "properties": {"NAME": "Three Sisters Wilderness", "ACRES": 281190},
        })
        self.assertIsNotNone(w)
        self.assertEqual(w["properties"]["wildernessname"], "Three Sisters Wilderness")


class TestEngCoreContractAndBugChecks(unittest.TestCase):
    def test_r2_national_sync_includes_mvum_trails(self):
        """_sync_national_from_r2_if_needed MUST pull edw_mvum_trails.parquet (used at state_harvester.py:991)."""
        seen_keys: list[str] = []
        with tempfile.TemporaryDirectory() as td:
            with mock.patch("pipeline.orchestrator.r2_sync.object_exists") as m_ex:
                def _rec(key, **kw):
                    seen_keys.append(key)
                    return None
                m_ex.side_effect = _rec
                state_harvester._sync_national_from_r2_if_needed(
                    "r2://outland-35state-staging/national",
                    Path(td),
                    "wa",
                    min_free_gb=15.0,
                )
        self.assertIn(
            "national/usfs/edw_mvum_trails.parquet",
            seen_keys,
            f"_sync_national_from_r2_if_needed omitted national/usfs/edw_mvum_trails.parquet! Pulled: {seen_keys}",
        )

    def test_rest_parcel_slice_failure_over_2pct_fails_qa_and_preserves_resume_file(self):
        """When REST harvest raises >2% slice failure, QA-CORE-PARCELS MUST fail AND partial .geojsonl must stay for resume."""
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            work_dir = td_p / "work"
            norm_dir = td_p / "norm"
            ready_dir = td_p / "ready"
            for d in (work_dir, norm_dir, ready_dir):
                d.mkdir()
            fake_cfg = {
                "name": "Delaware",
                "bbox": [-75.8, 38.4, -75.0, 39.8],
                "parcelUrls": ["https://example.gov/ArcGIS/rest/services/Parcels/MapServer/0"],
            }

            async def fake_fail_harvest(url, out_jl, **kw):
                Path(out_jl).write_text('{"type":"Feature"}\n', encoding="utf-8")
                Path(str(out_jl) + ".ckpt.json").write_text('{"done_slices":["1:100"]}', encoding="utf-8")
                raise RuntimeError("ArcGIS harvest error rate too high: 15/100 slices failed (limit 2%)")

            with mock.patch.object(state_harvester, "harvest_arcgis_layer_async", side_effect=fake_fail_harvest):
                res = asyncio.run(
                    state_harvester._harvest_state_parcels(
                        "de", fake_cfg, work_dir, norm_dir, ready_dir, cleanup_temp=True, build_pmtiles=False
                    )
                )
            # Partial tmp_jl MUST NOT be deleted on failure (breaks .ckpt.json resume!)
            partial_jl = work_dir / "de_parcels_rest_0.geojsonl"
            self.assertTrue(partial_jl.exists(), "Partial REST .geojsonl was deleted in finally: on harvest failure, breaking resume!")
            # AND sliceFailureRatePct MUST reflect failure (>2.0) so QA-CORE-PARCELS fails!
            qa_ok, gates, _ = state_harvester.run_core_qa_gates(
                "de",
                requested_layers={"parcels"},
                basemap_info=None,
                parcels_info=res,
                public_hunt_info=None,
                search_stats=None,
                search_db_path=None,
            )
            self.assertFalse(qa_ok, f"QA-CORE-PARCELS falsely PASSED after >2% REST harvest failure! gates={gates}")


class TestEngCoreLiveSmoke(unittest.TestCase):
    def test_live_de_core_micro_smoke_and_independent_validation(self):
        """Real E2E micro-smoke test: fetch-national (openfreemap,tiger,gnis) + build-state DE small bbox."""
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            nat_work = td_p / "nat_work"
            nat_out = td_p / "nat_out"
            st_work = td_p / "st_work"
            st_out = td_p / "st_out"

            nat_man = national_bulk.fetch_national(
                ROOT / "catalog" / "national_sources.json",
                nat_work,
                nat_out,
                only={"openfreemap", "tiger", "gnis"},
                upload_r2=False,
                cleanup_raw=True,
                min_free_gb=15.0,
            )
            self.assertEqual(nat_man["manifestKind"], "national_manifest")
            # Validate national_manifest.json against Draft 2020-12 schema
            nm_res = V.validate_manifest(nat_out / "national_manifest.json", schema_path=ROOT / "docs" / "manifest_schema.json")
            self.assertTrue(nm_res.ok, nm_res.errors)
            # Verify all 35 buffered polygons created
            polys = list((nat_out / "tiger" / "state_polys").glob("*_buffered_2mi.geojson"))
            self.assertEqual(len(polys), 35, f"Expected 35 state polygons, found {len(polys)}")

            # Build Delaware micro-bbox (Dover area)
            cfg = config.CoreConfig(
                work_dir=st_work,
                out_dir=st_out,
                national_cache_dir=nat_out,
                min_free_gb=15.0,
                max_concurrency=8,
                cleanup_temp=True,
                build_pmtiles=True,
                upload_r2=False,
                resume=True,
                max_parcel_features=200,
                clip_bbox=(-75.58, 39.12, -75.48, 39.20),
            )
            st_man = state_harvester.build_state_core(
                "de",
                ROOT / "catalog" / "registry_35states.json",
                ROOT / "catalog" / "national_sources.json",
                nat_out,
                cfg,
            )
            self.assertTrue(st_man["qaPassed"], f"DE Core QA failed: {st_man['qaGates']}")

            st_root = st_out / "states" / "de"
            # 1. Validate staging_manifest.json & manifest.dropin.json against locked schema
            for mfile in ("staging_manifest.json", "manifest.dropin.json"):
                mr = V.validate_manifest(st_root / mfile, schema_path=ROOT / "docs" / "manifest_schema.json")
                self.assertTrue(mr.ok, f"{mfile}: {mr.errors}")

            # 2. Validate dual-property de_regions_buffered.geojson
            rr = V.validate_regions_geojson(st_root / "regions" / "de_regions_buffered.geojson")
            self.assertTrue(rr.ok, rr.errors)

            # 3. Independently validate all 3 PMTiles (basemap, parcels, public_hunt)
            bm_r = V.validate_pmtiles(
                st_root / "ready" / "de_basemap.pmtiles",
                expected_tile_type="mvt",
                expected_min_zoom=0,
                max_zoom_at_least=14,
                expected_bbox=[-75.6, 39.1, -75.4, 39.25],
                required_vector_layers=["transportation", "place"],
            )
            self.assertTrue(bm_r.ok, f"basemap: {bm_r.errors}")

            pc_r = V.validate_pmtiles(
                st_root / "ready" / "de_parcels.pmtiles",
                expected_tile_type="mvt",
                expected_min_zoom=10,
                expected_max_zoom=14,
                require_clustered=True,
                expected_bbox=[-75.6, 39.1, -75.4, 39.25],
                required_vector_layers=["parcels"],
            )
            self.assertTrue(pc_r.ok, f"parcels: {pc_r.errors}")

            ph_r = V.validate_pmtiles(
                st_root / "ready" / "de_public_hunt.pmtiles",
                expected_tile_type="mvt",
                expected_min_zoom=5,
                expected_max_zoom=13,
                require_clustered=True,
                required_vector_layers=V.PUBLIC_HUNT_LEGACY_LAYERS,
            )
            self.assertTrue(ph_r.ok, f"public_hunt: {ph_r.errors}")

            # 4. Independently validate de_search.db (SQLite FTS5, journal_mode=DELETE, >=1000 rows)
            db_r = V.validate_sqlite_search_db(
                st_root / "ready" / "de_search.db",
                min_rows=1000,
                expected_bbox=[-75.8, 38.4, -75.0, 39.8],
                require_no_wal=True,
            )
            self.assertTrue(db_r.ok, f"search.db: {db_r.errors}")

            # 5. Independently validate normalized GeoParquets
            pq_r = V.validate_parquet(
                st_root / "normalized" / "de_parcels.parquet",
                required_columns=["parcelId", "ownerName", "isGov", "stateCode", "bbox", "geometry"],
                min_rows=10,
                require_geoparquet=True,
            )
            self.assertTrue(pq_r.ok, f"de_parcels.parquet: {pq_r.errors}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
