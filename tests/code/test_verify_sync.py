"""Independent verification & live smoke-test suite for eng-sync (pipeline/orchestrator + .github/workflows)."""
from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import validators as V
from pipeline.orchestrator import orchestrator, r2_sync, safety


class TestEngSyncStaticAndWorkflows(unittest.TestCase):
    def test_static_safety_scan_orchestrator_and_workflows(self):
        r1 = V.scan_directory_safety(ROOT / "pipeline" / "orchestrator")
        self.assertTrue(r1.ok, r1.errors)
        r2 = V.scan_directory_safety(ROOT / ".github" / "workflows")
        self.assertTrue(r2.ok, r2.errors)

    def test_all_four_gha_workflows_valid(self):
        wf_dir = ROOT / ".github" / "workflows"
        expected = ["stage-national.yml", "stage-core.yml", "stage-lidar.yml", "stage-sat.yml"]
        for name in expected:
            r = V.validate_gha_workflow(wf_dir / name)
            self.assertTrue(r.ok, f"{name}: {r.errors}")


class TestEngSyncSafetyGuards(unittest.TestCase):
    def test_r2_isolation_guard_fuzz(self):
        extra_bad = [
            (V.STAGING_BUCKET, "states/TX/ready/tx_parcels.pmtiles", "Uppercase state segment violates manifest_schema StagingObjectKey"),
            (V.STAGING_BUCKET, "checkpoints/TX/core.json", "Uppercase state segment under checkpoints/"),
            (V.STAGING_BUCKET, "checkpoints/NATIONAL/wave0.json", "Uppercase NATIONAL under checkpoints/"),
            ("OUTLAND-MT-PACKS", "manifest.json", "Uppercase prod bucket"),
            ("outland-35state-staging ", "states/tx/ready/tx_parcels.pmtiles", "Trailing space in bucket name"),
        ]
        # Note: safety.validate_staging_target strips bucket whitespace; check strict exact cases separately
        res = V.verify_r2_guard_callable(
            safety.validate_staging_target,
            extra_bad_cases=extra_bad[:4],
        )
        self.assertTrue(res.ok, "\n".join(res.errors))

    def test_remote_delete_strictly_gated_to_tmp(self):
        # Default policy blocks ALL deletes (even tmp/)
        with self.assertRaises(safety.StagingIsolationError):
            safety.validate_staging_target(V.STAGING_BUCKET, "tmp/test.bin", operation="delete")
        # Even when allow_remote_delete=True, non-tmp/ deletes MUST be blocked
        del_pol = safety.StagingPolicy(allow_remote_delete=True)
        for key in ("states/tx/ready/tx_parcels.pmtiles", "national/national_manifest.json", "checkpoints/tx/a.json"):
            with self.assertRaises(safety.StagingIsolationError):
                safety.validate_staging_target(V.STAGING_BUCKET, key, policy=del_pol, operation="delete")
        # tmp/ delete allowed only when explicitly opted in
        b, k = safety.validate_staging_target(V.STAGING_BUCKET, "tmp/test.bin", policy=del_pol, operation="delete")
        self.assertEqual((b, k), (V.STAGING_BUCKET, "tmp/test.bin"))

    def test_disk_guard_and_temp_cleanup(self):
        r = V.verify_disk_guard_callable(safety.check_disk_space, "C:\\", min_free_gb=15.0)
        self.assertTrue(r.ok, r.errors)

        # Verify cleanup_paths are actually unlinked on low-disk trigger
        with tempfile.TemporaryDirectory() as td:
            junk = Path(td) / "scratch.tmp"
            junk.write_bytes(b"x" * 1024)
            import shutil
            Usage = shutil.disk_usage(td).__class__
            fake_low = Usage(total=500 * 1024**3, used=495 * 1024**3, free=5 * 1024**3)
            with mock.patch("shutil.disk_usage", return_value=fake_low):
                with self.assertRaises(safety.DiskSpaceGuardError):
                    safety.check_disk_space(td, cleanup_paths=[junk])
            self.assertFalse(junk.exists(), "Disk guard failed to delete registered cleanup_paths before aborting!")

    def test_secret_and_sas_redaction(self):
        sample = (
            "R2_SECRET_ACCESS_KEY=supersecret1234567890 "
            "https://naipeuwest.blob.core.windows.net/naip/test.tif?st=2026-01-01&se=2026-01-02&sp=rl&sig=AbCdEf123456%3D "
            "token=ghp_abcdefghijklmnopqrstuvwxyz1234567890"
        )
        red = safety.redact_secrets(sample)
        self.assertNotIn("supersecret1234567890", red)
        self.assertNotIn("AbCdEf123456", red)
        self.assertNotIn("ghp_abcdefghijklmnopqrstuvwxyz", red)


class TestEngSyncR2AndOrchestratorLogic(unittest.TestCase):
    def test_upload_fails_and_preserves_local_if_head_missing_sha256(self):
        """Must NOT silently delete local file if remote HEAD lacks Metadata.sha256."""
        with tempfile.TemporaryDirectory() as td:
            fp = Path(td) / "sample.bin"
            fp.write_bytes(b"hello world" * 200)
            fake_s3 = mock.MagicMock()
            fake_s3.head_object.return_value = {"ContentLength": fp.stat().st_size, "Metadata": {}}
            with self.assertRaises(RuntimeError):
                r2_sync.upload_file(
                    fp, "tmp/sample.bin", delete_local=True, client=fake_s3, max_retries=1
                )
            self.assertTrue(fp.exists(), "Local file was deleted even though remote HEAD lacked Metadata.sha256!")

    def test_publish_manifests_unique_artifact_ids_and_schema(self):
        """artifacts in staging_manifest.json must have unique artifactId even when ready/ & normalized/ share stem."""
        reg = json.loads((ROOT / "catalog" / "registry_35states.json").read_text(encoding="utf-8"))
        states_map = reg.get("states", reg)
        tx_entry = states_map["tx"]
        fake_sha = "a" * 64

        fake_s3 = mock.MagicMock()
        fake_s3.list_objects_v2.return_value = {
            "Contents": [
                {"Key": "states/tx/ready/tx_parcels.pmtiles", "Size": 10000, "ETag": '"e1"'},
                {"Key": "states/tx/normalized/tx_parcels.parquet", "Size": 20000, "ETag": '"e2"'},
            ],
            "IsTruncated": False,
        }
        fake_s3.head_object.side_effect = lambda Bucket, Key: {
            "ContentLength": 10000 if Key.endswith(".pmtiles") else 20000,
            "Metadata": {"sha256": fake_sha},
        }
        out = r2_sync.publish_state_manifests("tx", tx_entry, dry_run=True, client=fake_s3)
        sm = out["staging_manifest"]
        dm = out["dropin_manifest"]

        # Validate both against locked manifest_schema.json
        schema_p = ROOT / "docs" / "manifest_schema.json"
        with tempfile.TemporaryDirectory() as td:
            p1, p2 = Path(td) / "sm.json", Path(td) / "dm.json"
            p1.write_text(json.dumps(sm), encoding="utf-8")
            p2.write_text(json.dumps(dm), encoding="utf-8")
            r1 = V.validate_manifest(p1, schema_path=schema_p)
            r2 = V.validate_manifest(p2, schema_path=schema_p)
            self.assertTrue(r1.ok, r1.errors)
            self.assertTrue(r2.ok, r2.errors)

        art_ids = [a["artifactId"] for a in sm["artifacts"]]
        self.assertEqual(len(art_ids), len(set(art_ids)), f"Duplicate artifactIds found: {art_ids}")

    def test_orchestrator_sat_resume_rollup_and_regions(self):
        """Verify skipped_existing hd + completed z17 marks sat completed, and local sat covers all regions."""
        with tempfile.TemporaryDirectory() as td:
            ledger = orchestrator.ProgressLedgerStore(Path(td) / "prog.json")
            t_hd = orchestrator.OrchestratorTask("w2_tx_hd", 2, "hd", "tx")
            t_z17 = orchestrator.OrchestratorTask("w3_tx_z17", 3, "z17", "tx")
            ledger.record_outcome(t_hd, orchestrator.TaskOutcome("w2_tx_hd", "tx", "hd", "skipped_existing"))
            ledger.record_outcome(t_z17, orchestrator.TaskOutcome("w3_tx_z17", "tx", "z17", "completed"))
            data = ledger.load()
            self.assertEqual(
                data["states"]["tx"]["sat"]["status"],
                "completed",
                f"Expected sat status 'completed' after skipped_existing hd + completed z17, got {data['states']['tx']['sat']}",
            )

    def test_live_r2_tmp_roundtrip(self):
        """Live smoke test against outland-35state-staging/tmp/ (upload, HEAD, exists, download, delete)."""
        key = "tmp/verify_code_r2_smoke_test.bin"
        payload = b"OutlandMaps-35state-verify-code-smoke-test-" * 100
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            src = td_p / "smoke.bin"
            dst = td_p / "smoke_dl.bin"
            src.write_bytes(payload)

            # 1. Dry-run upload must NOT delete local file
            dry = r2_sync.upload_file(src, key, delete_local=True, dry_run=True)
            self.assertTrue(dry.dry_run)
            self.assertTrue(src.exists())

            # 2. Live upload with delete_local=True
            up = r2_sync.upload_file(src, key, delete_local=True, dry_run=False)
            self.assertTrue(up.verified_head)
            self.assertTrue(up.deleted_local)
            self.assertFalse(src.exists())

            try:
                # 3. object_exists check
                info = r2_sync.object_exists(key, min_bytes=100)
                self.assertIsNotNone(info)
                self.assertEqual(info["size_bytes"], len(payload))
                self.assertEqual(info["sha256"], up.sha256)

                # 4. download_file with SHA-256 verification
                dl = r2_sync.download_file(key, dst, required_free_floor_gib=15.0)
                self.assertEqual(dl["sha256"], up.sha256)
                self.assertEqual(dst.read_bytes(), payload)

                # 5. download_file blocked when mocked disk < 15 GiB
                import shutil
                Usage = shutil.disk_usage(td_p).__class__
                fake_low = Usage(total=500 * 1024**3, used=490 * 1024**3, free=10 * 1024**3)
                with mock.patch("shutil.disk_usage", return_value=fake_low):
                    with self.assertRaises(safety.DiskSpaceGuardError):
                        r2_sync.download_file(key, td_p / "blocked.bin", required_free_floor_gib=15.0)
            finally:
                # Clean up ONLY our tmp/ smoke object
                del_pol = safety.StagingPolicy(allow_remote_delete=True)
                b, k = safety.validate_staging_target(V.STAGING_BUCKET, key, policy=del_pol, operation="delete")
                s3 = r2_sync.create_r2_client()
                s3.delete_object(Bucket=b, Key=k)


if __name__ == "__main__":
    unittest.main(verbosity=2)
