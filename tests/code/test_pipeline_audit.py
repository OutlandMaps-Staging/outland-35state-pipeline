"""Automated audit & verification entrypoint for Outland Maps 35-state pipeline engines.

Run:
  python tests/code/test_pipeline_audit.py
  python -m unittest discover -s tests/code -v
"""
from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))
import validators as V


class TestPipelineSafetyAudit(unittest.TestCase):
    """Static security, R2 isolation, and syntax checks across all pipeline/ and .github/ code."""

    def test_static_safety_scan_pipeline(self):
        pipeline_dir = ROOT / "pipeline"
        if not pipeline_dir.exists():
            self.skipTest("pipeline/ not created yet")
        res = V.scan_directory_safety(pipeline_dir)
        self.assertTrue(res.ok, f"Safety scan failed:\n" + "\n".join(res.errors))

    def test_static_safety_scan_workflows(self):
        wf_dir = ROOT / ".github"
        if not wf_dir.exists():
            self.skipTest(".github/ not created yet")
        res = V.scan_directory_safety(wf_dir)
        self.assertTrue(res.ok, f"Workflow safety scan failed:\n" + "\n".join(res.errors))

    def test_state_sets_partition_us_50(self):
        self.assertEqual(len(V.PROD_15_STATES), 15)
        self.assertEqual(len(V.TARGET_35_STATES), 35)
        self.assertEqual(V.PROD_15_STATES & V.TARGET_35_STATES, set())
        self.assertEqual(len(V.PROD_15_STATES | V.TARGET_35_STATES), 50)


def run_cli_report() -> int:
    report = {
        "root": str(ROOT),
        "pipeline_exists": (ROOT / "pipeline").exists(),
        "workflows_exist": (ROOT / ".github").exists(),
    }
    if (ROOT / "pipeline").exists():
        p_res = V.scan_directory_safety(ROOT / "pipeline")
        report["pipeline_safety"] = {
            "ok": p_res.ok,
            "scanned_files": p_res.details.get("scanned_files", 0),
            "errors": p_res.errors,
            "warnings": p_res.warnings,
        }
    if (ROOT / ".github").exists():
        w_res = V.scan_directory_safety(ROOT / ".github")
        report["workflows_safety"] = {
            "ok": w_res.ok,
            "scanned_files": w_res.details.get("scanned_files", 0),
            "errors": w_res.errors,
            "warnings": w_res.warnings,
        }
    print(json.dumps(report, indent=2))
    ok = report.get("pipeline_safety", {"ok": True})["ok"] and report.get("workflows_safety", {"ok": True})["ok"]
    return 0 if ok else 1


if __name__ == "__main__":
    if "--json" in sys.argv:
        sys.exit(run_cli_report())
    unittest.main(verbosity=2)
