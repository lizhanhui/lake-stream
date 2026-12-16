"""Tests for structured reporting, baseline comparison, and regression exit codes."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

_SCRIPTS_DIR = Path(__file__).resolve().parents[2]
if str(_SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS_DIR))

import run_cluster_tests as cli
from test_harness.report import (
    EXIT_FUNCTIONAL_REGRESSION,
    EXIT_OK,
    EXIT_PERFORMANCE_REGRESSION,
    RegressionThresholds,
    compare_runs,
    render_comparison_markdown,
    render_run_markdown,
)


def _sample_run(
    *,
    sha: str = "aaa111",
    a1_status: str = "PASS",
    a1_rto: float = 26.0,
    a1_missing: int = 0,
    a1_write_errs: int = 0,
    prof_ops: float = 350_000.0,
    prof_p99: float = 0.30,
    dens_rss: float = 2.0,
) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "timestamp_utc": "2026-12-16T12:00:00Z",
        "git_sha": sha,
        "git_branch": "develop",
        "git_dirty": False,
        "cluster_name": "tx-3node",
        "cluster_description": "3-node testbed",
        "backend": "raft",
        "dry_run": False,
        "duration_s": 42.0,
        "hosts": [
            {
                "name": "tx1",
                "ssh_host": "tx.dev",
                "advertise_ip": "9.134.132.135",
                "roles": ["stream_manager", "extent_node", "driver"],
                "availability_zone": "az-1",
                "placement_group": "pg-1",
            }
        ],
        "summary": {"total": 3, "pass": 3, "fail": 0, "error": 0, "skip": 0},
        "suites": [
            {
                "suite": "sla",
                "backend": "raft",
                "status": a1_status,
                "duration_s": 12.0,
                "cases": [
                    {
                        "case_id": "A1",
                        "suite": "sla",
                        "backend": "raft",
                        "status": a1_status,
                        "duration_s": 12.0,
                        "metrics": {
                            "outage_write_rto_ms": a1_rto,
                            "primary_write_rto_ms": a1_rto,
                            "outage_read_rto_ms": 19.0,
                            "base_p99_ms": 0.45,
                        },
                        "invariants": {
                            "missing_acked": a1_missing,
                            "corrupted": 0,
                            "offset_gaps": 0,
                            "live_corrupt": 0,
                            "outage_write_errs": a1_write_errs,
                            "verified_acked": 20000,
                        },
                        "details": {"rf": 2, "mode": "active"},
                        "error": "",
                    }
                ],
            },
            {
                "suite": "profiling",
                "backend": "raft",
                "status": "PASS",
                "duration_s": 15.0,
                "cases": [
                    {
                        "case_id": "PIPELINE_CLUSTER_RF3_1K",
                        "suite": "profiling",
                        "backend": "raft",
                        "status": "PASS",
                        "duration_s": 15.0,
                        "metrics": {
                            "ops_s": prof_ops,
                            "mb_s": prof_ops / 1024.0,
                            "p99_ms": prof_p99,
                        },
                        "invariants": {"summary_found": True},
                        "details": {"kind": "pipeline_cluster"},
                        "error": "",
                    }
                ],
            },
            {
                "suite": "density",
                "backend": "raft",
                "status": "PASS",
                "duration_s": 15.0,
                "cases": [
                    {
                        "case_id": "EXP3",
                        "suite": "density",
                        "backend": "raft",
                        "status": "PASS",
                        "duration_s": 15.0,
                        "metrics": {
                            "ops_s": 173_000.0,
                            "peak_rss_gib": dens_rss,
                            "max_vma_count": 95.0,
                        },
                        "invariants": {"arena_overshoot_bytes": 0},
                        "details": {"rf": 3, "streams": 10000},
                        "error": "",
                    }
                ],
            },
        ],
    }


class ReportAndCompareTests(unittest.TestCase):
    def test_clean_comparison_returns_exit_zero_and_respects_noise_floors(self) -> None:
        base = _sample_run(sha="base111", a1_rto=26.0, prof_ops=350_000.0, prof_p99=0.04)
        # Small RTO jitter (+15ms < 25ms floor) and tiny latency bump (+0.04ms < 0.1ms floor)
        # should NOT trip regression alarms.
        cand = _sample_run(sha="cand222", a1_rto=41.0, prof_ops=340_000.0, prof_p99=0.08)
        comp = compare_runs(base, cand, RegressionThresholds())
        self.assertEqual(comp.exit_code, EXIT_OK)
        self.assertEqual(len(comp.functional_regressions), 0)
        self.assertEqual(len(comp.performance_regressions), 0)

        md = render_run_markdown(cand)
        self.assertIn("# Lake Stream Cluster Test Report", md)
        self.assertIn("PIPELINE_CLUSTER_RF3_1K", md)
        diff_md = render_comparison_markdown(comp)
        self.assertIn("**PASS**", diff_md)

    def test_functional_regression_exits_two(self) -> None:
        base = _sample_run(sha="base111")
        cand = _sample_run(sha="cand222", a1_status="FAIL")
        comp = compare_runs(base, cand)
        self.assertEqual(comp.exit_code, EXIT_FUNCTIONAL_REGRESSION)
        self.assertEqual(len(comp.functional_regressions), 1)
        self.assertIn("PASS -> FAIL", comp.functional_regressions[0]["reason"])

        # Hard invariant breach even if status accidentally says PASS.
        cand_rpo = _sample_run(sha="cand333", a1_missing=3, a1_write_errs=2)
        comp_rpo = compare_runs(base, cand_rpo)
        self.assertEqual(comp_rpo.exit_code, EXIT_FUNCTIONAL_REGRESSION)
        self.assertIn("missing_acked=3", comp_rpo.functional_regressions[0]["reason"])
        self.assertIn("outage_write_errs=2", comp_rpo.functional_regressions[0]["reason"])

    def test_performance_regressions_exit_three(self) -> None:
        base = _sample_run(sha="base111", a1_rto=26.0, prof_ops=350_000.0, prof_p99=1.0, dens_rss=2.0)
        cand = _sample_run(sha="cand222", a1_rto=70.0, prof_ops=290_000.0, prof_p99=1.5, dens_rss=2.8)
        comp = compare_runs(base, cand)
        self.assertEqual(comp.exit_code, EXIT_PERFORMANCE_REGRESSION)
        reg_metrics = {d.metric for d in comp.performance_regressions}
        self.assertIn("outage_write_rto_ms", reg_metrics)
        self.assertIn("ops_s", reg_metrics)
        self.assertIn("p99_ms", reg_metrics)
        self.assertIn("peak_rss_gib", reg_metrics)

    def test_cli_compare_exit_codes_and_artifact_output(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base_p = Path(td) / "base.json"
            cand_ok = Path(td) / "cand_ok.json"
            cand_perf = Path(td) / "cand_perf.json"
            cand_func = Path(td) / "cand_func.json"
            diff_md = Path(td) / "diff.md"
            diff_json = Path(td) / "diff.json"

            base_p.write_text(json.dumps(_sample_run(sha="b1")), encoding="utf-8")
            cand_ok.write_text(json.dumps(_sample_run(sha="c1", prof_ops=390_000.0)), encoding="utf-8")
            cand_perf.write_text(json.dumps(_sample_run(sha="c2", prof_ops=250_000.0)), encoding="utf-8")
            cand_func.write_text(json.dumps(_sample_run(sha="c3", a1_status="FAIL")), encoding="utf-8")

            self.assertEqual(
                cli.main([
                    "compare",
                    str(base_p),
                    str(cand_ok),
                    "--out",
                    str(diff_md),
                    "--json-out",
                    str(diff_json),
                ]),
                EXIT_OK,
            )
            self.assertTrue(diff_md.is_file())
            self.assertTrue(diff_json.is_file())
            self.assertIn("Notable Improvements", diff_md.read_text(encoding="utf-8"))

            self.assertEqual(
                cli.main(["compare", str(base_p), str(cand_perf), "--out", str(diff_md)]),
                EXIT_PERFORMANCE_REGRESSION,
            )
            self.assertEqual(
                cli.main(["compare", str(base_p), str(cand_func), "--out", str(diff_md)]),
                EXIT_FUNCTIONAL_REGRESSION,
            )


if __name__ == "__main__":
    unittest.main()
