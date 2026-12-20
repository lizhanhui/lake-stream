"""Tests for ChaosBlade safety guardrails and end-to-end --dry-run orchestration."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

_SCRIPTS_DIR = Path(__file__).resolve().parents[2]
if str(_SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS_DIR))

import run_cluster_tests as cli
from test_harness.suites.chaos import ChaosBladeSafetyError, validate_blade_create_args

CLUSTERS_DIR = _SCRIPTS_DIR / "test_harness" / "clusters"


class SafetyAndDryRunTests(unittest.TestCase):
    def test_disk_profile_requires_explicit_dedicated_farm(self) -> None:
        args = ["run", "--cluster", str(CLUSTERS_DIR / "cloud-split.example.toml"),
                "--profile-journal-s3", "--backend", "mysql"]
        self.assertNotEqual(cli.main(args + ["--suite", "profiling"]), 0)
        self.assertNotEqual(cli.main(args + ["--suite", "sla", "--dry-run"]), 0)
        with tempfile.TemporaryDirectory() as out:
            self.assertEqual(cli.main(args + ["--suite", "profiling", "--dry-run", "--out", out]), 0)
            summary = json.loads((Path(out) / "results.json").read_text())["summary"]
            self.assertEqual(summary["skip"], summary["total"])

    def test_blade_safety_rejects_missing_or_unbounded_timeout(self) -> None:
        with self.assertRaises(ChaosBladeSafetyError):
            validate_blade_create_args(["cpu", "fullload", "--cpu-percent", "90"], {22, 36000})
        with self.assertRaises(ChaosBladeSafetyError):
            validate_blade_create_args(
                ["cpu", "fullload", "--cpu-percent", "90", "--timeout", "9999"], {22, 36000}
            )
        with self.assertRaises(ChaosBladeSafetyError):
            validate_blade_create_args(
                ["cpu", "fullload", "--cpu-percent", "90", "--timeout", "0"], {22, 36000}
            )

    def test_blade_safety_rejects_ssh_ports_and_blanket_network_faults(self) -> None:
        # Blanket NIC drop without explicit port scope is rejected.
        with self.assertRaises(ChaosBladeSafetyError):
            validate_blade_create_args(
                ["network", "loss", "--interface", "eth1", "--percent", "5", "--timeout", "20"],
                {22, 36000},
            )
        # Directly targeting SSH port 36000 is rejected.
        with self.assertRaises(ChaosBladeSafetyError):
            validate_blade_create_args(
                [
                    "network",
                    "drop",
                    "--network-traffic",
                    "out",
                    "--destination-port",
                    "9801,36000",
                    "--timeout",
                    "20",
                ],
                {22, 36000},
            )
        # Targeting port 22 via range is rejected.
        with self.assertRaises(ChaosBladeSafetyError):
            validate_blade_create_args(
                [
                    "network",
                    "delay",
                    "--interface",
                    "eth0",
                    "--local-port",
                    "20-25",
                    "--time",
                    "100",
                    "--timeout",
                    "20",
                ],
                {22, 36000},
            )
        # Scoped Lake Stream ports pass cleanly.
        validate_blade_create_args(
            [
                "network",
                "delay",
                "--interface",
                "eth1",
                "--local-port",
                "9801",
                "--time",
                "200",
                "--timeout",
                "24",
            ],
            {22, 36000},
        )

    def test_blade_safety_restricts_disk_fill(self) -> None:
        for bad_path in ("/", "/data", "/var", "/tmp"):
            with self.assertRaises(ChaosBladeSafetyError):
                validate_blade_create_args(
                    ["disk", "fill", "--path", bad_path, "--reserve", "4", "--timeout", "20"],
                    {22},
                )
        with self.assertRaises(ChaosBladeSafetyError):
            validate_blade_create_args(
                ["disk", "fill", "--path", "/data/silo-k2", "--reserve", "0", "--timeout", "20"],
                {22},
            )
        # Isolated loop subdirectory with positive --reserve and bounded --timeout is allowed.
        validate_blade_create_args(
            ["disk", "fill", "--path", "/data/silo-k2", "--reserve", "4", "--timeout", "22"],
            {22},
        )

    def test_k2_requires_bounded_dedicated_mount(self) -> None:
        from test_harness.suites.chaos import validate_k2_mount

        path = '/data/silo-k2'
        for source in ('/dev/loop2 ext4', 'lake-stream-k2 tmpfs'):
            info = f'{path} {source} 2147483648 4194304'
            self.assertEqual(validate_k2_mount(path, 2048, info), 4194304)
        for info in ('', '/data /dev/loop1 ext4 1024 512',
                     f'{path} /dev/vdb xfs 1024 512', f'{path} tmpfs tmpfs 1024 512',
                     f'{path} /dev/loop1 ext4 2147483649 1024',
                     f'{path} lake-stream-k2 tmpfs 0 0'):
            with self.subTest(info=info), self.assertRaises(ChaosBladeSafetyError):
                validate_k2_mount(path, 2048, info)

    def test_cli_list_and_doctor_dry_run(self) -> None:
        rc = cli.main(["list", "--suite", "all"])
        self.assertEqual(rc, 0)

        rc_doc = cli.main([
            "doctor",
            "--cluster",
            str(CLUSTERS_DIR / "tx-3node.example.toml"),
            "--suite",
            "all",
            "--backend",
            "both",
            "--dry-run",
        ])
        self.assertEqual(rc_doc, 0)

    def test_cli_run_dry_run_all_four_suites_and_both_topologies(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            out_tx = Path(td) / "tx-run"
            rc = cli.main([
                "run",
                "--cluster",
                str(CLUSTERS_DIR / "tx-3node.example.toml"),
                "--suite",
                "all",
                "--backend",
                "both",
                "--dry-run",
                "--out",
                str(out_tx),
            ])
            self.assertEqual(rc, 0)
            results_json = out_tx / "results.json"
            report_md = out_tx / "report.md"
            self.assertTrue(results_json.is_file())
            self.assertTrue(report_md.is_file())

            doc = json.loads(results_json.read_text(encoding="utf-8"))
            self.assertEqual(doc["schema_version"], 1)
            self.assertEqual(doc["cluster_name"], "tx-3node")
            self.assertTrue(doc["dry_run"])
            # 4 suites x 2 backends = 8 SuiteResult entries.
            self.assertEqual(len(doc["suites"]), 8)
            self.assertEqual(doc["summary"]["fail"], 0)
            self.assertEqual(doc["summary"]["error"], 0)
            # RAFT_ELECTION skipped on mysql, passed on raft; K3 skipped on raft, passed on mysql.
            self.assertGreater(doc["summary"]["skip"], 0)
            self.assertGreater(doc["summary"]["pass"], 100)

            # Also test split cloud topology dry-run on selected SLA cases.
            out_cloud = Path(td) / "cloud-run"
            rc2 = cli.main([
                "run",
                "--cluster",
                str(CLUSTERS_DIR / "cloud-split.example.toml"),
                "--suite",
                "sla",
                "--backend",
                "mysql",
                "--cases",
                "A1,A5,B1",
                "--dry-run",
                "--out",
                str(out_cloud),
            ])
            self.assertEqual(rc2, 0)
            doc2 = json.loads((out_cloud / "results.json").read_text(encoding="utf-8"))
            self.assertEqual(doc2["summary"]["total"], 3)
            self.assertEqual(doc2["summary"]["pass"], 3)


if __name__ == "__main__":
    unittest.main()
