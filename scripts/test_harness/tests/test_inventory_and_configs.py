"""Tests for TOML cluster inventory validation, credentials security, and config rendering."""

from __future__ import annotations

import sys
import tempfile
import tomllib
import unittest
from pathlib import Path

_SCRIPTS_DIR = Path(__file__).resolve().parents[2]
if str(_SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS_DIR))

from test_harness.cluster import (
    ClusterProfile,
    nodes_meet_liveness,
    render_extent_node_toml,
    render_lake_broker_toml,
    render_partition_manager_toml,
    render_stream_manager_toml,
)
from test_harness.suites.sla import SLA_SCENARIOS
from test_harness.inventory import (
    InventoryError,
    load_env_file,
    load_inventory,
    parse_inventory_dict,
)

CLUSTERS_DIR = _SCRIPTS_DIR / "test_harness" / "clusters"


class InventoryAndConfigTests(unittest.TestCase):
    def test_disk_profile_uses_per_node_space_without_changing_recovery(self) -> None:
        from test_harness.cluster import profiling_ring_bytes

        inv = load_inventory(CLUSTERS_DIR / "cloud-split.example.toml")
        gib = 1024**3
        self.assertEqual(profiling_ring_bytes(195 * gib + 123), 193 * gib)
        with self.assertRaises(ValueError):
            profiling_ring_bytes(2 * gib)
        profile = ClusterProfile(enable_journal=True, size_journal_from_disk=True,
                                 journal_sizes={"en1": 193 * gib, "en2": 191 * gib})
        for name, expected in profile.journal_sizes.items():
            cfg = render_extent_node_toml(inv, inv.host_by_name(name), "mysql", profile, "test")
            self.assertEqual(tomllib.loads(cfg)["journal_size_bytes"], expected)
        self.assertEqual(ClusterProfile().journal_size_bytes, 64 * 1024**2)

    def test_load_tx_3node_example_inventory(self) -> None:
        inv = load_inventory(CLUSTERS_DIR / "tx-3node.example.toml")
        self.assertEqual(inv.name, "tx-3node")
        self.assertEqual(len(inv.stream_managers()), 3)
        self.assertEqual(len(inv.extent_nodes()), 3)
        self.assertEqual(len(inv.brokers()), 3)
        self.assertEqual(inv.driver().name, "tx1")
        self.assertEqual(inv.all_ssh_ports(), {22, 36000})
        self.assertEqual(inv.sm_addrs("mysql"), ["9.134.132.135:9800"])
        self.assertEqual(
            inv.sm_addrs("raft"),
            ["9.134.132.135:9800", "9.134.135.80:9800", "21.6.29.178:9800"],
        )

    def test_load_cloud_split_example_inventory(self) -> None:
        inv = load_inventory(CLUSTERS_DIR / "cloud-split.example.toml")
        self.assertEqual(inv.name, "cloud-split")
        self.assertEqual([h.name for h in inv.stream_managers()], ["mgr"])
        self.assertEqual([h.name for h in inv.extent_nodes()], ["en1", "en2", "en3", "en4"])
        self.assertEqual([h.name for h in inv.brokers()], ["en1", "en2", "en3", "en4"])
        self.assertEqual(inv.driver().name, "en5")
        self.assertFalse(inv.s3.path_style)

    def test_rejects_literal_secret_keys_in_toml(self) -> None:
        bad = {
            "cluster": {"name": "bad", "driver_host": "n1"},
            "mysql": {"host": "127.0.0.1", "mysql_password": "leaked"},
            "hosts": [
                {
                    "name": "n1",
                    "ssh_host": "n1.local",
                    "advertise_ip": "10.0.0.1",
                    "roles": ["stream_manager", "extent_node", "driver"],
                }
            ],
        }
        with self.assertRaises(InventoryError) as ctx:
            parse_inventory_dict(bad)
        self.assertIn("forbidden literal credential key", str(ctx.exception))

    def test_credentials_resolution_and_forbidden_defaults(self) -> None:
        inv = load_inventory(CLUSTERS_DIR / "tx-3node.example.toml")

        # Missing env vars must fail fast.
        with self.assertRaises(InventoryError) as ctx:
            inv.resolve_credentials({}, require_mysql=True, require_s3=True)
        self.assertIn("MYSQL_PASSWORD", str(ctx.exception))
        self.assertIn("AWS_ACCESS_KEY_ID", str(ctx.exception))

        # Forbidden default MinIO credentials must be rejected.
        with self.assertRaises(InventoryError) as ctx:
            inv.resolve_credentials(
                {
                    "MYSQL_PASSWORD": "test-only-db-token",
                    "AWS_ACCESS_KEY_ID": "minioadmin",
                    "AWS_SECRET_ACCESS_KEY": "custom-non-default-token",
                },
                require_mysql=True,
                require_s3=True,
            )
        self.assertIn("forbidden default/placeholder", str(ctx.exception))

        # Valid non-default credentials resolve and redact repr/str.
        creds = inv.resolve_credentials(
            {
                "MYSQL_PASSWORD": "custom-db-value-991",
                "AWS_ACCESS_KEY_ID": "custom-ak-value-991",
                "AWS_SECRET_ACCESS_KEY": "custom-sk-value-991",
            },
            require_mysql=True,
            require_s3=True,
        )
        self.assertNotIn("custom-db-value-991", repr(creds))
        self.assertNotIn("custom-ak-value-991", str(creds))
        self.assertNotIn("custom-sk-value-991", repr(creds))

    def test_dotenv_example_parses_and_rejects_placeholder_if_used_as_secret(self) -> None:
        parsed = load_env_file(CLUSTERS_DIR / ".env.example")
        self.assertIn("MYSQL_PASSWORD", parsed)
        self.assertIn("AWS_ACCESS_KEY_ID", parsed)
        self.assertIn("AWS_SECRET_ACCESS_KEY", parsed)
        inv = load_inventory(CLUSTERS_DIR / "tx-3node.example.toml")
        with self.assertRaises(InventoryError):
            inv.resolve_credentials(parsed, require_mysql=True, require_s3=True)

    def test_rendered_tomls_are_valid_and_secret_free(self) -> None:
        inv = load_inventory(CLUSTERS_DIR / "tx-3node.example.toml")
        profile = ClusterProfile(
            case_tag="a1",
            heartbeat_interval_ms=1000,
            controller_interval_ms=1000,
            start_brokers=True,
        )

        sm_mysql = render_stream_manager_toml(
            inv, inv.stream_managers()[0], "mysql", profile, "ls_db_a1", "/data/raft"
        )
        parsed_mysql = tomllib.loads(sm_mysql)
        self.assertEqual(parsed_mysql["metadata_backend"], "mysql")
        self.assertEqual(parsed_mysql["controller_interval_ms"], 1000)
        self.assertNotIn("mysql_password", parsed_mysql)

        sm_raft = render_stream_manager_toml(
            inv, inv.stream_managers()[1], "raft", profile, "ls_db_a1", "/data/raft"
        )
        parsed_raft = tomllib.loads(sm_raft)
        self.assertEqual(parsed_raft["metadata_backend"], "raft")
        self.assertEqual(parsed_raft["raft_node_id"], 2)
        self.assertEqual(len(parsed_raft["raft_peers"]), 3)
        self.assertIn("rocksdb", parsed_raft)
        self.assertEqual(parsed_raft["rocksdb"]["compression"], "lz4")

        en_toml = render_extent_node_toml(
            inv, inv.extent_nodes()[0], "raft", profile, "ns-run1-a1"
        )
        parsed_en = tomllib.loads(en_toml)
        self.assertEqual(parsed_en["node_id"], "en-tx1")
        self.assertEqual(parsed_en["cloud_vendor"], "")
        self.assertEqual(len(parsed_en["stream_manager_addrs"]), 3)
        self.assertEqual(parsed_en["s3_namespace"], "ns-run1-a1")
        self.assertNotIn("journal_path", parsed_en)
        self.assertNotIn("aws_access_key_id", en_toml.lower())
        self.assertNotIn("aws_secret_access_key", en_toml.lower())

        pm_toml = render_partition_manager_toml(inv.stream_managers()[0], "/data/pm-raft")
        parsed_pm = tomllib.loads(pm_toml)
        self.assertEqual(parsed_pm["metadata_backend"], "raft")
        self.assertEqual(parsed_pm["cluster"], "lake-stream-harness")
        self.assertTrue(parsed_pm["raft_bootstrap"])

        br_toml = render_lake_broker_toml(
            inv, inv.brokers()[0], "mysql", profile, "ls_db_a1"
        )
        parsed_br = tomllib.loads(br_toml)
        self.assertEqual(parsed_br["broker_id"], 1)
        self.assertEqual(parsed_br["cluster_id"], parsed_pm["cluster"])
        self.assertEqual(
            parsed_br["partition"],
            {
                "manager_addrs": inv.pm_addrs(),
                "port": 7921,
                "rpc_key_env": "LAKE_PS_RPC_KEY",
                "timeout_ms": 5000,
            },
        )
        self.assertNotIn("local_kv", parsed_br)
        self.assertNotIn("host", parsed_br["partition"])
        self.assertNotIn("mysql_password", parsed_br)

    def test_journal_s3_extent_node_toml_sets_ring_and_disables_time_flush(self) -> None:
        inv = load_inventory(CLUSTERS_DIR / "tx-3node.example.toml")
        host = inv.extent_nodes()[0]
        profile = ClusterProfile(
            case_tag="j1",
            enable_journal=True,
            flush_interval_secs=0,
            journal_size_bytes=64 * 1024 * 1024,
            journal_io_depth=32,
            journal_max_batch_bytes=128 * 1024,
            journal_direct_io=True,
        )
        en_toml = render_extent_node_toml(inv, host, "mysql", profile, "ns-j1")
        parsed = tomllib.loads(en_toml)
        self.assertEqual(parsed["flush_interval_secs"], 0)
        self.assertEqual(
            parsed["journal_path"],
            "/data/lake-stream-harness/journal/en-tx1.ring",
        )
        self.assertEqual(parsed["journal_size_bytes"], 64 * 1024 * 1024)
        self.assertEqual(parsed["journal_io_depth"], 32)
        self.assertEqual(parsed["journal_max_batch_bytes"], 128 * 1024)
        self.assertIs(parsed["journal_direct_io"], True)
        self.assertNotIn("aws_access_key_id", en_toml.lower())
        self.assertNotIn("aws_secret_access_key", en_toml.lower())

    def test_journal_rpo_scenarios_disable_heal_replica_and_liveness_checks_incarnation(
        self,
    ) -> None:
        j_cases = {s.case_id: s for s in SLA_SCENARIOS if s.case_id in ("J1", "J2", "J3")}
        self.assertEqual(set(j_cases), {"J1", "J2", "J3"})
        for s in j_cases.values():
            self.assertEqual(s.secondary_heal_grace_secs, 0)
            self.assertEqual(s.flush_interval_secs, 0)
            self.assertTrue(s.enable_journal)

        prev = {"en-tx1": 101, "en-tx2": 102}
        stale = [
            {"node_id": "en-tx1", "state": "Alive", "incarnation_id": 101, "journal_enabled": True},
            {"node_id": "en-tx2", "state": "Alive", "incarnation_id": 102, "journal_enabled": True},
        ]
        self.assertFalse(
            nodes_meet_liveness(
                stale, 2, previous_incarnations=prev, require_journal_enabled=True
            )
        )
        partial = [
            {"node_id": "en-tx1", "state": "Alive", "incarnation_id": 201, "journal_enabled": True},
            {"node_id": "en-tx2", "state": "Alive", "incarnation_id": 102, "journal_enabled": True},
        ]
        self.assertFalse(
            nodes_meet_liveness(
                partial, 2, previous_incarnations=prev, require_journal_enabled=True
            )
        )
        no_journal = [
            {"node_id": "en-tx1", "state": "Alive", "incarnation_id": 201, "journal_enabled": True},
            {"node_id": "en-tx2", "state": "Alive", "incarnation_id": 202, "journal_enabled": False},
        ]
        self.assertFalse(
            nodes_meet_liveness(
                no_journal, 2, previous_incarnations=prev, require_journal_enabled=True
            )
        )
        fresh = [
            {"node_id": "en-tx1", "state": "Alive", "incarnation_id": 201, "journal_enabled": True},
            {"node_id": "en-tx2", "state": "Alive", "incarnation_id": 202, "journal_enabled": True},
        ]
        self.assertTrue(
            nodes_meet_liveness(
                fresh, 2, previous_incarnations=prev, require_journal_enabled=True
            )
        )

    def test_load_env_file_handles_quotes_and_export(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / ".env"
            p.write_text(
                '# comment\nexport FOO="bar baz"\nPLAIN=123\nSINGLE=\'abc\'\n',
                encoding="utf-8",
            )
            env = load_env_file(p)
            self.assertEqual(env, {"FOO": "bar baz", "PLAIN": "123", "SINGLE": "abc"})


if __name__ == "__main__":
    unittest.main()
