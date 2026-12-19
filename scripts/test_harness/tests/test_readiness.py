"""Offline regression tests for the Linux readiness suite."""
import ipaddress
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(SCRIPTS))
import run_cluster_tests as cli
from test_harness.inventory import load_inventory
from test_harness.suites.readiness import CASES, ReadinessSuite, verify_ranges, validate_traffic

INVENTORY = SCRIPTS / 'test_harness/clusters/tx-3node.example.toml'


class ReadinessTests(unittest.TestCase):
    def test_numeric_hosts_and_explicit_opt_in(self):
        for h in load_inventory(INVENTORY).hosts:
            self.assertEqual(str(ipaddress.ip_address(h.ssh_host)), h.advertise_ip)
            self.assertEqual(h.ssh_port, 36000)
        self.assertNotIn('readiness', cli._resolve_suites('all'))
        with patch.object(cli, 'SshExecutor') as ssh:
            args = ['run', '--suite', 'readiness', '--cluster', str(INVENTORY)]
            self.assertNotEqual(cli.main(args), 0)
            self.assertNotEqual(cli.main(args + ['--dedicated-farm', '--cases', 'P1-3']), 0)
            self.assertNotEqual(cli.main(args + ['--dry-run', '--cases', 'P0-9']), 0)
            ssh.assert_not_called()

    def test_fault_build_uses_only_test_daemons(self):
        bins = ('extent-node', 'stream-manager', 'lsctl')
        builder = cli.CargoBuilder(SCRIPTS.parent, dry_run=True)
        test = builder.build(bins=bins, examples=('readiness_probe',), readiness=True)
        ordinary = builder.build(bins=bins)
        fault_cmd, normal_cmd = builder.recorded_commands
        self.assertIn('fault-injection', fault_cmd)
        self.assertNotIn('fault-injection', normal_cmd)
        for name in bins[:2]:
            self.assertNotIn(name, fault_cmd)
            self.assertIn(name, normal_cmd)
            self.assertEqual(test.bins[name].name, 'fault_' + name.replace('-', '_'))
            self.assertEqual(ordinary.bins[name].name, name)
        self.assertEqual(test.bins['lsctl'], ordinary.bins['lsctl'])

    def test_build_gate_does_not_leak_to_normal_cargo(self):
        builder = cli.CargoBuilder(SCRIPTS.parent)
        with patch.dict('os.environ', {'LAKE_BUILD_TEST_HOOKS': '1'}), \
                patch('test_harness.cluster.subprocess.run') as run:
            run.return_value.returncode = 0
            builder._run_cargo(['build', '--all-features'])
            self.assertNotIn('LAKE_BUILD_TEST_HOOKS', run.call_args.kwargs['env'])
            builder._run_cargo(['build', '--features', 'fault-injection'], fault_injection=True)
            self.assertEqual(run.call_args.kwargs['env']['LAKE_BUILD_TEST_HOOKS'], '1')

    def test_long_temp_path_disables_ssh_multiplexing(self):
        inv = load_inventory(INVENTORY)
        with tempfile.TemporaryDirectory() as directory:
            # Boundary check: directory + "/ls-ssh-cm-XXXXXXXX/cm-000000000000.sock" + 17 >= 108
            root = Path(directory) / ('x' * 75)
            root.mkdir()
            with patch.object(tempfile, 'tempdir', str(root)):
                ssh = cli.SshExecutor(inv.ssh)
                try:
                    self.assertFalse(ssh.use_control_master)
                    self.assertFalse(any('ControlPath=' in a for a in ssh.ssh_base_args(inv.driver())))
                finally:
                    ssh.close()
        ssh = cli.SshExecutor(inv.ssh)
        try:
            sock = ssh._control_socket(inv.driver())
            self.assertEqual(len(sock.name), len('cm-000000000000.sock'))
            self.assertLess(len(bytes(sock)) + 17, 108)
        finally:
            ssh.close()

    def test_failed_listener_check_is_not_free(self):
        inv = load_inventory(INVENTORY)
        with patch.object(cli, 'SshExecutor') as factory:
            ssh = factory.return_value
            ssh.run.return_value.returncode = 255
            ssh.run.return_value.stdout = ''
            ssh.run.return_value.stderr = 'transport failure'
            manager = cli.ClusterManager(inv, ssh, inv.resolve_credentials({}, require_s3=False), run_id='test')
            checks = manager.doctor(backend='raft', suites=['readiness'])
            ports = [c for c in checks if c['check'].startswith('ports:')]
            self.assertEqual(len(ports), 3)
            self.assertTrue(all(not c['ok'] and 'free' not in c['detail'] for c in ports))

    def test_plan_never_claims_pass(self):
        with tempfile.TemporaryDirectory() as out:
            rc = cli.main(['run', '--suite', 'readiness', '--cluster', str(INVENTORY),
                           '--backend', 'both', '--out', out, '--dry-run'])
            self.assertEqual(rc, 0)
            report = json.loads((Path(out) / 'results.json').read_text())
            self.assertEqual(report['summary']['skip'], 16)
            self.assertEqual(report['summary']['pass'], 0)
            for suite in report['suites']:
                self.assertEqual({c['case_id'] for c in suite['cases']}, set(CASES))
            self.assertEqual(len(list(Path(out).glob('logs/*/*/events.json'))), 18)

    def test_only_superseded_placements_may_be_skipped(self):
        from test_harness.suites.readiness import verify_successor

        pending = dict(kind='Advance', epoch=2, activation='Superseded', prev_end_offset=32)
        ready = dict(pending, epoch=3, activation='Ready')
        verify_successor(1, 3, [ready, pending])
        for bad in ([ready], [ready, ready], [ready, dict(pending, activation='Ready')],
                    [ready, dict(pending, activation='Pending')],
                    [ready, dict(pending, prev_end_offset=31)],
                    [pending, dict(ready, activation='Superseded')]):
            with self.subTest(history=bad), self.assertRaises(AssertionError):
                verify_successor(1, 3, bad)

    def test_range_proof(self):
        old = dict(id=1, ep=1, start=0, end=2, state='Flushed', key='object')
        tail = dict(id=2, ep=2, start=2, end=2, state='Mutable', key=None)
        self.assertTrue(verify_ranges([old, tail], 2, successor_epoch=2, ids=[1, 1]))
        self.assertFalse(verify_ranges([dict(old, key=None), tail], 2))
        for bad in (dict(tail, ep=3), dict(tail, start=1), dict(tail, id=1)):
            with self.assertRaises(AssertionError):
                verify_ranges([old, bad], 2, successor_epoch=2)
        with self.assertRaises(AssertionError):
            verify_ranges([old, tail], 2, ids=[1, 2])

    def test_upgrade_evidence(self):
        row = dict(sid=1, acked=10, reads=1, retries=2, errors=0, p99_ms=4, max_gap_ms=50, handoffs=1)
        validate_traffic([row], {1: 5}, 1, 'P1-3', ReadinessSuite)
        for key, bad in [('acked', 0), ('reads', 0), ('retries', 0), ('handoffs', 0),
                         ('errors', 11), ('max_gap_ms', 60001), ('p99_ms', 1001)]:
            with self.subTest(key=key), self.assertRaises(AssertionError):
                validate_traffic([{**row, key: bad}], {1: 5}, 1, 'P1-3', ReadinessSuite)
