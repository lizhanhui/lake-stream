#!/usr/bin/env python3
"""Disposable localhost cluster: verify all pre-kill ACKs, then time durable writes."""
import argparse
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time


def port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--servers', type=Path, default=Path('target/release'))
    parser.add_argument('--probe', type=Path, default=Path('target/release/examples/wal_probe'))
    parser.add_argument('--rf', type=int, choices=[1, 2, 3], default=3)
    parser.add_argument('--samples', type=int, default=2000)
    parser.add_argument("--depth", type=int, default=1)
    parser.add_argument("--in-flight", type=int, choices=range(1, 6), default=1)
    parser.add_argument('--bench-only', action='store_true')
    parser.add_argument('--storage-class', choices=['journal_s3', 's3', 'memory'], default='journal_s3')
    parser.add_argument("--kv-probe", type=Path, help="run broker KV recovery instead of WAL benchmarks")
    parser.add_argument("--partition-probe", type=Path, help="exercise two brokers and a disposable PM")
    args = parser.parse_args()
    if args.partition_probe and (args.bench_only or args.kv_probe):
        parser.error("--partition-probe is a standalone scenario")
    if args.kv_probe and args.bench_only:
        parser.error("--kv-probe requires the restart scenario")
    if not args.bench_only and args.storage_class != 'journal_s3':
        parser.error('power-loss simulation requires journal_s3')
    with tempfile.TemporaryDirectory(prefix='wal-test-') as tmp:
        root = Path(tmp)
        sm, raft = port(), port()
        address = f'127.0.0.1:{sm}'
        children = []
        ports = [port() for _ in range(args.rf)]
        assert len(set([sm, raft] + ports)) == args.rf + 2
        (root / 'extents').mkdir()

        def launch(binary, name, config):
            path = root / (name + '.toml')
            path.write_text('bind_ip="127.0.0.1"\nadvertise_ip="127.0.0.1"\n' + config)
            with (root / (name + '.log')).open('ab') as log:
                proc = subprocess.Popen([args.servers.resolve() / binary, '--config', path],
                                        stdout=log, stderr=subprocess.STDOUT, cwd=root,
                                        env=dict(os.environ, TOKIO_WORKER_THREADS='4'))
            children.append(proc)
            return proc

        def nodes():
            return [launch('extent-node', f'en{i}', f'''
port={p}
node_id="wal-{i}"
availability_zone="az-{i}"
placement_group="pg-wal"
stream_manager_addrs=["{address}"]
object_store_url="{(root / 'extents').as_uri()}"
s3_namespace="wal-test"
flush_interval_secs=600
heartbeat_interval_ms=1000
replication_timeout_ms=3000
producer_id_expiration_ms=1000
journal_path="{root}/journal-{i}"
journal_size_bytes=67108864
journal_io_depth=16
''') for i, p in enumerate(ports)]

        def probe(mode, count):
            assert all(proc.poll() is None for proc in children)
            if args.kv_probe:
                subprocess.run([args.kv_probe.resolve(), mode, address, root / "crash", str(args.rf)],
                               check=True, timeout=120)
                return
            env = dict(os.environ, WAL_DEPTH=str(args.depth),
                       WAL_IN_FLIGHT=str(args.in_flight),
                       WAL_KEEPALIVE_MS='200')
            if mode == 'recover':
                env['WAL_IDLE_CHECK_MS'] = '1500'
            subprocess.run([args.probe.resolve(), mode, address,
                            root / ('bench' if mode == 'bench' else 'crash'),
                            str(args.rf), args.storage_class, str(count), '1024'],
                           env=env,
                           check=True, timeout=120)

        try:
            launch('stream-manager', 'sm', f'''
port={sm}
metadata_backend="raft"
raft_port={raft}
raft_node_id=1
raft_data_dir="{root}/raft"
controller_interval_ms=500
[[raft_peers]]
node_id=1
raft_addr="127.0.0.1:{raft}"
rpc_addr="{address}"
''')
            time.sleep(2)
            ens = nodes()
            time.sleep(2)
            if args.partition_probe:
                import secrets
                subprocess.run([args.partition_probe.resolve(), address, root, str(args.rf)],
                               env=dict(os.environ, PS_TEST_KEY=secrets.token_hex(32)),
                               check=True, timeout=120)
                return
            if not args.bench_only:
                probe('seed', 128)
                if any((root / "crash").rglob('*.sst')):
                    raise RuntimeError('unexpected local SST before crash')
                for en in ens:
                    en.kill()
                for en in ens:
                    en.wait(timeout=10)
                    children.remove(en)
                nodes()
                time.sleep(3)
                probe('recover', 128)
            if not args.kv_probe:
                probe("bench", args.samples)
        except Exception:
            for path in root.glob('*.log'):
                print(path.name, '\n'.join(path.read_text(errors='replace').splitlines()[-5:]))
            raise
        finally:
            for proc in reversed(children):
                if proc.poll() is None:
                    proc.kill()
                proc.wait(timeout=10)


if __name__ == '__main__':
    main()
