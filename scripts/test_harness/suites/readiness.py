"""Dedicated Linux farm only: real daemons, controlled failure boundaries and cold reads."""
from __future__ import annotations

import json
import shlex
import time
import uuid

from .base import CaseResult, CaseSpec, CaseStatus, SuiteRunner
from ..cluster import ClusterProfile, render_extent_node_toml
from ..telemetry import scrape_remote_metrics, sum_metric

# Connect relative to the trial directory: Unix socket names have a short byte limit.
# The PID is written by the existing SSH launcher before exec, not supplied by a peer.
CONTROL_CLIENT = r"""
import os, socket, sys
from pathlib import Path
root, pid_file, role, request = sys.argv[1:]
pid = int(Path(pid_file).read_text().strip())
os.chdir(root)
with socket.socket(socket.AF_UNIX) as client:
    client.settimeout(4)
    client.connect(f"{role}-{pid}.sock")
    client.sendall(request.encode() + b"\n")
    print(client.makefile().readline())
"""

CASES = {
    "P0-1": "Second outage between epoch commit and object upload",
    "P0-2": "Pinned journal reaches capacity during object-store outage",
    "P0-3": "Raft election before and after the seal transaction",
    "P0-4": "Journal write failure at RF=1 and after secondary ACK at RF=3",
    "P0-5": "Concurrent seal requests against a replayed epoch",
    "P1-1": "Slow and intermittent uploads with sustained writes",
    "P1-2": "Skewed traffic through primary failover",
    "P1-3": "Rolling ExtentNode upgrade under idempotent traffic",
}


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def verify_successor(previous, current, transitions):
    """Only never-activated placements may be skipped between writable epochs."""
    require(current > previous, 'seal did not advance')
    chain = sorted((t for t in transitions if previous < t['epoch'] <= current
                    and t['kind'] == 'Advance'), key=lambda t: t['epoch'])
    require(len(chain) == current - previous, 'incomplete successor history')
    for i, t in enumerate(chain, start=previous + 1):
        require(t['epoch'] == i, 'missing or duplicate transition')
        require(t['activation'] == ('Ready' if i == current else 'Superseded'),
                f'unexpected activation at epoch {i}: {t["activation"]}')
        require(t['prev_end_offset'] is not None and t['prev_end_offset'] == chain[0]['prev_end_offset'],
                'replacement changed seal boundary')


def verify_ranges(rows, expected, *, successor_epoch=None, ids=None):
    """Return False only for pending uploads; never silently discard metadata holes."""
    require(rows and rows[-1]["state"] == "Mutable", "missing mutable successor")
    if successor_epoch is not None:
        require(rows[-1]["ep"] == successor_epoch, "mutable tail differs from seal result")
    cursor = 0
    previous = 0
    ready = True
    for row in rows:
        require(row["id"] > previous and row["start"] == cursor, f"gap or duplicate: {row}")
        previous = row["id"]
        if row is rows[-1]:
            break
        require(row["state"] in ("Immutable", "Flushed"), "multiple mutable extents")
        require(cursor <= row["end"] <= expected, f"unexpected extent boundary: {row}")
        if ids is not None:
            require(all(i == row["id"] for i in ids[cursor:row["end"]]), "ACK extent mismatch")
        if row["end"] > cursor:
            ready &= row["state"] == "Flushed" and bool(row["key"])
        cursor = row["end"]
    require(cursor == expected, f"successor starts at {cursor}, expected {expected}")
    return ready


class Trial:
    def __init__(self, suite, backend, case, variant, logs):
        self.suite = suite
        self.cluster = suite.cluster
        self.ssh = self.cluster.ssh
        self.inv = self.cluster.inv
        self.driver = self.inv.driver()
        self.nodes = self.inv.extent_nodes()
        self.case, self.variant, self.backend = case, variant, backend
        self.tag = f"ready-{case}-{variant}-{uuid.uuid4().hex[:10]}"
        self.logs = logs
        self.profile = ClusterProfile(
            readiness_run=self.tag, case_tag=self.tag, enable_journal=True,
            flush_interval_secs=0, secondary_heal_grace_secs=0,
            heartbeat_interval_ms=1000 if case.startswith("P1") else 30000,
            controller_interval_ms=1000 if case.startswith("P1") else 30000,
            replication_timeout_ms=15000 if case == "P0-4" else 3000,
            journal_size_bytes=(4 if case == "P0-2" else 64) * 1024**2,
            journal_max_batch_bytes=128 * 1024, journal_io_depth=32,
            previous_nodes={n.name for n in self.nodes} if case == "P1-3" else set(),
        )
        self.events = []
        self.metrics = {}
        self.sm = self.inv.sm_addrs(backend)[0]
        self.dry = self.ssh.dry_run

    def root(self, host):
        return f"{host.work_dir}/runs/{self.tag}"

    def event(self, **data):
        self.events.append({"time": time.time(), **data})

    def driver_signal(self, hosts, name, enabled=True):
        for host in hosts:
            path = f"{self.root(host)}/{name}"
            if enabled:
                self.ssh.write_remote_file(host, path, "1")
            else:
                self.ssh.run(host, f"rm -f {shlex.quote(path)}")
        self.event(control=name, enabled=enabled, hosts=[h.name for h in hosts])

    def wait(self, predicate, reason, seconds=60):
        until = time.monotonic() + seconds
        while True:
            if predicate():
                return
            if time.monotonic() >= until:
                raise AssertionError(f"timeout: {reason}")
            time.sleep(0.35)

    def control(self, host, role="en", **request):
        daemon = "extent-node" if role == "en" else "stream-manager"
        cmd = shlex.join(["python3", "-c", CONTROL_CLIENT, self.root(host),
                          self.cluster.pid_path(host, daemon), role,
                          json.dumps(request or {"op": "status"})])
        status = json.loads(self.ssh.run(host, cmd, timeout=10).stdout)
        require("error" not in status and not status["timeouts"], f"failpoint error: {status}")
        return status

    def arm(self, hosts, name, *, role="en", **action):
        for host in hosts:
            self.control(host, role, op="arm", name=name, action=action)
        self.event(armed=name, action=action, hosts=[h.name for h in hosts])

    def clear(self, hosts, name):
        for host in hosts:
            self.control(host, op="clear", name=name)
        self.event(cleared=name, hosts=[h.name for h in hosts])

    def hit(self, host, name, role="en"):
        self.hit_any([host], name, role=role)

    def hit_any(self, hosts, name, role="en"):
        def observed():
            for host in hosts:
                status = self.control(host, role)
                if status["hits"].get(name, 0) > 0:
                    self.event(observed=name, host=host.name, status=status)
                    return True
            return False
        self.wait(observed, name, 35)

    def command(self, op, **params):
        request = json.dumps(dict(sm=self.sm, op=op, **params), separators=(",", ":"))
        return shlex.join([self.cluster.bin_path(self.driver, 'readiness_probe'), request])

    def call(self, op, **params):
        result = self.ssh.run(
            self.driver, self.command(op, **params), timeout=params.get('timeout', 60) + 10,
            env={"PROBE_CONFIG": self.config},
            secret_env=self.cluster.creds.s3_env() if op == "cold" else None,
        )
        lines = [s[6:] for s in result.stdout.splitlines() if s.startswith('PROBE ')]
        require(len(lines) == 1, f"missing or duplicate {op} response")
        data = json.loads(lines[0])
        self.event(op=op, request=params, result=data)
        return data

    def background(self, op, **params):
        log = f"{self.root(self.driver)}/{op}.log"
        self.ssh.start_background(self.driver, op, self.command(op, **params),
                                  log_path=log, pid_path=log + '.pid')
        return log

    def fresh(self, old=None):
        rows = self.cluster.wait_extent_nodes_alive(
            self.backend, previous_incarnations=old, require_journal_enabled=True, timeout_secs=60)
        self.inc = {r['node_id']: int(r['incarnation_id']) for r in rows}
        require(set(self.inc) == {n.effective_node_id for n in self.nodes}, 'unexpected node set')
        self.event(incarnations=self.inc)

    def down(self, nodes, sig='KILL'):
        for n in nodes:
            self.cluster.kill_extent_node(n, sig=sig, wait_exit_secs=0)
        for n in nodes:
            pid = self.cluster.pid_path(n, 'extent-node')
            self.wait(lambda: not self.ssh.is_pid_alive(n, pid), f'{n.name} still alive', 45)
        self.event(stopped=[n.name for n in nodes], signal=sig)

    def up(self, nodes):
        old = {n.effective_node_id: self.inc[n.effective_node_id] for n in nodes}
        for node in nodes:
            self.cluster.restart_extent_node(node)
        self.fresh(old)

    def sample(self):
        snapshot = {}
        for n in self.nodes:
            metrics = scrape_remote_metrics(self.ssh, n, n.en_metrics_port)
            values = {}
            for name in ('journal_used_bytes', 'journal_capacity_bytes', 'journal_bytes_written_total',
                         's3_flush_queued', 's3_flush_in_flight', 'memory_process_rss_bytes'):
                key = 'en_' + name
                require(metrics.get(key), f'{n.name} missing {key}')
                values[name] = int(sum_metric(metrics, key))
            require(0 <= values['journal_used_bytes'] <= values['journal_capacity_bytes'], 'ring overflow')
            snapshot[n.name] = values
        self.event(sample=snapshot)
        return snapshot

    def drain(self):
        def empty():
            # Idle markers stay pinned and relocate. Only outstanding data
            # and upload work must drain; a zero-length successor remains live.
            snapshot = self.sample()
            for node in self.nodes:
                values = snapshot[node.name]
                if values['s3_flush_in_flight'] or values['s3_flush_queued']:
                    return False
                if values['journal_used_bytes']:
                    if self.control(node)['observed'].get('journal.data_pins') != 0:
                        return False
            return True
        self.wait(empty, 'journal or upload backlog did not drain', self.suite.recovery_secs)

    def create(self, name='main', rf=3, capacity=262144):
        return self.call('create', name=f'{self.tag}-{name}', rf=rf, capacity=capacity)

    def write(self, stream, start, count, *, size=4096, allow_error=False):
        reply = self.call('write', **stream, start=start, count=count, size=size)
        if not allow_error:
            require(len(reply['ids']) == count and 'error' not in reply, f'append failed: {reply}')
        return reply

    def seal(self, stream):
        sid, ep = stream['sid'], stream['ep']
        result = {}
        def advance():
            result.update(self.call('seal', sid=sid, ep=ep))
            return 'ep' in result
        self.wait(advance, 'seal did not complete', self.suite.recovery_secs)
        if result['ep'] != ep + 1:
            verify_successor(ep, result['ep'], self.call('transitions', sid=sid))
        return dict(sid=sid, ep=result['ep'], primary=result['primary'])

    def verify(self, sid, count, *, size=4096, ep=None, ids=None):
        self.wait(lambda: verify_ranges(self.call('describe', sid=sid), count, successor_epoch=ep, ids=ids),
                  'unflushed ACK ranges', self.suite.recovery_secs)
        verified = self.call('cold', sid=sid, size=size, timeout=180)['verified']
        require(verified == count > 0, 'incomplete cold read')
        self.metrics['verified_acked'] = self.metrics.get('verified_acked', 0) + count

    def outage(self):
        self.down(self.nodes)
        self.up(self.nodes)

    def repeated(self):
        stream = self.create()
        sid = stream['sid']
        ids = self.write(stream, 0, 32)['ids']
        # Arm before replay starts, not after re-registration races the first upload.
        self.profile.startup_faults = {'s3.upload': {'fail': True}}
        self.event(startup=self.profile.startup_faults)
        self.outage()
        successor = self.seal(stream)
        primary = self.inv.host_by_en_addr(stream['primary'])
        self.hit(primary, 's3.upload')
        rows = self.call('describe', sid=sid)
        verify_ranges(rows, 32, successor_epoch=successor['ep'], ids=ids)
        require(rows[0]['state'] == 'Immutable' and not rows[0]['key']
                and rows[0]['end'] == 32, 'missed unflushed commit window')
        self.down(self.nodes)
        self.profile.startup_faults = {}
        self.up(self.nodes)
        # Proactive failover can already have advanced the empty successor.
        resumed = self.seal(successor)
        self.verify(sid, 32, ep=resumed['ep'], ids=ids)
        self.drain()
        self.write(resumed, 32, 1)

    def pressure(self):
        self.arm(self.nodes, 's3.upload', fail=True)
        # RF=1 placement is balanced. N+1 allocations guarantee a shared primary.
        by_primary = {}
        for i in range(len(self.nodes) + 1):
            hot = self.create(f'ring-{i}', rf=1, capacity=512 * 1024)
            if hot['primary'] in by_primary:
                break
            by_primary[hot['primary']] = hot
        quiet = by_primary[hot['primary']]
        self.write(quiet, 0, 5)
        node = self.inv.host_by_en_addr(hot['primary'])
        result = self.write(hot, 0, 256, size=32768, allow_error=True)
        count = len(result['ids'])
        self.hit(node, 's3.upload')
        snap = self.sample()[node.name]
        require(result.get('error') == 'ResourceExhausted' and count > 0
                and snap['journal_used_bytes'] >= 0.8 * snap['journal_capacity_bytes'],
                f'no high-water backpressure: {result}')
        self.clear(self.nodes, 's3.upload')
        # A retry requests a checkpoint on the portable reactor; do not wait for
        # the last-write metric to decrease while no writes are being submitted.
        def resumed():
            retry = self.write(hot, count, 1, size=32768, allow_error=True)
            require(retry.get('error') in (None, 'ResourceExhausted'), f'unexpected retry: {retry}')
            return bool(retry['ids'])
        self.wait(resumed, 'ring reclaim')
        self.write(hot, count + 1, 63, size=32768)
        snap = self.sample()[node.name]
        require(snap['journal_bytes_written_total'] > snap['journal_capacity_bytes'], 'no wrap')
        for s, n, size in [(quiet, 5, 4096), (hot, count + 64, 32768)]:
            self.seal(s)
            self.verify(s['sid'], n, size=size)
        self.drain()

    def election(self):
        leader, term = self.cluster.find_raft_leader()
        self.sm = leader.sm_addr
        self.arm(self.nodes, 'rollover.notify', delay_ms=60000, fail=True)
        stream = self.create(capacity=65536)
        ids = self.write(stream, 0, 37)['ids']
        self.hit(self.inv.host_by_en_addr(stream['primary']), 'rollover.notify')
        sid = stream['sid']
        rows = self.call('describe', sid=sid)
        require(len(rows) == 1 and rows[0]['state'] == 'Mutable' and len(set(ids)) == 3,
                'expected two unreported extents')
        self.down(self.nodes)
        point = 'seal.' + self.variant
        self.arm([leader], point, role='sm', delay_ms=60000, fail=True)
        self.up(self.nodes)
        self.background('seal', sid=sid, ep=stream['ep'])
        self.hit(leader, point, role='sm')
        self.cluster.kill_stream_manager(leader)
        require(not self.ssh.is_pid_alive(leader, self.cluster.pid_path(leader, 'stream-manager')),
                'old leader did not exit')
        new, new_term = self.cluster.find_raft_leader()
        require(new.name != leader.name and new_term > term, 'election not proven')
        self.event(term=term, new_term=new_term, leader=new.name)
        self.sm = new.sm_addr
        self.cluster.restart_stream_manager(leader)
        self.check_retry(stream, ids)

    def check_retry(self, stream, ids, epochs=None):
        successor = self.seal(stream)
        if epochs is not None:
            require(len(epochs) == 12 and {ep for ep in epochs if ep is not None} == {successor['ep']},
                    f'conflicting concurrent seals: {epochs}')
        require(self.seal(stream) == successor, 'seal retry changed successor')
        stale = self.write(stream, len(ids), 1, allow_error=True)
        require(stale.get('error') in ('EpochSealed', 'EpochStale', 'NotPrimary', 'UnknownStream'),
                f'old primary was not fenced: {stale}')
        self.verify(stream['sid'], len(ids), ep=successor['ep'], ids=ids)
        self.write(successor, len(ids), 1)

    def failed_write(self):
        rf = int(self.variant[-1])
        stream = self.create(rf=rf)
        node = self.inv.host_by_en_addr(stream['primary'])
        count = self.suite.fault_offset
        ids = self.write(stream, 0, count)['ids']
        action = {'fail': True}
        if rf == 3:
            action['after'] = {'observation': 'replica.watermark', 'value': count, 'timeout_ms': 10000}
        self.arm([node], 'journal.write', **action)
        failed = self.write(stream, count, 1, allow_error=True)
        require(not failed['ids'] and failed.get('error') == 'EpochSealed',
                f'expected explicit failed ACK, got {failed}')
        self.hit(node, 'journal.write')
        require(self.control(node)['observed'].get('journal.fatal') == 1, 'missing fatal I/O')
        self.outage()
        successor = self.seal(stream)
        self.verify(stream['sid'], count, ep=successor['ep'], ids=ids)
        self.write(successor, count, 1)

    def concurrent(self):
        stream = self.create()
        ids = self.write(stream, 0, 32)['ids']
        self.outage()
        epochs = self.call('race', sid=stream['sid'], ep=stream['ep'])['epochs']
        self.check_retry(stream, ids, epochs)

    def progress(self, active):
        files = [f"{self.root(self.driver)}/progress-{sid}" for sid in active]
        result = self.ssh.run(self.driver, shlex.join(['awk', '{print $1}', *files]), check=False)
        if result.returncode:
            return {}
        counters = [int(x) for x in result.stdout.split()]
        return dict(zip(active, counters, strict=True))

    def advance_all(self, active, previous):
        def progressed():
            current = self.progress(active)
            return all(current.get(sid, 0) > previous.get(sid, 0) for sid in active)
        self.wait(progressed, 'active streams stalled', self.suite.recovery_secs)
        self.event(progress=self.progress(active))

    def observe(self):
        deadline = time.monotonic() + self.suite.scaled_secs(12)
        while True:
            for node, s in self.sample().items():
                rss = s['memory_process_rss_bytes']
                pending = s['s3_flush_queued'] + s['s3_flush_in_flight']
                self.metrics['peak_rss_bytes'] = max(self.metrics.get('peak_rss_bytes', 0), rss)
                self.metrics['peak_pending'] = max(self.metrics.get('peak_pending', 0), pending)
                require(0 < rss <= self.suite.rss_limit, f'{node} exceeded RSS budget or missing RSS')
                require(pending <= self.suite.pending_limit, f'{node} upload queue exceeded budget')
            if time.monotonic() >= deadline:
                return
            time.sleep(1)

    def load(self):
        skew = self.case == 'P1-2'
        upgrade = self.case == 'P1-3'
        streams = [self.create(str(i)) for i in range(self.suite.streams if skew else 1)]
        first = streams[0]
        primary = self.inv.host_by_en_addr(first['primary'])
        active, quiet = {}, []
        for i, s in enumerate(streams):
            if skew and i >= len(streams) // 2:
                self.write(s, 0, 5)
                quiet.append(s)
            else:
                active[s['sid']] = 5 if i < max(1, len(streams) // 10) else 120
        log = self.background('traffic', streams=[dict(sid=k, pace=v) for k, v in active.items()],
                              dir=self.root(self.driver), retry=upgrade, timeout=900)
        self.advance_all(active, {})
        if self.case == 'P1-1':
            for action in [{'delay_ms': 750}, {'fail': True}]:
                self.arm(self.nodes, 's3.upload', **action)
                self.hit_any(self.nodes, 's3.upload')
                self.observe()
                self.clear(self.nodes, 's3.upload')
                after_clear = self.progress(active)
                self.advance_all(active, after_clear)
            self.observe()
        elif skew:
            self.down([primary])
            after_down = self.progress(active)
            self.advance_all(active, after_down)
            route = self.call('route', sid=first['sid'])
            require(route['primary'] != primary.en_addr and route['ep'] > first['ep'], 'no failover')
            self.up([primary])
            self.observe()
        else:
            # Upgrade the owner first so the next primary is still on the old version.
            for node in [primary] + [n for n in self.nodes if n != primary]:
                self.driver_signal([self.driver], 'retry')
                self.down([node], sig='TERM')
                after_down = self.progress(active)
                self.advance_all(active, after_down)
                self.profile.previous_nodes.remove(node.name)
                self.up([node])
                after_up = self.progress(active)
                self.advance_all(active, after_up)
                self.event(upgraded=node.name)
            self.observe()
        before_stop = self.progress(active)
        self.advance_all(active, before_stop)
        self.driver_signal([self.driver], 'stop')
        self.wait(lambda: not self.ssh.is_pid_alive(self.driver, log + '.pid'), 'driver exit', 45)
        lines = self.ssh.read_remote_file(self.driver, log).splitlines()
        reports = [json.loads(line[6:]) for line in lines if line.startswith('PROBE ')]
        require(len(reports) == 1, 'traffic failed or missing final report')
        self.event(traffic=reports[0])
        validate_traffic(reports[0], active, first['sid'], self.case, self.suite)
        for r in reports[0]:
            self.finish_stream(r['sid'], r['acked'])
        for s in quiet:
            self.finish_stream(s['sid'], 5)
        self.drain()

    def finish_stream(self, sid, count):
        route = self.call('route', sid=sid)
        self.seal(dict(sid=sid, **route))
        self.verify(sid, count)

    def run(self):
        self.config = self.root(self.driver) + '/reader.toml'
        self.event(case=self.case, variant=self.variant, backend=self.backend,
                   ring_bytes=self.profile.journal_size_bytes, limits=self.suite.limits())
        for host in self.inv.hosts:
            self.ssh.run(host, 'mkdir -p -m 700 ' + shlex.quote(self.root(host)))
        self.ssh.write_remote_file(self.driver, self.config, render_extent_node_toml(
            self.inv, self.nodes[0], self.backend, self.profile, 'reader'))
        if self.case == 'P1-3' and not self.dry:
            for host in self.nodes:
                cmd = shlex.join(['sha256sum', self.cluster.bin_path(host, 'extent-node'),
                                  self.cluster.bin_path(host, 'extent-node-previous')])
                digests = [line.split()[0] for line in self.ssh.run(host, cmd).stdout.splitlines()]
                require(len(set(digests)) == 2, 'upgrade requires two distinct binaries')
                self.event(host=host.name, candidate=digests[0], previous=digests[1])
        self.cluster.start_cluster(self.backend, self.profile)
        if self.dry:
            self.event(planned=CASES[self.case], executed=False)
            return
        self.fresh()
        if self.backend == 'raft':
            self.sm = self.cluster.find_raft_leader()[0].sm_addr
        self.sample()
        operations = {'P0-1': self.repeated, 'P0-2': self.pressure, 'P0-3': self.election,
                      'P0-4': self.failed_write, 'P0-5': self.concurrent}
        operations.get(self.case, self.load)()
        require(self.metrics.get('verified_acked', 0) > 0, 'no cold reads')


def validate_traffic(reports, active, primary_sid, case, limits):
    require(len(reports) == len(active) and {r['sid'] for r in reports} == set(active),
            'missing or duplicate traffic report')
    for r in reports:
        require(r['acked'] > 0 and r['reads'] > 0, f'no traffic: {r}')
        require(0 <= r['errors'] <= limits.error_limit, f'error budget: {r}')
        require(0 <= r['max_gap_ms'] <= limits.recovery_secs * 1000, f'stalled: {r}')
        require(0 <= r['p99_ms'] <= limits.p99_ms, f'p99 budget: {r}')
        if r['sid'] == primary_sid and case in ('P1-2', 'P1-3'):
            require(r['handoffs'] > 0, 'no epoch change seen during traffic')
        if case == 'P1-3':
            require(r['retries'] > 0, 'no idempotent retries verified')


class ReadinessSuite(SuiteRunner):
    name = 'readiness'
    fault_offset = 16
    streams = 10
    rss_limit = 4 * 1024**3
    pending_limit = 128
    recovery_secs = 60
    p99_ms = 1000
    error_limit = 10

    def limits(self):
        return {key: getattr(self, key) for key in ('fault_offset', 'streams', 'rss_limit', 'pending_limit',
                                                    'recovery_secs', 'p99_ms', 'error_limit')}

    @classmethod
    def list_cases(cls):
        return [CaseSpec(cid, cls.name, desc, (cid[:2], 'journal_s3')) for cid, desc in CASES.items()]

    @classmethod
    def required_examples(cls):
        return ('readiness_probe',)

    @classmethod
    def validate_selection(cls, selected, previous, dry_run):
        want = {x.upper() for x in selected} if selected else set(CASES)
        if not want <= CASES.keys():
            raise ValueError(f'unknown readiness cases: {sorted(want - CASES.keys())}')
        if not dry_run and 'P1-3' in want and not (previous and previous.is_file()):
            raise ValueError('P1-3 requires --previous-en with a JournalS3-compatible Linux binary')

    def run_case(self, spec, backend):
        start = time.monotonic()
        cid = spec.case_id
        variants = {'P0-3': ['before-commit', 'after-commit'], 'P0-4': ['rf1', 'rf3']}.get(cid, ['main'])
        details = {'variants': variants, 'limits': self.limits()}
        metrics = {}
        if cid == 'P0-3' and backend != 'raft':
            return CaseResult(cid, self.name, backend, CaseStatus.SKIP, 0, details={'reason': 'Raft only'})
        root = self.artifacts_dir / 'logs' / f'readiness-{backend}-{cid}'
        status, error = CaseStatus.PASS, ''
        trial_results = []
        for variant in variants:
            logs = root / variant
            logs.mkdir(parents=True, exist_ok=True)
            trial = Trial(self, backend, cid, variant, logs)
            try:
                trial.run()
                trial_results.append(variant)
                for key, value in trial.metrics.items():
                    if key.startswith('peak_'):
                        metrics[key] = max(metrics.get(key, 0), value)
                    else:
                        metrics[key] = metrics.get(key, 0) + value
            except AssertionError as exc:
                status = CaseStatus.FAIL
                error += f'{variant}: {exc}; '
                trial.event(failure=str(exc))
            except Exception as exc:
                status = CaseStatus.ERROR
                error += f'{variant}: {exc}; '
                trial.event(error=str(exc))
            finally:
                try:
                    self.cluster.stop_cluster(fetch_logs_dir=logs)
                except Exception as exc:
                    status, error = CaseStatus.ERROR, f'{error} cleanup: {exc}'
                (logs / 'events.json').write_text(json.dumps(trial.events, indent=2) + '\n')
            # A safety assertion must not mask an independent timing or RF variant.
            if status == CaseStatus.ERROR:
                break
        if self.cluster.ssh.dry_run and status == CaseStatus.PASS:
            status = CaseStatus.SKIP
            details['reason'] = 'dry run; no fault or durability evidence'
        details['completed'] = [] if self.cluster.ssh.dry_run else trial_results
        return CaseResult(cid, self.name, backend, status, time.monotonic() - start,
                          metrics=metrics, details=details, error=error, log_path=str(root))
