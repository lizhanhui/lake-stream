"""Build, binary distribution, TOML config rendering, and remote cluster lifecycle."""

from __future__ import annotations

import atexit
import json
import logging
import os
import re
import shlex
import signal
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterable, Mapping

from .inventory import ClusterInventory, HostSpec, ResolvedCredentials
from .ssh import SshError, SshExecutor
from .telemetry import collect_en_telemetry, scrape_remote_metrics, sum_metric

LOG = logging.getLogger("test_harness.cluster")


@dataclass
class ClusterProfile:
    """Per-case daemon configuration overrides."""

    case_tag: str = "default"
    heartbeat_interval_ms: int = 1000
    controller_interval_ms: int = 1000
    replication_timeout_ms: int = 500
    secondary_heal_grace_secs: int = 5
    backpressure_failover_grace_secs: int = 10
    max_memory_bytes: int | None = None
    flush_interval_secs: int = 60
    flushed_cache_ttl_secs: int = 60
    readiness_run: str = ""
    startup_faults: dict[str, dict] = field(default_factory=dict)
    previous_nodes: set[str] = field(default_factory=set)
    enable_journal: bool = False
    journal_size_bytes: int = 64 * 1024 * 1024
    size_journal_from_disk: bool = False
    journal_sizes: dict[str, int] = field(default_factory=dict)
    journal_io_depth: int = 64
    journal_max_batch_bytes: int = 512 * 1024
    journal_direct_io: bool = True
    s3_compression: str | None = None
    s3_flush_concurrency: int | None = None
    downstream_conns_per_peer: int = 4
    use_local_s3: bool = False
    override_s3_endpoint: str = ""
    override_s3_bucket: str = ""
    start_brokers: bool = False
    broker_default_rf: int = 2
    broker_storage_class: int = 1  # 0 = Memory, 1 = S3, 2 = JournalS3
    broker_num_partitions: int = 1
    broker_cache_extents: int = 4
    broker_min_extent_capacity: int = 0
    broker_max_extent_capacity: int = 67_108_864
    apply_cpu_pin: bool = False
    raft_heartbeat_interval_ms: int = 150
    raft_election_timeout_min_ms: int = 450
    raft_election_timeout_max_ms: int = 900
    mysql_max_connections: int | None = None


@dataclass(frozen=True)
class BuildArtifacts:
    """Resolved local paths to compiled release binaries."""

    bins: dict[str, Path] = field(default_factory=dict)
    examples: dict[str, Path] = field(default_factory=dict)
    benches: dict[str, Path] = field(default_factory=dict)


def _toml_str(val: str) -> str:
    escaped = val.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def _toml_bool(val: bool) -> str:
    return "true" if val else "false"


def _toml_str_list(items: Iterable[str]) -> str:
    return "[" + ", ".join(_toml_str(x) for x in items) + "]"


def _toml_int_list(items: Iterable[int]) -> str:
    return "[" + ", ".join(str(x) for x in items) + "]"


def profiling_ring_bytes(available: int) -> int:
    """Leave room for benchmark logs and filesystem metadata on the data mount."""
    mib = 1024**2
    size = (available - 2 * 1024**3) // mib * mib
    if size < 64 * mib:
        raise ValueError("insufficient journal space after reserving 2 GiB")
    return size


def journal_ring_path(host: HostSpec) -> str:
    """Per-node journal ring. Wiped on cluster start; kept across ExtentNode restart."""
    return f"{host.work_dir}/journal/{host.effective_node_id}.ring"


def nodes_meet_liveness(
    nodes: list[dict[str, object]],
    expected_count: int,
    *,
    previous_incarnations: Mapping[str, int] | None = None,
    require_journal_enabled: bool = False,
) -> bool:
    """Check whether ``lsctl describe extent-node`` satisfies liveness/rejoin criteria.

    When ``previous_incarnations`` is provided (mapping ``node_id -> old_incarnation_id``),
    every tracked node must be ``Alive`` with a non-zero ``incarnation_id`` different from
    its pre-kill value so a stale pre-kill ``Alive`` row cannot satisfy post-restart readiness.
    """
    alive = [
        n
        for n in nodes
        if str(n.get("state", "")).lower() == "alive"
        and (not require_journal_enabled or bool(n.get("journal_enabled", False)))
    ]
    if len(alive) < expected_count:
        return False
    if previous_incarnations:
        by_id = {str(n.get("node_id", "")): n for n in alive}
        for node_id, old_inc in previous_incarnations.items():
            node = by_id.get(node_id)
            if node is None:
                return False
            raw_inc = node.get("incarnation_id", 0)
            new_inc = int(raw_inc) if isinstance(raw_inc, (int, float, str)) else 0
            if new_inc == 0 or new_inc == old_inc:
                return False
    return True


def sanitize_identifier(raw: str) -> str:
    """Normalize a case tag into a safe SQL/filesystem/S3 identifier."""
    cleaned = re.sub(r"[^a-zA-Z0-9_]+", "_", raw).strip("_").lower()
    return cleaned or "run"


def render_stream_manager_toml(
    inv: ClusterInventory,
    host: HostSpec,
    backend: str,
    profile: ClusterProfile,
    database_name: str,
    raft_data_dir: str,
) -> str:
    """Render ``stream-manager.toml`` without embedding any passwords."""
    lines = [
        "# Generated by scripts/test_harness/cluster.py (secrets injected via env)",
        'bind_ip = "0.0.0.0"',
        f"port = {host.sm_port}",
        f"advertise_ip = {_toml_str(host.advertise_ip)}",
        f"health_port = {host.sm_health_port}",
        f"controller_interval_ms = {profile.controller_interval_ms}",
        f"metadata_backend = {_toml_str(backend)}",
    ]

    if backend == "mysql":
        mysql_max = profile.mysql_max_connections or inv.mysql.max_connections
        lines.extend([
            f"mysql_host = {_toml_str(inv.mysql.host)}",
            f"mysql_port = {inv.mysql.port}",
            f"mysql_username = {_toml_str(inv.mysql.username)}",
            # mysql_password intentionally omitted; StreamManager reads MYSQL_PASSWORD env var.
            f"mysql_database = {_toml_str(database_name)}",
            f"mysql_max_connections = {mysql_max}",
        ])
    elif backend == "raft":
        sms = inv.stream_managers()
        lines.extend([
            f"raft_node_id = {host.raft_node_id}",
            f"raft_port = {host.raft_port}",
            f"raft_data_dir = {_toml_str(raft_data_dir)}",
            f"raft_heartbeat_interval_ms = {profile.raft_heartbeat_interval_ms}",
            f"raft_election_timeout_min_ms = {profile.raft_election_timeout_min_ms}",
            f"raft_election_timeout_max_ms = {profile.raft_election_timeout_max_ms}",
        ])
        for peer in sms:
            lines.extend([
                "",
                "[[raft_peers]]",
                f"node_id = {peer.raft_node_id}",
                f"raft_addr = {_toml_str(peer.raft_addr)}",
                f"rpc_addr = {_toml_str(peer.sm_addr)}",
            ])
        lines.extend([
            "",
            "[rocksdb]",
            'compression = "lz4"',
            'bottommost_compression = "zstd"',
            "enable_statistics = true",
        ])
    else:
        raise ValueError(f"unsupported metadata backend: {backend}")

    return "\n".join(lines) + "\n"


def render_extent_node_toml(
    inv: ClusterInventory,
    host: HostSpec,
    backend: str,
    profile: ClusterProfile,
    s3_namespace: str,
) -> str:
    """Render ``extent-node.toml`` without embedding any S3 credentials."""
    sm_addrs = inv.sm_addrs(backend)
    sm_health_addrs = [
        f"{sm.advertise_ip}:{sm.sm_health_port}"
        for sm in (inv.stream_managers()[:1] if backend == "mysql" else inv.stream_managers())
        if sm.sm_health_port > 0
    ]

    endpoint = profile.override_s3_endpoint
    if not endpoint:
        if profile.use_local_s3 and host.local_s3_endpoint:
            endpoint = host.local_s3_endpoint
        else:
            endpoint = inv.s3.endpoint

    bucket = profile.override_s3_bucket or inv.s3.bucket
    compression = profile.s3_compression if profile.s3_compression is not None else inv.s3.compression
    flush_conc = (
        profile.s3_flush_concurrency
        if profile.s3_flush_concurrency is not None
        else inv.s3.flush_concurrency
    )
    max_mem = (
        profile.max_memory_bytes
        if profile.max_memory_bytes is not None
        else host.max_memory_bytes
    )

    lines = [
        "# Generated by scripts/test_harness/cluster.py (S3 secrets injected via env)",
        f"node_id = {_toml_str(host.effective_node_id)}",
        f"availability_zone = {_toml_str(host.availability_zone)}",
        f"placement_group = {_toml_str(host.placement_group)}",
        f"cloud_vendor = {_toml_str(host.cloud_vendor or inv.cloud_vendor)}",
        'bind_ip = "0.0.0.0"',
        f"port = {host.en_port}",
        f"advertise_ip = {_toml_str(host.advertise_ip)}",
        f"stream_manager_addrs = {_toml_str_list(sm_addrs)}",
        f"heartbeat_interval_ms = {profile.heartbeat_interval_ms}",
        f"replication_timeout_ms = {profile.replication_timeout_ms}",
        f"secondary_heal_grace_secs = {profile.secondary_heal_grace_secs}",
        f"backpressure_failover_grace_secs = {profile.backpressure_failover_grace_secs}",
        f"downstream_conns_per_peer = {profile.downstream_conns_per_peer}",
        f"max_memory_bytes = {max_mem}",
        f"flush_interval_secs = {profile.flush_interval_secs}",
        f"flushed_cache_ttl_secs = {profile.flushed_cache_ttl_secs}",
        f"metrics_port = {host.en_metrics_port}",
        'stats_level = "standard"',
        "slow_append_threshold_us = 1000",
    ]
    if sm_health_addrs:
        lines.append(f"stream_manager_health_addrs = {_toml_str_list(sm_health_addrs)}")
    if host.worker_cores:
        lines.append(f"worker_cores = {_toml_int_list(host.worker_cores)}")
    if bucket:
        lines.extend([
            f"s3_bucket = {_toml_str(bucket)}",
            f"s3_region = {_toml_str(inv.s3.region)}",
            f"s3_path_style = {_toml_bool(inv.s3.path_style)}",
            f"s3_namespace = {_toml_str(s3_namespace)}",
            f"s3_compression = {_toml_str(compression)}",
            f"s3_flush_concurrency = {flush_conc}",
        ])
        if endpoint:
            lines.append(f"s3_endpoint = {_toml_str(endpoint)}")
    if profile.enable_journal:
        lines.extend([
            f"journal_path = {_toml_str(journal_ring_path(host))}",
            f"journal_size_bytes = {profile.journal_sizes.get(host.name, profile.journal_size_bytes)}",
            f"journal_io_depth = {profile.journal_io_depth}",
            f"journal_max_batch_bytes = {profile.journal_max_batch_bytes}",
            f"journal_direct_io = {_toml_bool(profile.journal_direct_io)}",
        ])

    return "\n".join(lines) + "\n"


def render_lake_broker_toml(
    inv: ClusterInventory,
    host: HostSpec,
    backend: str,
    profile: ClusterProfile,
    database_name: str,
) -> str:
    """Render ``lake-broker.toml`` without embedding any passwords."""
    sm_addrs = inv.sm_addrs(backend)
    mysql_max = profile.mysql_max_connections or inv.mysql.max_connections
    lines = [
        "# Generated by scripts/test_harness/cluster.py (secrets injected via env)",
        f"broker_id = {host.broker_id}",
        'cluster_id = "lake-stream-harness"',
        'bind_ip = "0.0.0.0"',
        f"kafka_port = {host.kafka_port}",
        "mqtt_port = 0",
        f"mesh_port = {host.broker_mesh_port}",
        f"advertise_host = {_toml_str(host.advertise_ip)}",
        f"advertise_kafka_port = {host.kafka_port}",
        f"rack = {_toml_str(host.availability_zone)}",
        f"health_port = {host.broker_health_port}",
        f"stream_manager_addrs = {_toml_str_list(sm_addrs)}",
        f"mysql_host = {_toml_str(inv.mysql.host)}",
        f"mysql_port = {inv.mysql.port}",
        f"mysql_user = {_toml_str(inv.mysql.username)}",
        # mysql_password intentionally omitted; lake-broker reads MYSQL_PASSWORD env var.
        f"mysql_database = {_toml_str(database_name)}",
        f"mysql_max_connections = {mysql_max}",
        "auto_create_topics_enable = true",
        f"default_num_partitions = {profile.broker_num_partitions}",
        f"default_replication_factor = {profile.broker_default_rf}",
        f"default_storage_class = {profile.broker_storage_class}",
        f"default_cache_extents = {profile.broker_cache_extents}",
        f"default_min_extent_capacity = {profile.broker_min_extent_capacity}",
        f"default_max_extent_capacity = {profile.broker_max_extent_capacity}",
    ]
    return "\n".join(lines) + "\n"


class CargoBuilder:
    """Builds and locates release binaries for local build + SSH distribution."""

    def __init__(
        self,
        repo_root: Path,
        *,
        target_dir: Path | None = None,
        dry_run: bool = False,
    ) -> None:
        self.repo_root = repo_root
        env_target = os.environ.get("CARGO_TARGET_DIR")
        if target_dir is not None:
            self.target_dir = target_dir
        elif env_target:
            self.target_dir = Path(env_target)
        else:
            self.target_dir = repo_root / "target"
        self.dry_run = dry_run
        self.recorded_commands: list[list[str]] = []

    def _run_cargo(self, args: list[str], *, fault_injection: bool = False) -> None:
        cmd = ["cargo", *args]
        self.recorded_commands.append(cmd)
        LOG.info("Running: %s", " ".join(cmd))
        if self.dry_run:
            return
        env = dict(os.environ)
        env["CARGO_TARGET_DIR"] = str(self.target_dir)
        env.pop("LAKE_BUILD_TEST_HOOKS", None)
        if fault_injection:
            env["LAKE_BUILD_TEST_HOOKS"] = "1"
        proc = subprocess.run(cmd, cwd=self.repo_root, env=env, check=False)
        if proc.returncode != 0:
            raise RuntimeError(f"cargo command failed (rc={proc.returncode}): {' '.join(cmd)}")

    def _find_bench_binary(self, bench_name: str) -> Path:
        """Locate a ``cargo bench --no-run`` executable.

        ``harness = false`` benches land in ``release/build/<pkg>/<hash>/out/``,
        not ``release/deps``. The ``release/<name>`` symlink can point at an
        older fingerprint, so the newest executable file wins.
        """
        release_dir = self.target_dir / "release"
        if self.dry_run:
            return release_dir / "deps" / f"{bench_name}-dryrun"
        prefix = f"{bench_name}-"
        candidates: list[Path] = []
        search_roots = [release_dir / "deps", release_dir / "build"]
        for root in search_roots:
            if not root.is_dir():
                continue
            for p in root.rglob(f"{prefix}*"):
                if (
                    p.is_file()
                    and not p.is_symlink()
                    and p.name.startswith(prefix)
                    and not p.name.endswith(".d")
                    and os.access(p, os.X_OK)
                ):
                    candidates.append(p)
        if not candidates:
            raise FileNotFoundError(
                f"compiled bench binary for '{bench_name}' not found under "
                f"{release_dir / 'deps'} or {release_dir / 'build'}"
            )
        candidates.sort(key=lambda p: p.stat().st_mtime, reverse=True)
        return candidates[0]

    def build(
        self,
        *,
        bins: Iterable[str],
        examples: Iterable[str] = (),
        benches: Iterable[tuple[str | None, str]] = (),
        skip_build: bool = False,
        readiness: bool = False,
    ) -> BuildArtifacts:
        """Build required workspace bins, examples, and bench executables."""
        bin_list = sorted(set(bins))
        example_list = sorted(set(examples))
        bench_list = sorted(set(benches), key=lambda x: (x[0] or "", x[1]))

        # Only the dedicated dev targets link fail-rs and its local controller.
        test_daemons = {
            "extent-node": "fault_extent_node",
            "stream-manager": "fault_stream_manager",
        } if readiness else {}
        if not skip_build:
            if bin_list or example_list:
                args = ["build", "--release"]
                if readiness:
                    args.extend(["--locked", "--features", "fault-injection"])
                for b in bin_list:
                    if b in test_daemons:
                        args.extend(["--example", test_daemons[b]])
                    else:
                        args.extend(["--bin", b])
                for e in example_list:
                    args.extend(["--example", e])
                self._run_cargo(args, fault_injection=readiness)

            # Group benches by optional package for clean cargo bench --no-run invocations.
            by_pkg: dict[str | None, list[str]] = {}
            for pkg, bname in bench_list:
                by_pkg.setdefault(pkg, []).append(bname)
            for pkg, names in by_pkg.items():
                args = ["bench", "--no-run"]
                if pkg:
                    args.extend(["--package", pkg])
                for bname in names:
                    args.extend(["--bench", bname])
                self._run_cargo(args)

        resolved_bins: dict[str, Path] = {}
        for b in bin_list:
            p = self.target_dir / "release" / b
            if b in test_daemons:
                p = self.target_dir / "release" / "examples" / test_daemons[b]
            if not self.dry_run and not p.is_file():
                raise FileNotFoundError(f"release binary not found: {p} (omit --skip-build)")
            resolved_bins[b] = p

        resolved_examples: dict[str, Path] = {}
        for e in example_list:
            p = self.target_dir / "release" / "examples" / e
            if not self.dry_run and not p.is_file():
                raise FileNotFoundError(f"release example not found: {p} (omit --skip-build)")
            resolved_examples[e] = p

        resolved_benches: dict[str, Path] = {}
        for _pkg, bname in bench_list:
            resolved_benches[bname] = self._find_bench_binary(bname)

        return BuildArtifacts(
            bins=resolved_bins,
            examples=resolved_examples,
            benches=resolved_benches,
        )


class ClusterManager:
    """Manages binary deployment, clean resets, daemon lifecycle, and safety traps."""

    def __init__(
        self,
        inventory: ClusterInventory,
        ssh: SshExecutor,
        credentials: ResolvedCredentials,
        *,
        run_id: str,
    ) -> None:
        self.inv = inventory
        self.ssh = ssh
        self.creds = credentials
        self.run_id = sanitize_identifier(run_id)
        self._cleanup_callbacks: list[Callable[[], None]] = []
        self._signal_installed = False
        self._cleaned_up = False
        self._current_backend: str = inventory.default_backend
        self._current_db_name: str = ""
        self._current_s3_namespace: str = ""
        self._current_profile: ClusterProfile | None = None

    def install_traps(self) -> None:
        """Install atexit + SIGINT/SIGTERM cleanup handlers."""
        if self._signal_installed:
            return
        self._signal_installed = True
        atexit.register(self.emergency_cleanup)

        def _handle_sig(signum: int, _frame: object) -> None:
            LOG.warning("Received signal %d — running emergency cluster cleanup", signum)
            self.emergency_cleanup()
            raise SystemExit(128 + signum)

        try:
            signal.signal(signal.SIGINT, _handle_sig)
            signal.signal(signal.SIGTERM, _handle_sig)
        except ValueError:
            # Running in non-main thread (e.g., unittest runner).
            pass

    def register_cleanup(self, cb: Callable[[], None]) -> None:
        self._cleanup_callbacks.append(cb)

    def emergency_cleanup(self) -> None:
        if self._cleaned_up:
            return
        self._cleaned_up = True
        for cb in reversed(self._cleanup_callbacks):
            try:
                cb()
            except Exception as exc:  # pragma: no cover - best-effort teardown
                LOG.warning("cleanup callback error: %s", exc)
        self._cleanup_callbacks.clear()
        try:
            self.ssh.stop_all_tracked(grace_secs=3.0)
        finally:
            self.ssh.close()

    # ── Remote path helpers ─────────────────────────────────────────────────

    @staticmethod
    def bin_path(host: HostSpec, name: str) -> str:
        return f"{host.work_dir}/bin/{name}"

    @staticmethod
    def conf_path(host: HostSpec, name: str) -> str:
        return f"{host.work_dir}/conf/{name}"

    @staticmethod
    def log_path(host: HostSpec, name: str) -> str:
        return f"{host.work_dir}/logs/{name}.log"

    @staticmethod
    def pid_path(host: HostSpec, name: str) -> str:
        return f"{host.work_dir}/pids/{name}.pid"

    @staticmethod
    def raft_dir(host: HostSpec) -> str:
        return f"{host.work_dir}/raft-data"

    # ── Binary distribution ─────────────────────────────────────────────────

    def deploy_binaries(
        self,
        artifacts: BuildArtifacts,
        *,
        driver_examples: Iterable[str] = (),
        driver_benches: Iterable[str] = (),
    ) -> None:
        """Distribute only role-relevant binaries to each cluster host."""
        driver = self.inv.driver()
        for host in self.inv.hosts:
            to_sync: list[tuple[str, Path]] = []
            if host.has_role("stream_manager") and "stream-manager" in artifacts.bins:
                to_sync.append(("stream-manager", artifacts.bins["stream-manager"]))
            if host.has_role("extent_node") and "extent-node" in artifacts.bins:
                to_sync.append(("extent-node", artifacts.bins["extent-node"]))
            if host.has_role("broker") and "lake-broker" in artifacts.bins:
                to_sync.append(("lake-broker", artifacts.bins["lake-broker"]))
            if (host.has_role("stream_manager") or host.name == driver.name) and "lsctl" in artifacts.bins:
                to_sync.append(("lsctl", artifacts.bins["lsctl"]))
            if host.name == driver.name:
                for ex in driver_examples:
                    if ex in artifacts.examples:
                        to_sync.append((ex, artifacts.examples[ex]))
                for bn in driver_benches:
                    if bn in artifacts.benches:
                        to_sync.append((bn, artifacts.benches[bn]))

            seen: set[str] = set()
            for remote_name, local_path in to_sync:
                if remote_name in seen:
                    continue
                seen.add(remote_name)
                self.ssh.sync_file(
                    host,
                    local_path,
                    self.bin_path(host, remote_name),
                    executable=True,
                )

    # ── State reset helpers ─────────────────────────────────────────────────

    def _mysql_admin_host(self) -> HostSpec:
        if self.inv.mysql.admin_host:
            return self.inv.host_by_name(self.inv.mysql.admin_host)
        return self.inv.stream_managers()[0]

    def reset_mysql_database(self, db_name: str) -> None:
        """Drop and recreate ``db_name`` cleanly on the MySQL host."""
        if not self.inv.mysql.host:
            return
        admin = self._mysql_admin_host()
        sql = f"DROP DATABASE IF EXISTS `{db_name}`; CREATE DATABASE `{db_name}`;"
        if self.inv.mysql.docker_container:
            cmd = (
                f"docker exec -e MYSQL_PWD=\"$MYSQL_PASSWORD\" "
                f"{shlex.quote(self.inv.mysql.docker_container)} "
                f"mysql -u{shlex.quote(self.inv.mysql.username)} -e {shlex.quote(sql)}"
            )
        else:
            cmd = (
                f"MYSQL_PWD=\"$MYSQL_PASSWORD\" mysql "
                f"-h {shlex.quote(self.inv.mysql.host)} "
                f"-P {self.inv.mysql.port} "
                f"-u {shlex.quote(self.inv.mysql.username)} "
                f"-e {shlex.quote(sql)}"
            )
        self.ssh.run(admin, cmd, secret_env=self.creds.mysql_env(), check=True)

    def reset_raft_dirs(self) -> None:
        """Wipe Raft RocksDB directories on all StreamManager hosts."""
        for sm in self.inv.stream_managers():
            self.ssh.run(sm, f"rm -rf {shlex.quote(self.raft_dir(sm))}", check=True)

    def reset_journal_files(self) -> None:
        """Remove per-node journal rings so a case starts from an empty buffer.

        Restarted ExtentNodes reuse the same path and replay whatever was
        durably written before SIGKILL.
        """
        for en in self.inv.extent_nodes():
            path = journal_ring_path(en)
            parent = str(Path(path).parent)
            self.ssh.run(
                en,
                f"mkdir -p {shlex.quote(parent)} && rm -f {shlex.quote(path)}",
                check=True,
            )

    def _cleanup_case_logs_and_pids(self) -> None:
        for host in self.inv.hosts:
            self.ssh.run(
                host,
                (
                    f"rm -rf {shlex.quote(host.work_dir + '/logs')} "
                    f"{shlex.quote(host.work_dir + '/pids')} "
                    f"&& mkdir -p {shlex.quote(host.work_dir + '/logs')} "
                    f"{shlex.quote(host.work_dir + '/pids')} "
                    f"{shlex.quote(host.work_dir + '/conf')}"
                ),
                check=True,
            )

    # ── Daemon start / stop / readiness ─────────────────────────────────────

    @staticmethod
    def daemon_env(host: HostSpec, profile: ClusterProfile, log: str, role: str) -> dict[str, str]:
        env = {"RUST_LOG": log}
        if profile.readiness_run:
            env["LAKE_FAULT_DIR"] = f"{host.work_dir}/runs/{profile.readiness_run}"
            if role == "en" and profile.startup_faults:
                env["LAKE_FAULT_STARTUP"] = json.dumps(profile.startup_faults)
        return env

    def start_stream_manager(
        self,
        host: HostSpec,
        backend: str,
        profile: ClusterProfile,
        db_name: str,
    ) -> None:
        toml_text = render_stream_manager_toml(
            self.inv, host, backend, profile, db_name, self.raft_dir(host)
        )
        cfg = self.conf_path(host, "stream-manager.toml")
        self.ssh.write_remote_file(host, cfg, toml_text, mode="0644")
        self.ssh.start_background(
            host,
            f"stream-manager-{host.name}",
            f"{shlex.quote(self.bin_path(host, 'stream-manager'))} --config {shlex.quote(cfg)}",
            log_path=self.log_path(host, "stream-manager"),
            pid_path=self.pid_path(host, "stream-manager"),
            env=self.daemon_env(host, profile, "info", "sm"),
            secret_env=self.creds.mysql_env() if backend == "mysql" else None,
        )

    def start_extent_node(
        self,
        host: HostSpec,
        backend: str,
        profile: ClusterProfile,
        s3_namespace: str,
    ) -> None:
        toml_text = render_extent_node_toml(self.inv, host, backend, profile, s3_namespace)
        cfg = self.conf_path(host, "extent-node.toml")
        self.ssh.write_remote_file(host, cfg, toml_text, mode="0644")
        pin = host.cpu_pin if profile.apply_cpu_pin else ""
        binary = "extent-node-previous" if host.name in profile.previous_nodes else "extent-node"
        self.ssh.start_background(
            host,
            f"extent-node-{host.name}",
            f"{shlex.quote(self.bin_path(host, binary))} --config {shlex.quote(cfg)}",
            log_path=self.log_path(host, "extent-node"),
            pid_path=self.pid_path(host, "extent-node"),
            env=self.daemon_env(host, profile, "warn", "en"),
            secret_env=self.creds.s3_env(),
            cpu_pin=pin,
        )

    def start_broker(
        self,
        host: HostSpec,
        backend: str,
        profile: ClusterProfile,
        db_name: str,
    ) -> None:
        toml_text = render_lake_broker_toml(self.inv, host, backend, profile, db_name)
        cfg = self.conf_path(host, "lake-broker.toml")
        self.ssh.write_remote_file(host, cfg, toml_text, mode="0644")
        self.ssh.start_background(
            host,
            f"lake-broker-{host.name}",
            f"{shlex.quote(self.bin_path(host, 'lake-broker'))} --config {shlex.quote(cfg)}",
            log_path=self.log_path(host, "lake-broker"),
            pid_path=self.pid_path(host, "lake-broker"),
            env={"RUST_LOG": "warn"},
            secret_env=self.creds.mysql_env(),
        )

    def kill_extent_node(
        self, host: HostSpec, *, sig: str = "KILL", wait_exit_secs: float = 5.0
    ) -> None:
        self.ssh.signal_pid(
            host,
            self.pid_path(host, "extent-node"),
            sig=sig,
            wait_exit_secs=wait_exit_secs,
        )

    def kill_stream_manager(
        self, host: HostSpec, *, sig: str = "KILL", wait_exit_secs: float = 5.0
    ) -> None:
        self.ssh.signal_pid(
            host,
            self.pid_path(host, "stream-manager"),
            sig=sig,
            wait_exit_secs=wait_exit_secs,
        )

    def restart_extent_node(self, host: HostSpec) -> None:
        if self._current_profile is None:
            raise RuntimeError("restart_extent_node called before start_cluster")
        self.start_extent_node(
            host,
            self._current_backend,
            self._current_profile,
            self._current_s3_namespace,
        )

    def restart_stream_manager(self, host: HostSpec) -> None:
        if self._current_profile is None:
            raise RuntimeError("restart_stream_manager called before start_cluster")
        self.start_stream_manager(
            host,
            self._current_backend,
            self._current_profile,
            self._current_db_name,
        )

    def wait_http_ok(
        self, host: HostSpec, port: int, path: str, *, timeout_secs: float = 30.0
    ) -> None:
        if self.ssh.dry_run or port <= 0:
            return
        deadline = time.monotonic() + timeout_secs
        while time.monotonic() < deadline:
            res = self.ssh.run(
                host,
                f"curl -sf --max-time 2 http://127.0.0.1:{port}{path}",
                check=False,
                timeout=10.0,
            )
            if res.returncode == 0:
                return
            time.sleep(0.25)
        raise SshError(
            f"timed out waiting for http://{host.name}:{port}{path} after {timeout_secs:.0f}s"
        )

    def wait_extent_nodes_alive(
        self,
        backend: str,
        *,
        expected_count: int | None = None,
        timeout_secs: float = 30.0,
        previous_incarnations: Mapping[str, int] | None = None,
        require_journal_enabled: bool = False,
    ) -> list[dict[str, object]]:
        """Poll ``lsctl -o json describe extent-node`` until all expected ENs are Alive."""
        expected = expected_count if expected_count is not None else len(self.inv.extent_nodes())
        if self.ssh.dry_run:
            return []
        driver = self.inv.driver()
        sm_addrs = ",".join(self.inv.sm_addrs(backend))
        cmd = (
            f"{shlex.quote(self.bin_path(driver, 'lsctl'))} "
            f"--sm-addr {shlex.quote(sm_addrs)} -o json describe extent-node"
        )
        deadline = time.monotonic() + timeout_secs
        last_err = ""
        while time.monotonic() < deadline:
            res = self.ssh.run(driver, cmd, check=False, timeout=15.0)
            if res.returncode == 0 and res.stdout.strip():
                try:
                    nodes = json.loads(res.stdout)
                    if isinstance(nodes, list) and nodes_meet_liveness(
                        nodes,
                        expected,
                        previous_incarnations=previous_incarnations,
                        require_journal_enabled=require_journal_enabled,
                    ):
                        return nodes
                except json.JSONDecodeError as exc:
                    last_err = str(exc)
            else:
                last_err = res.stderr.strip()
            time.sleep(0.3)
        raise SshError(
            f"timed out waiting for {expected} Alive ExtentNodes after {timeout_secs:.0f}s "
            f"(last error: {last_err})"
        )

    def find_raft_leader(self, *, timeout_secs: float = 20.0) -> tuple[HostSpec, int]:
        """Return ``(leader_host, term)`` by polling StreamManager ``/metrics``."""
        sms = self.inv.stream_managers()
        if self.ssh.dry_run:
            return (sms[0], 1)
        deadline = time.monotonic() + timeout_secs
        while time.monotonic() < deadline:
            leaders: list[tuple[HostSpec, int]] = []
            for sm in sms:
                metrics = scrape_remote_metrics(self.ssh, sm, sm.sm_health_port)
                is_leader = sum_metric(metrics, "sm_is_leader") or sum_metric(
                    metrics, "sm_raft_is_leader"
                )
                term = int(
                    sum_metric(metrics, "sm_raft_term")
                    or sum_metric(metrics, "sm_raft_current_term")
                    or 0
                )
                if is_leader >= 1.0:
                    leaders.append((sm, term))
            if len(leaders) == 1:
                return leaders[0]
            time.sleep(0.25)
        raise SshError(f"timed out waiting for single Raft leader after {timeout_secs:.0f}s")

    def start_cluster(self, backend: str, profile: ClusterProfile) -> None:
        """Reset metadata state and start SM(s), ENs, and optional lake-brokers."""
        self.stop_cluster()
        self._cleanup_case_logs_and_pids()

        tag = sanitize_identifier(profile.case_tag)
        db_name = f"{self.inv.mysql.database_prefix}_{tag}"[:60]
        s3_ns = f"{self.inv.s3.namespace_prefix}-{self.run_id}-{tag}"

        self._current_backend = backend
        self._current_db_name = db_name
        self._current_s3_namespace = s3_ns
        self._current_profile = profile

        if backend == "mysql" or profile.start_brokers:
            self.reset_mysql_database(db_name)
        if backend == "raft":
            self.reset_raft_dirs()
        if profile.enable_journal:
            self.reset_journal_files()
            if profile.size_journal_from_disk and not self.ssh.dry_run:
                for en in self.inv.extent_nodes():
                    parent = shlex.quote(str(Path(journal_ring_path(en)).parent))
                    stat = self.ssh.run(
                        en, f"test $(stat -c %d {parent}) != $(stat -c %d /) && "
                            f"stat -f -c '%a %S' {parent}", check=True,
                    )
                    blocks, unit = map(int, stat.stdout.split())
                    profile.journal_sizes[en.name] = profiling_ring_bytes(blocks * unit)

        sms = self.inv.stream_managers()
        active_sms = sms[:1] if backend == "mysql" else sms
        for sm in active_sms:
            self.start_stream_manager(sm, backend, profile, db_name)
        for sm in active_sms:
            self.wait_http_ok(sm, sm.sm_health_port, "/healthz", timeout_secs=30.0)
        if backend == "raft" and len(active_sms) > 1:
            self.find_raft_leader(timeout_secs=30.0)

        for en in self.inv.extent_nodes():
            self.start_extent_node(en, backend, profile, s3_ns)
        self.wait_extent_nodes_alive(
            backend, timeout_secs=60.0 if profile.size_journal_from_disk else 30.0,
            require_journal_enabled=profile.size_journal_from_disk,
        )
        if profile.size_journal_from_disk and not self.ssh.dry_run:
            for en in self.inv.extent_nodes():
                path = shlex.quote(journal_ring_path(en))
                info = self.ssh.run(en, f"stat -c '%s %b %B' {path}", check=True)
                size, blocks, unit = map(int, info.stdout.split())
                if size != profile.journal_sizes[en.name] or blocks * unit < size:
                    raise RuntimeError(f"{en.name}: journal file is undersized or sparse")

        if profile.start_brokers:
            for br in self.inv.brokers():
                self.start_broker(br, backend, profile, db_name)
            for br in self.inv.brokers():
                self.wait_http_ok(br, br.broker_health_port, "/readyz", timeout_secs=30.0)

    def _kill_workdir_daemons(self) -> None:
        """SIGTERM any daemon whose executable lives under this harness install.

        ``setsid`` failures and older launcher shells can leave an untracked
        process holding the listen port. The pattern hides the slash so
        ``pkill -f`` does not match its own command line.
        """
        for host in self.inv.hosts:
            needle = host.work_dir + "/bi[n]/"
            self.ssh.run(
                host,
                f"pkill -TERM -f {shlex.quote(needle)} || true",
                check=False,
            )

    def stop_cluster(self, *, fetch_logs_dir: Path | None = None) -> None:
        """Stop all tracked daemons and optionally download logs."""
        if fetch_logs_dir is not None and not self.ssh.dry_run:
            fetch_logs_dir.mkdir(parents=True, exist_ok=True)
            for tp in list(self.ssh.tracked_processes):
                self.ssh.fetch_file(
                    tp.host,
                    tp.log_path,
                    fetch_logs_dir / f"{tp.name}.log",
                )
        self.ssh.stop_all_tracked(grace_secs=5.0)
        self._kill_workdir_daemons()
        if self._current_backend == "raft":
            for sm in self.inv.stream_managers():
                self.ssh.run(sm, f"rm -rf {shlex.quote(self.raft_dir(sm))}", check=False)

    def collect_all_en_telemetry(self) -> list[dict[str, object]]:
        """Collect Prometheus + VMA snapshots from every ExtentNode."""
        out: list[dict[str, object]] = []
        for en in self.inv.extent_nodes():
            snap = collect_en_telemetry(self.ssh, en, self.pid_path(en, "extent-node"))
            out.append({
                "host": snap.host,
                "node_id": snap.node_id,
                **snap.raw_metrics,
            })
        return out

    # ── Pre-flight doctor ───────────────────────────────────────────────────

    def doctor(self, *, backend: str, suites: Iterable[str]) -> list[dict[str, object]]:
        """Run non-destructive pre-flight checks across all hosts."""
        suite_set = set(suites)
        checks: list[dict[str, object]] = []

        for host in self.inv.hosts:
            res = self.ssh.run(host, "hostname && uname -r", check=False, timeout=15.0)
            checks.append({
                "check": f"ssh:{host.name}",
                "ok": res.returncode == 0,
                "detail": res.stdout.strip().replace("\n", " ") or res.stderr.strip() or "dry-run",
            })

            # Verify required TCP ports are free.
            ports: list[int] = []
            if host.has_role("stream_manager"):
                ports.extend([host.sm_port, host.sm_health_port])
                if backend in ("raft", "both"):
                    ports.append(host.raft_port)
            if host.has_role("extent_node"):
                ports.extend([host.en_port, host.en_metrics_port])
            if host.has_role("broker") and ("profiling" in suite_set or "all" in suite_set):
                ports.extend([host.kafka_port, host.broker_health_port])
            ports = [p for p in sorted(set(ports)) if p > 0]
            if ports:
                port_expr = " or ".join(f"sport = :{p}" for p in ports)
                p_res = self.ssh.run(
                    host,
                    f"ss -Hltn {shlex.quote(port_expr)}",
                    check=False,
                    timeout=15.0,
                )
                busy = bool(p_res.stdout.strip())
                detail = f"busy: {p_res.stdout.strip()}" if busy else f"free ({ports})"
                if p_res.returncode != 0:
                    detail = f"port check failed (exit {p_res.returncode})"
                checks.append({
                    "check": f"ports:{host.name}",
                    "ok": p_res.returncode == 0 and not busy,
                    "detail": detail,
                })

            if "chaos" in suite_set or "all" in suite_set:
                b_res = self.ssh.run(
                    host,
                    f"{shlex.quote(host.blade_bin)} version",
                    check=False,
                    timeout=15.0,
                )
                checks.append({
                    "check": f"blade:{host.name}",
                    "ok": b_res.returncode == 0,
                    "detail": (b_res.stdout.strip() or b_res.stderr.strip() or "dry-run").splitlines()[0],
                })

        if backend in ("mysql", "both") and self.inv.mysql.host:
            admin = self._mysql_admin_host()
            if self.inv.mysql.docker_container:
                m_cmd = (
                    f"docker exec -e MYSQL_PWD=\"$MYSQL_PASSWORD\" "
                    f"{shlex.quote(self.inv.mysql.docker_container)} "
                    f"mysql -u{shlex.quote(self.inv.mysql.username)} -e 'SELECT 1'"
                )
            else:
                m_cmd = (
                    f"MYSQL_PWD=\"$MYSQL_PASSWORD\" mysql "
                    f"-h {shlex.quote(self.inv.mysql.host)} "
                    f"-P {self.inv.mysql.port} "
                    f"-u {shlex.quote(self.inv.mysql.username)} -e 'SELECT 1'"
                )
            m_res = self.ssh.run(
                admin, m_cmd, secret_env=self.creds.mysql_env(), check=False, timeout=15.0
            )
            checks.append({
                "check": f"mysql:{self.inv.mysql.host}:{self.inv.mysql.port}",
                "ok": m_res.returncode == 0,
                "detail": "connected" if m_res.returncode == 0 else m_res.stderr.strip(),
            })

        return checks
