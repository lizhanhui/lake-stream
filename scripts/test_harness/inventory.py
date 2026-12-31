"""Declarative TOML cluster inventory loader, validator, and credential resolver.

Security contract:
- Never hardcode or fall back to default MinIO credentials or literal secrets.
- Inventory TOML files reference credentials strictly by environment variable
  name (e.g., ``access_key_env``, ``secret_key_env``, ``password_env``).
- Literal credential keys in TOML files are rejected during validation.
"""

from __future__ import annotations

import os
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping

VALID_ROLES = frozenset({"stream_manager", "extent_node", "broker", "driver"})
VALID_BACKENDS = frozenset({"mysql", "raft"})

# Forbidden default credentials that must never be accepted or used as defaults.
FORBIDDEN_DEFAULT_SECRETS = frozenset({
    "minioadmin",
    "miniosecret",
    "CHANGE_ME_STRONG_SECRET",
})

# Literal secret keys disallowed anywhere in a TOML cluster inventory.
FORBIDDEN_TOML_SECRET_KEYS = frozenset({
    "password",
    "mysql_password",
    "access_key",
    "secret_key",
    "aws_access_key_id",
    "aws_secret_access_key",
    "minio_root_user",
    "minio_root_password",
})


class InventoryError(ValueError):
    """Raised when a cluster inventory TOML or credential environment is invalid."""


@dataclass(frozen=True)
class SshDefaults:
    """Default SSH transport parameters inherited by hosts unless overridden."""

    user: str = "root"
    port: int = 22
    key_path: str = ""
    extra_options: tuple[str, ...] = (
        "-o",
        "StrictHostKeyChecking=accept-new",
        "-o",
        "ConnectTimeout=10",
    )
    control_persist_secs: int = 60


@dataclass(frozen=True)
class HostSpec:
    """Single Linux host participating in one or more Lake Stream cluster roles."""

    name: str
    ssh_host: str
    advertise_ip: str
    roles: tuple[str, ...]
    ssh_user: str = "root"
    ssh_port: int = 22
    ssh_key: str = ""
    nic: str = "eth0"
    availability_zone: str = ""
    placement_group: str = ""
    cloud_vendor: str = ""
    work_dir: str = "/tmp/lake-stream-harness"
    node_id: str = ""
    raft_node_id: int = 0
    sm_port: int = 9800
    sm_health_port: int = 9810
    raft_port: int = 9802
    en_port: int = 9801
    en_metrics_port: int = 9811
    broker_id: int = 0
    kafka_port: int = 9092
    broker_mesh_port: int = 9093
    broker_ps_port: int = 7921
    broker_health_port: int = 9812
    pm_port: int = 7900
    pm_raft_port: int = 7911
    worker_cores: tuple[int, ...] = ()
    cpu_pin: str = ""
    max_memory_bytes: int = 0
    local_s3_endpoint: str = ""
    blade_bin: str = "blade"

    @property
    def ssh_target(self) -> str:
        return f"{self.ssh_user}@{self.ssh_host}"

    @property
    def effective_node_id(self) -> str:
        return self.node_id or f"en-{self.name}"

    @property
    def sm_addr(self) -> str:
        return f"{self.advertise_ip}:{self.sm_port}"

    @property
    def raft_addr(self) -> str:
        return f"{self.advertise_ip}:{self.raft_port}"

    @property
    def en_addr(self) -> str:
        return f"{self.advertise_ip}:{self.en_port}"

    @property
    def kafka_addr(self) -> str:
        return f"{self.advertise_ip}:{self.kafka_port}"

    @property
    def pm_addr(self) -> str:
        return f"{self.advertise_ip}:{self.pm_port}"

    @property
    def pm_raft_addr(self) -> str:
        return f"{self.advertise_ip}:{self.pm_raft_port}"

    def has_role(self, role: str) -> bool:
        return role in self.roles


@dataclass(frozen=True)
class MysqlConfig:
    """MySQL / OceanBase metadata database settings (password injected via env)."""

    host: str = ""
    port: int = 3306
    username: str = "root"
    password_env: str = "MYSQL_PASSWORD"
    database_prefix: str = "lake_stream_harness"
    max_connections: int = 64
    admin_host: str = ""
    docker_container: str = ""


@dataclass(frozen=True)
class S3Config:
    """Object store settings (credentials strictly injected via env var names)."""

    bucket: str = ""
    endpoint: str = ""
    region: str = "us-east-1"
    path_style: bool = True
    namespace_prefix: str = "harness"
    compression: str = "lz4"
    flush_concurrency: int = 4
    access_key_env: str = "AWS_ACCESS_KEY_ID"
    secret_key_env: str = "AWS_SECRET_ACCESS_KEY"
    # Optional isolated loop-backed S3 endpoint for ChaosBlade K2 disk-full test.
    k2_loop_host: str = ""
    k2_loop_endpoint: str = ""
    k2_loop_bucket: str = ""
    k2_loop_dir: str = "/data/silo-k2"
    k2_loop_size_mb: int = 2048


@dataclass(frozen=True)
class ResolvedCredentials:
    """Resolved runtime secrets with redacted repr/str."""

    mysql_password: str = ""
    aws_access_key_id: str = ""
    aws_secret_access_key: str = ""

    def __repr__(self) -> str:
        return (
            "ResolvedCredentials("
            f"mysql_password={'<set>' if self.mysql_password else '<unset>'}, "
            f"aws_access_key_id={'<set>' if self.aws_access_key_id else '<unset>'}, "
            f"aws_secret_access_key={'<set>' if self.aws_secret_access_key else '<unset>'})"
        )

    __str__ = __repr__

    def s3_env(self) -> dict[str, str]:
        env: dict[str, str] = {}
        if self.aws_access_key_id:
            env["AWS_ACCESS_KEY_ID"] = self.aws_access_key_id
        if self.aws_secret_access_key:
            env["AWS_SECRET_ACCESS_KEY"] = self.aws_secret_access_key
        return env

    def mysql_env(self) -> dict[str, str]:
        if self.mysql_password:
            return {"MYSQL_PASSWORD": self.mysql_password}
        return {}


@dataclass(frozen=True)
class ClusterInventory:
    """Complete validated cluster topology."""

    name: str
    description: str
    ssh: SshDefaults
    hosts: tuple[HostSpec, ...]
    mysql: MysqlConfig
    s3: S3Config
    driver_host: str
    default_backend: str = "mysql"
    cargo_target_dir: str = ""
    cloud_vendor: str = ""
    source_path: str = ""

    def stream_managers(self) -> list[HostSpec]:
        return [h for h in self.hosts if h.has_role("stream_manager")]

    def extent_nodes(self) -> list[HostSpec]:
        return [h for h in self.hosts if h.has_role("extent_node")]

    def brokers(self) -> list[HostSpec]:
        return [h for h in self.hosts if h.has_role("broker")]

    def driver(self) -> HostSpec:
        return self.host_by_name(self.driver_host)

    def host_by_name(self, name: str) -> HostSpec:
        for h in self.hosts:
            if h.name == name:
                return h
        raise InventoryError(f"unknown host name '{name}' in cluster '{self.name}'")

    def host_by_en_addr(self, addr: str) -> HostSpec | None:
        for h in self.extent_nodes():
            if h.en_addr == addr or h.advertise_ip == addr:
                return h
        return None

    def all_ssh_ports(self) -> set[int]:
        """All SSH ports across the cluster (plus port 22) for ChaosBlade safety."""
        ports = {22, self.ssh.port}
        for h in self.hosts:
            ports.add(h.ssh_port)
        return ports

    def sm_addrs(self, backend: str) -> list[str]:
        sms = self.stream_managers()
        if backend == "mysql":
            return [sms[0].sm_addr]
        return [h.sm_addr for h in sms]

    def pm_addrs(self) -> list[str]:
        sms = self.stream_managers()
        return [sms[0].pm_addr] if sms else []

    def resolve_credentials(
        self,
        env: Mapping[str, str] | None = None,
        *,
        require_mysql: bool = False,
        require_s3: bool = True,
    ) -> ResolvedCredentials:
        source = dict(os.environ if env is None else env)
        mysql_pw = source.get(self.mysql.password_env, "").strip()
        s3_key = source.get(self.s3.access_key_env, "").strip()
        s3_secret = source.get(self.s3.secret_key_env, "").strip()

        missing: list[str] = []
        if require_mysql and self.mysql.host and not mysql_pw:
            missing.append(self.mysql.password_env)
        if require_s3 and self.s3.bucket:
            if not s3_key:
                missing.append(self.s3.access_key_env)
            if not s3_secret:
                missing.append(self.s3.secret_key_env)

        if missing:
            raise InventoryError(
                "missing required credential environment variable(s): "
                + ", ".join(sorted(set(missing)))
            )

        for label, value in (
            (self.s3.access_key_env, s3_key),
            (self.s3.secret_key_env, s3_secret),
            (self.mysql.password_env, mysql_pw),
        ):
            if value and value.lower() in {s.lower() for s in FORBIDDEN_DEFAULT_SECRETS}:
                raise InventoryError(
                    f"credential env var '{label}' uses a forbidden default/placeholder value"
                )

        return ResolvedCredentials(
            mysql_password=mysql_pw,
            aws_access_key_id=s3_key,
            aws_secret_access_key=s3_secret,
        )

    def validate(self) -> None:
        if not self.name:
            raise InventoryError("cluster.name must be non-empty")
        if self.default_backend not in VALID_BACKENDS:
            raise InventoryError(
                f"cluster.default_backend must be one of {sorted(VALID_BACKENDS)}, "
                f"got '{self.default_backend}'"
            )
        if not self.hosts:
            raise InventoryError("inventory must define at least one [[hosts]] entry")

        seen_names: set[str] = set()
        seen_raft_ids: set[int] = set()
        seen_broker_ids: set[int] = set()

        for h in self.hosts:
            if not h.name:
                raise InventoryError("every [[hosts]] entry must define a non-empty name")
            if h.name in seen_names:
                raise InventoryError(f"duplicate host name '{h.name}'")
            seen_names.add(h.name)

            if not h.ssh_host:
                raise InventoryError(f"host '{h.name}': ssh_host must be non-empty")
            if not h.advertise_ip:
                raise InventoryError(f"host '{h.name}': advertise_ip must be non-empty")
            if not h.roles:
                raise InventoryError(f"host '{h.name}': roles must be non-empty")
            invalid_roles = set(h.roles) - VALID_ROLES
            if invalid_roles:
                raise InventoryError(
                    f"host '{h.name}': invalid role(s) {sorted(invalid_roles)}; "
                    f"expected subset of {sorted(VALID_ROLES)}"
                )
            for port_name, port_val in (
                ("ssh_port", h.ssh_port),
                ("sm_port", h.sm_port),
                ("sm_health_port", h.sm_health_port),
                ("raft_port", h.raft_port),
                ("en_port", h.en_port),
                ("en_metrics_port", h.en_metrics_port),
                ("kafka_port", h.kafka_port),
                ("broker_mesh_port", h.broker_mesh_port),
                ("broker_ps_port", h.broker_ps_port),
                ("broker_health_port", h.broker_health_port),
                ("pm_port", h.pm_port),
                ("pm_raft_port", h.pm_raft_port),
            ):
                if not (0 <= port_val <= 65535):
                    raise InventoryError(
                        f"host '{h.name}': {port_name}={port_val} out of range 0..65535"
                    )
            if h.ssh_port == 0:
                raise InventoryError(f"host '{h.name}': ssh_port must be >= 1")

            # Guard against service ports colliding with the host's SSH port.
            service_ports = {
                "sm_port": h.sm_port if h.has_role("stream_manager") else 0,
                "raft_port": h.raft_port if h.has_role("stream_manager") else 0,
                "en_port": h.en_port if h.has_role("extent_node") else 0,
                "kafka_port": h.kafka_port if h.has_role("broker") else 0,
            }
            for pname, pval in service_ports.items():
                if pval and pval == h.ssh_port:
                    raise InventoryError(
                        f"host '{h.name}': {pname} ({pval}) must not equal ssh_port ({h.ssh_port})"
                    )

            if h.has_role("stream_manager") and h.raft_node_id > 0:
                if h.raft_node_id in seen_raft_ids:
                    raise InventoryError(
                        f"duplicate raft_node_id {h.raft_node_id} on host '{h.name}'"
                    )
                seen_raft_ids.add(h.raft_node_id)

            if h.has_role("broker") and h.broker_id > 0:
                if h.broker_id in seen_broker_ids:
                    raise InventoryError(
                        f"duplicate broker_id {h.broker_id} on host '{h.name}'"
                    )
                seen_broker_ids.add(h.broker_id)

        if not self.stream_managers():
            raise InventoryError("inventory must have at least one host with role 'stream_manager'")
        if not self.extent_nodes():
            raise InventoryError("inventory must have at least one host with role 'extent_node'")
        if self.driver_host not in seen_names:
            raise InventoryError(
                f"cluster.driver_host '{self.driver_host}' does not match any [[hosts]] entry"
            )
        if self.mysql.admin_host and self.mysql.admin_host not in seen_names:
            raise InventoryError(
                f"mysql.admin_host '{self.mysql.admin_host}' does not match any [[hosts]] entry"
            )
        if self.s3.k2_loop_host and self.s3.k2_loop_host not in seen_names:
            raise InventoryError(
                f"s3.k2_loop_host '{self.s3.k2_loop_host}' does not match any [[hosts]] entry"
            )


def _reject_literal_secrets(obj: Any, path: str = "") -> None:
    if isinstance(obj, dict):
        for k, v in obj.items():
            key_path = f"{path}.{k}" if path else str(k)
            if str(k).lower() in FORBIDDEN_TOML_SECRET_KEYS:
                raise InventoryError(
                    f"forbidden literal credential key '{key_path}' in TOML inventory; "
                    "use an '*_env' key referencing an environment variable instead"
                )
            _reject_literal_secrets(v, key_path)
    elif isinstance(obj, list):
        for idx, item in enumerate(obj):
            _reject_literal_secrets(item, f"{path}[{idx}]")


def load_env_file(path: str | Path) -> dict[str, str]:
    """Parse a dotenv file into a ``dict`` without mutating ``os.environ``."""
    p = Path(path)
    if not p.is_file():
        raise InventoryError(f"env file not found: {p}")
    parsed: dict[str, str] = {}
    for lineno, raw in enumerate(p.read_text(encoding="utf-8").splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if "=" not in line:
            raise InventoryError(f"{p}:{lineno}: expected KEY=VALUE")
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        parsed[key] = value
    return parsed


def load_inventory(path: str | Path) -> ClusterInventory:
    """Load and validate a cluster inventory TOML file."""
    p = Path(path)
    if not p.is_file():
        raise InventoryError(f"cluster inventory not found: {p}")
    with p.open("rb") as fh:
        data = tomllib.load(fh)
    return parse_inventory_dict(data, source_path=str(p))


def parse_inventory_dict(
    data: Mapping[str, Any], *, source_path: str = ""
) -> ClusterInventory:
    """Construct and validate a ``ClusterInventory`` from a parsed TOML dict."""
    _reject_literal_secrets(dict(data))

    cluster_tbl = data.get("cluster", {})
    ssh_tbl = data.get("ssh", {})
    mysql_tbl = data.get("mysql", {})
    s3_tbl = data.get("s3", {})
    hosts_raw = data.get("hosts", [])

    ssh_defaults = SshDefaults(
        user=str(ssh_tbl.get("user", "root")),
        port=int(ssh_tbl.get("port", 22)),
        key_path=str(ssh_tbl.get("key_path", "")),
        extra_options=tuple(
            str(x)
            for x in ssh_tbl.get(
                "extra_options",
                ["-o", "StrictHostKeyChecking=accept-new", "-o", "ConnectTimeout=10"],
            )
        ),
        control_persist_secs=int(ssh_tbl.get("control_persist_secs", 60)),
    )

    default_work_dir = str(cluster_tbl.get("work_dir", "/tmp/lake-stream-harness"))
    default_nic = str(cluster_tbl.get("default_nic", "eth0"))
    default_blade_bin = str(cluster_tbl.get("blade_bin", "blade"))
    default_cloud_vendor = str(cluster_tbl.get("cloud_vendor", "")).strip()

    hosts: list[HostSpec] = []
    next_raft_id = 1
    next_broker_id = 1
    for entry in hosts_raw:
        roles = tuple(str(r) for r in entry.get("roles", []))
        raft_id = int(entry.get("raft_node_id", 0))
        if "stream_manager" in roles and raft_id == 0:
            raft_id = next_raft_id
            next_raft_id += 1
        elif raft_id >= next_raft_id:
            next_raft_id = raft_id + 1

        broker_id = int(entry.get("broker_id", 0))
        if "broker" in roles and broker_id == 0:
            broker_id = next_broker_id
            next_broker_id += 1
        elif broker_id >= next_broker_id:
            next_broker_id = broker_id + 1

        hosts.append(
            HostSpec(
                name=str(entry.get("name", "")),
                ssh_host=str(entry.get("ssh_host", entry.get("name", ""))),
                advertise_ip=str(entry.get("advertise_ip", "")),
                roles=roles,
                ssh_user=str(entry.get("ssh_user", ssh_defaults.user)),
                ssh_port=int(entry.get("ssh_port", ssh_defaults.port)),
                ssh_key=str(entry.get("ssh_key", ssh_defaults.key_path)),
                nic=str(entry.get("nic", default_nic)),
                availability_zone=str(entry.get("availability_zone", "")),
                placement_group=str(entry.get("placement_group", "")),
                cloud_vendor=str(entry.get("cloud_vendor", default_cloud_vendor)).strip(),
                work_dir=str(entry.get("work_dir", default_work_dir)),
                node_id=str(entry.get("node_id", "")),
                raft_node_id=raft_id,
                sm_port=int(entry.get("sm_port", 9800)),
                sm_health_port=int(entry.get("sm_health_port", 9810)),
                raft_port=int(entry.get("raft_port", 9802)),
                en_port=int(entry.get("en_port", 9801)),
                en_metrics_port=int(entry.get("en_metrics_port", 9811)),
                broker_id=broker_id,
                kafka_port=int(entry.get("kafka_port", 9092)),
                broker_mesh_port=int(entry.get("broker_mesh_port", 9093)),
                broker_ps_port=int(entry.get("broker_ps_port", 7921)),
                broker_health_port=int(entry.get("broker_health_port", 9812)),
                pm_port=int(entry.get("pm_port", 7900)),
                pm_raft_port=int(entry.get("pm_raft_port", 7911)),
                worker_cores=tuple(int(c) for c in entry.get("worker_cores", [])),
                cpu_pin=str(entry.get("cpu_pin", "")),
                max_memory_bytes=int(entry.get("max_memory_bytes", 0)),
                local_s3_endpoint=str(entry.get("local_s3_endpoint", "")),
                blade_bin=str(entry.get("blade_bin", default_blade_bin)),
            )
        )

    driver_host = str(cluster_tbl.get("driver_host", ""))
    if not driver_host:
        for h in hosts:
            if h.has_role("driver"):
                driver_host = h.name
                break
        if not driver_host and hosts:
            driver_host = hosts[0].name

    mysql_cfg = MysqlConfig(
        host=str(mysql_tbl.get("host", "")),
        port=int(mysql_tbl.get("port", 3306)),
        username=str(mysql_tbl.get("username", "root")),
        password_env=str(mysql_tbl.get("password_env", "MYSQL_PASSWORD")),
        database_prefix=str(mysql_tbl.get("database_prefix", "lake_stream_harness")),
        max_connections=int(mysql_tbl.get("max_connections", 64)),
        admin_host=str(mysql_tbl.get("admin_host", "")),
        docker_container=str(mysql_tbl.get("docker_container", "")),
    )

    s3_cfg = S3Config(
        bucket=str(s3_tbl.get("bucket", "")),
        endpoint=str(s3_tbl.get("endpoint", "")),
        region=str(s3_tbl.get("region", "us-east-1")),
        path_style=bool(s3_tbl.get("path_style", True)),
        namespace_prefix=str(s3_tbl.get("namespace_prefix", "harness")),
        compression=str(s3_tbl.get("compression", "lz4")),
        flush_concurrency=int(s3_tbl.get("flush_concurrency", 4)),
        access_key_env=str(s3_tbl.get("access_key_env", "AWS_ACCESS_KEY_ID")),
        secret_key_env=str(s3_tbl.get("secret_key_env", "AWS_SECRET_ACCESS_KEY")),
        k2_loop_host=str(s3_tbl.get("k2_loop_host", "")),
        k2_loop_endpoint=str(s3_tbl.get("k2_loop_endpoint", "")),
        k2_loop_bucket=str(s3_tbl.get("k2_loop_bucket", "")),
        k2_loop_dir=str(s3_tbl.get("k2_loop_dir", "/data/silo-k2")),
        k2_loop_size_mb=int(s3_tbl.get("k2_loop_size_mb", 2048)),
    )

    inv = ClusterInventory(
        name=str(cluster_tbl.get("name", "")),
        description=str(cluster_tbl.get("description", "")),
        ssh=ssh_defaults,
        hosts=tuple(hosts),
        mysql=mysql_cfg,
        s3=s3_cfg,
        driver_host=driver_host,
        default_backend=str(cluster_tbl.get("default_backend", "mysql")),
        cargo_target_dir=str(cluster_tbl.get("cargo_target_dir", "")),
        cloud_vendor=default_cloud_vendor,
        source_path=source_path,
    )
    inv.validate()
    return inv
