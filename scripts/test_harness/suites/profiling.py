"""Performance Profiling & Benchmark suite (``docs/testing/profiling-kafka-throughput.md``).

Orchestrates:
- ``store_append`` (Criterion in-process micro-benchmark: 64 B / 256 B / 1 KiB / 4 KiB)
- ``pipeline_append`` (Loopback E2E RF=2 Memory)
- ``pipeline_append_cluster`` (Single-stream cross-host S3 matrix)
- ``concurrent_multi_stream_cluster`` (Multi-stream cross-host S3 matrix)
- ``kafka_cluster`` (``confluent-kafka`` via stateless ``lake-broker``)
"""

from __future__ import annotations

import logging
import re
import shlex
import time
from dataclasses import dataclass, field
from typing import Any

from ..cluster import ClusterProfile
from .base import CaseResult, CaseSpec, CaseStatus, SuiteRunner, parse_duration_to_ms

LOG = logging.getLogger("test_harness.suites.profiling")


@dataclass(frozen=True)
class ProfilingScenario:
    case_id: str
    description: str
    kind: str  # "criterion" | "loopback" | "pipeline_cluster" | "multi_stream" | "kafka"
    bench_name: str
    rf: int = 2
    payload_bytes: int = 1024
    duration_secs: int = 25
    env_overrides: dict[str, str] = field(default_factory=dict)
    requires_brokers: bool = False
    requires_mysql: bool = False


PROFILING_SCENARIOS: tuple[ProfilingScenario, ...] = (
    ProfilingScenario(
        "STORE_APPEND",
        "In-process ExtentNodeStore handle_frame micro-bench (64B/256B/1KiB/4KiB)",
        "criterion",
        "store_append",
        rf=1,
        duration_secs=15,
    ),
    ProfilingScenario(
        "PIPELINE_LOOPBACK_1K",
        "Loopback pipeline_append RF=2 Memory @ 1 KiB",
        "loopback",
        "pipeline_append",
        rf=2,
        payload_bytes=1024,
        duration_secs=20,
        requires_mysql=True,
    ),
    ProfilingScenario(
        "PIPELINE_LOOPBACK_4K",
        "Loopback pipeline_append RF=2 Memory @ 4 KiB",
        "loopback",
        "pipeline_append",
        rf=2,
        payload_bytes=4096,
        duration_secs=20,
        requires_mysql=True,
    ),
    ProfilingScenario(
        "PIPELINE_CLUSTER_RF2_1K",
        "Single-stream cluster S3 RF=2 @ 1 KiB",
        "pipeline_cluster",
        "pipeline_append_cluster",
        rf=2,
        payload_bytes=1024,
        duration_secs=25,
    ),
    ProfilingScenario(
        "PIPELINE_CLUSTER_RF3_1K",
        "Single-stream cluster S3 RF=3 @ 1 KiB (hedged quorum)",
        "pipeline_cluster",
        "pipeline_append_cluster",
        rf=3,
        payload_bytes=1024,
        duration_secs=25,
    ),
    ProfilingScenario(
        "PIPELINE_CLUSTER_RF2_4K",
        "Single-stream cluster S3 RF=2 @ 4 KiB",
        "pipeline_cluster",
        "pipeline_append_cluster",
        rf=2,
        payload_bytes=4096,
        duration_secs=25,
    ),
    ProfilingScenario(
        "PIPELINE_CLUSTER_RF3_4K",
        "Single-stream cluster S3 RF=3 @ 4 KiB",
        "pipeline_cluster",
        "pipeline_append_cluster",
        rf=3,
        payload_bytes=4096,
        duration_secs=25,
    ),
    ProfilingScenario(
        "MULTI_STREAM_RF2_1K",
        "9-stream cluster S3 RF=2 @ 1 KiB (2 writers x 16 pipe)",
        "multi_stream",
        "concurrent_multi_stream_cluster",
        rf=2,
        payload_bytes=1024,
        duration_secs=30,
        env_overrides={"BENCH_STREAMS": "9", "BENCH_WRITERS": "2", "BENCH_PIPELINE": "16", "BENCH_MAX_EXTENT_MB": "64"},
    ),
    ProfilingScenario(
        "MULTI_STREAM_RF3_1K",
        "9-stream cluster S3 RF=3 @ 1 KiB (2 writers x 16 pipe)",
        "multi_stream",
        "concurrent_multi_stream_cluster",
        rf=3,
        payload_bytes=1024,
        duration_secs=30,
        env_overrides={"BENCH_STREAMS": "9", "BENCH_WRITERS": "2", "BENCH_PIPELINE": "16", "BENCH_MAX_EXTENT_MB": "64"},
    ),
    ProfilingScenario(
        "MULTI_STREAM_RF2_4K",
        "9-stream cluster S3 RF=2 @ 4 KiB (2 writers x 16 pipe)",
        "multi_stream",
        "concurrent_multi_stream_cluster",
        rf=2,
        payload_bytes=4096,
        duration_secs=30,
        env_overrides={"BENCH_STREAMS": "9", "BENCH_WRITERS": "2", "BENCH_PIPELINE": "16", "BENCH_MAX_EXTENT_MB": "32"},
    ),
    ProfilingScenario(
        "MULTI_STREAM_RF3_4K",
        "9-stream cluster S3 RF=3 @ 4 KiB (2 writers x 16 pipe)",
        "multi_stream",
        "concurrent_multi_stream_cluster",
        rf=3,
        payload_bytes=4096,
        duration_secs=30,
        env_overrides={"BENCH_STREAMS": "9", "BENCH_WRITERS": "2", "BENCH_PIPELINE": "16", "BENCH_MAX_EXTENT_MB": "32"},
    ),
    # Kafka cluster benchmarks via lake-broker
    ProfilingScenario(
        "KAFKA_UNBATCHED_PRODUCE",
        "Kafka 1p RF=3 S3 unbatched produce (4p, pipe=16, 1B batch)",
        "kafka",
        "kafka_cluster",
        rf=3,
        payload_bytes=1024,
        duration_secs=25,
        env_overrides={
            "BENCH_MODE": "produce",
            "BENCH_PRODUCERS": "4",
            "BENCH_PIPELINE": "16",
            "BENCH_BATCH_BYTES": "1",
            "BENCH_COMPRESSION": "none",
            "BENCH_ENABLE_IDEMPOTENCE": "0",
            "BENCH_RECREATE_TOPIC": "1",
            "BENCH_DELETE_AFTER": "1",
        },
        requires_brokers=True,
    ),
    ProfilingScenario(
        "KAFKA_BATCHED_PRODUCE",
        "Kafka 1p RF=3 S3 batched produce (4p, pipe=256, 16KiB)",
        "kafka",
        "kafka_cluster",
        rf=3,
        payload_bytes=1024,
        duration_secs=25,
        env_overrides={
            "BENCH_MODE": "produce",
            "BENCH_PRODUCERS": "4",
            "BENCH_PIPELINE": "256",
            "BENCH_BATCH_BYTES": "16384",
            "BENCH_COMPRESSION": "none",
            "BENCH_ENABLE_IDEMPOTENCE": "0",
            "BENCH_RECREATE_TOPIC": "1",
            "BENCH_DELETE_AFTER": "1",
        },
        requires_brokers=True,
    ),
    ProfilingScenario(
        "KAFKA_BOTH_NONE",
        "Kafka 1p RF=3 S3 balanced live produce+consume (1p+1c, pipe=64, none)",
        "kafka",
        "kafka_cluster",
        rf=3,
        payload_bytes=1024,
        duration_secs=25,
        env_overrides={
            "BENCH_MODE": "both",
            "BENCH_PRODUCERS": "1",
            "BENCH_CONSUMERS": "1",
            "BENCH_PIPELINE": "64",
            "BENCH_BATCH_BYTES": "16384",
            "BENCH_COMPRESSION": "none",
            "BENCH_ENABLE_IDEMPOTENCE": "0",
            "BENCH_RECREATE_TOPIC": "1",
            "BENCH_DELETE_AFTER": "1",
        },
        requires_brokers=True,
    ),
    ProfilingScenario(
        "KAFKA_BOTH_LZ4",
        "Kafka 1p RF=3 S3 batched live produce+consume (4p+1c, pipe=256, lz4)",
        "kafka",
        "kafka_cluster",
        rf=3,
        payload_bytes=1024,
        duration_secs=25,
        env_overrides={
            "BENCH_MODE": "both",
            "BENCH_PRODUCERS": "4",
            "BENCH_CONSUMERS": "1",
            "BENCH_PIPELINE": "256",
            "BENCH_BATCH_BYTES": "16384",
            "BENCH_COMPRESSION": "lz4",
            "BENCH_ENABLE_IDEMPOTENCE": "0",
            "BENCH_RECREATE_TOPIC": "1",
            "BENCH_DELETE_AFTER": "1",
        },
        requires_brokers=True,
    ),
    ProfilingScenario(
        "KAFKA_MULTI_10X10",
        "Kafka 10 topics x 10 partitions (100p) RF=2 S3 idempotent live both",
        "kafka",
        "kafka_cluster",
        rf=2,
        payload_bytes=1024,
        duration_secs=20,
        env_overrides={
            "BENCH_MODE": "both",
            "BENCH_TOPICS": "10",
            "BENCH_PARTITIONS": "10",
            "BENCH_PRODUCERS": "8",
            "BENCH_CONSUMERS": "8",
            "BENCH_PIPELINE": "256",
            "BENCH_BATCH_BYTES": "16384",
            "BENCH_LINGER_MS": "5",
            "BENCH_MAX_IN_FLIGHT_REQS": "5",
            "BENCH_ENABLE_IDEMPOTENCE": "1",
            "BENCH_COMPRESSION": "none",
            "BENCH_RECREATE_TOPIC": "1",
            "BENCH_DELETE_AFTER": "1",
        },
        requires_brokers=True,
    ),
)

_SCENARIO_MAP = {s.case_id: s for s in PROFILING_SCENARIOS}

# Regex parsers matching benches/*.rs output exactly.
_TOTAL_APPEND_RE = re.compile(
    r"TOTAL\s+([0-9.]+)\s+ops/s\s+([0-9.]+)\s+MB/s\s+(\d+)\s+appends\s+"
    r"(\d+)\s+errors\s+(\d+)\s+reconn\s*\|\s*avg\s+(\S+)\s+p99\s+(\S+)\s+p99\.9\s+(\S+)\s+max\s+(\S+)"
)

_KAFKA_ROLE_RE = re.compile(
    r"TOTAL\s+(PRODUCE|CONSUME)\s+([0-9.]+)\s+rec/s\s+([0-9.]+)\s+MB/s\s+"
    r"([0-9.]+)\s+(?:ops|poll)/s\s+(\d+)\s+records\s+(\d+)\s+errors\s+(\d+)\s+reconn\s*\|\s*"
    r"avg\s+(\S+)\s+p50\s+(\S+)\s+p99\s+(\S+)\s+p99\.9\s+(\S+)\s+max\s+(\S+)"
)

_KAFKA_E2E_RE = re.compile(
    r"TOTAL\s+E2E\s+produce->consume latency\s+\((\d+)\s+samples\)\s*\|\s*"
    r"avg\s+(\S+)\s+p50\s+(\S+)\s+p99\s+(\S+)\s+p99\.9\s+(\S+)\s+max\s+(\S+)"
)

_CRITERION_BENCH_RE = re.compile(r"^(store_append_\w+/\S+)\s*$")
_CRITERION_TIME_RE = re.compile(
    r"time:\s+\[\s*([0-9.]+\s*(?:ns|us|µs|μs|ms|s))\s+([0-9.]+\s*(?:ns|us|µs|μs|ms|s))\s+([0-9.]+\s*(?:ns|us|µs|μs|ms|s))\s*\]"
)
_CRITERION_THRPT_RE = re.compile(
    r"thrpt:\s+\[\s*([0-9.]+)\s+(KiB|MiB|GiB|B)/s\s+([0-9.]+)\s+(KiB|MiB|GiB|B)/s\s+([0-9.]+)\s+(KiB|MiB|GiB|B)/s\s*\]"
)


def _to_mib_s(value: float, unit: str) -> float:
    if unit == "GiB":
        return value * 1024.0
    if unit == "MiB":
        return value
    if unit == "KiB":
        return value / 1024.0
    return value / (1024.0 * 1024.0)


def parse_criterion_output(text: str) -> dict[str, Any]:
    """Parse Criterion ``store_append`` benchmark stdout into normalized metrics."""
    metrics: dict[str, float] = {}
    cases: dict[str, dict[str, float]] = {}
    current_name: str | None = None

    for raw in text.splitlines():
        line = raw.strip()
        m_name = _CRITERION_BENCH_RE.match(line)
        if m_name:
            current_name = m_name.group(1)
            continue
        if current_name is None:
            continue

        m_time = _CRITERION_TIME_RE.search(line)
        if m_time:
            median_ms = parse_duration_to_ms(m_time.group(2))
            if median_ms is not None:
                key = re.sub(r"[^a-zA-Z0-9]+", "_", current_name).strip("_")
                cases.setdefault(current_name, {})["median_us"] = round(median_ms * 1000.0, 3)
                metrics[f"{key}_median_us"] = round(median_ms * 1000.0, 3)

        m_thrpt = _CRITERION_THRPT_RE.search(line)
        if m_thrpt:
            med_mib = _to_mib_s(float(m_thrpt.group(3)), m_thrpt.group(4))
            key = re.sub(r"[^a-zA-Z0-9]+", "_", current_name).strip("_")
            cases.setdefault(current_name, {})["thrpt_mib_s"] = round(med_mib, 2)
            metrics[f"{key}_mib_s"] = round(med_mib, 2)

    # Promote canonical 1KiB single-thread numbers to top-level comparison metrics.
    if "store_append_single_payload_1KiB_mib_s" in metrics:
        metrics["mb_s"] = metrics["store_append_single_payload_1KiB_mib_s"]
    if "store_append_single_payload_1KiB_median_us" in metrics:
        metrics["p50_ms"] = round(metrics["store_append_single_payload_1KiB_median_us"] / 1000.0, 6)

    return {
        "metrics": metrics,
        "invariants": {"summary_found": bool(cases)},
        "details": {"benchmarks": cases},
    }


def parse_pipeline_output(text: str) -> dict[str, Any]:
    """Parse ``pipeline_append*`` and ``concurrent_multi_stream_cluster`` summary line."""
    metrics: dict[str, float] = {}
    invariants: dict[str, Any] = {"summary_found": False, "errors": 0, "reconnects": 0}

    m = _TOTAL_APPEND_RE.search(text)
    if m:
        invariants["summary_found"] = True
        metrics["ops_s"] = float(m.group(1))
        metrics["mb_s"] = float(m.group(2))
        metrics["total_appends"] = float(int(m.group(3)))
        errors = int(m.group(4))
        reconn = int(m.group(5))
        metrics["errors"] = float(errors)
        metrics["reconnects"] = float(reconn)
        invariants["errors"] = errors
        invariants["reconnects"] = reconn
        for key, tok in (
            ("avg_ms", m.group(6)),
            ("p99_ms", m.group(7)),
            ("p999_ms", m.group(8)),
            ("max_ms", m.group(9)),
        ):
            val = parse_duration_to_ms(tok)
            if val is not None:
                metrics[key] = round(val, 4)

    return {"metrics": metrics, "invariants": invariants, "details": {}}


def parse_kafka_output(text: str) -> dict[str, Any]:
    """Parse ``benches/kafka_cluster.rs`` summary lines (PRODUCE / CONSUME / E2E)."""
    metrics: dict[str, float] = {}
    invariants: dict[str, Any] = {
        "summary_found": False,
        "produce_errors": 0,
        "consume_errors": 0,
        "reconnects": 0,
    }
    roles_seen: list[str] = []

    for m in _KAFKA_ROLE_RE.finditer(text):
        role = m.group(1).lower()
        roles_seen.append(role)
        invariants["summary_found"] = True
        rec_s = float(m.group(2))
        mb_s = float(m.group(3))
        ops_s = float(m.group(4))
        records = int(m.group(5))
        errors = int(m.group(6))
        reconn = int(m.group(7))
        metrics[f"{role}_rec_s"] = rec_s
        metrics[f"{role}_mb_s"] = mb_s
        metrics[f"{role}_ops_s"] = ops_s
        metrics[f"{role}_records"] = float(records)
        metrics[f"{role}_errors"] = float(errors)
        metrics[f"{role}_reconnects"] = float(reconn)
        invariants[f"{role}_errors"] = errors
        invariants["reconnects"] += reconn

        for suffix, tok in (
            ("avg_ms", m.group(8)),
            ("p50_ms", m.group(9)),
            ("p99_ms", m.group(10)),
            ("p999_ms", m.group(11)),
            ("max_ms", m.group(12)),
        ):
            val = parse_duration_to_ms(tok)
            if val is not None:
                metrics[f"{role}_{suffix}"] = round(val, 4)

    live = re.search(
        r"LIVE CHECK stalled=(\d+) discontinuities=(\d+) skipped=(\d+) peak_partition_lag=(\d+)",
        text,
    )
    if live:
        for key, value in zip(("stalled_partitions", "offset_discontinuities", "skipped_records",
                               "peak_partition_lag"), live.groups()):
            metrics[key] = float(value)
            invariants[key] = int(value)

    # Promote produce (or consume if consume-only) as canonical top-level throughput/latency.
    primary_role = "produce" if "produce" in roles_seen else (roles_seen[0] if roles_seen else "")
    if primary_role:
        metrics["ops_s"] = metrics.get(f"{primary_role}_rec_s", 0.0)
        metrics["mb_s"] = metrics.get(f"{primary_role}_mb_s", 0.0)
        for k in ("avg_ms", "p50_ms", "p99_ms", "p999_ms", "max_ms"):
            if f"{primary_role}_{k}" in metrics:
                metrics[k] = metrics[f"{primary_role}_{k}"]

    m_e2e = _KAFKA_E2E_RE.search(text)
    if m_e2e:
        metrics["e2e_samples"] = float(int(m_e2e.group(1)))
        for suffix, tok in (
            ("e2e_avg_ms", m_e2e.group(2)),
            ("e2e_p50_ms", m_e2e.group(3)),
            ("e2e_p99_ms", m_e2e.group(4)),
            ("e2e_p999_ms", m_e2e.group(5)),
            ("e2e_max_ms", m_e2e.group(6)),
        ):
            val = parse_duration_to_ms(tok)
            if val is not None:
                metrics[suffix] = round(val, 4)

    return {
        "metrics": metrics,
        "invariants": invariants,
        "details": {"roles": roles_seen},
    }


def kafka_case_ok(parsed: dict[str, Any], mode: str) -> bool:
    """Require evidence of successful delivery for every requested role."""
    inv = parsed["invariants"]
    mode = mode.lower()
    if mode in ("produce", "prod", "write"):
        roles = ("produce",)
    elif mode in ("consume", "cons", "read"):
        roles = ("consume",)
    else:
        roles = ("produce", "consume")
        # Do not silently certify a live run from an older or truncated report.
        if any(inv.get(key) != 0 for key in (
            "stalled_partitions", "offset_discontinuities", "skipped_records"
        )):
            return False
    return all(parsed["metrics"].get(f"{role}_records", 0) > 0
               and inv.get(f"{role}_errors") == 0 for role in roles)


class ProfilingSuite(SuiteRunner):
    """Runs micro-benchmarks, loopback, cluster S3, and Kafka benchmarks."""

    name = "profiling"
    journal_s3 = False

    @classmethod
    def list_cases(cls) -> list[CaseSpec]:
        return [
            CaseSpec(
                case_id=s.case_id,
                suite=cls.name,
                description=s.description,
                tags=(s.kind, f"rf{s.rf}"),
            )
            for s in PROFILING_SCENARIOS
        ]

    @classmethod
    def required_bins(cls) -> tuple[str, ...]:
        return ("stream-manager", "partition-manager", "extent-node", "lake-broker", "lsctl")

    @classmethod
    def required_benches(cls) -> tuple[tuple[str | None, str], ...]:
        return (
            ("extent-node", "store_append"),
            (None, "pipeline_append"),
            (None, "pipeline_append_cluster"),
            (None, "concurrent_multi_stream_cluster"),
            (None, "kafka_cluster"),
        )

    def run_case(self, spec: CaseSpec, backend: str) -> CaseResult:
        scenario = _SCENARIO_MAP[spec.case_id]
        t0 = time.monotonic()
        ens = self.cluster.inv.extent_nodes()
        brokers = self.cluster.inv.brokers()

        if scenario.requires_mysql and backend != "mysql":
            return CaseResult(
                case_id=spec.case_id,
                suite=self.name,
                backend=backend,
                status=CaseStatus.SKIP,
                duration_s=0.0,
                details={"reason": f"{spec.case_id} requires metadata_backend='mysql'"},
            )
        if scenario.requires_brokers and not brokers:
            return CaseResult(
                case_id=spec.case_id,
                suite=self.name,
                backend=backend,
                status=CaseStatus.SKIP,
                duration_s=0.0,
                details={"reason": f"{spec.case_id} requires at least one 'broker' host in inventory"},
            )
        if scenario.kind in ("pipeline_cluster", "multi_stream", "kafka") and len(ens) < scenario.rf:
            return CaseResult(
                case_id=spec.case_id,
                suite=self.name,
                backend=backend,
                status=CaseStatus.SKIP,
                duration_s=0.0,
                details={"reason": f"requires >= {scenario.rf} extent_nodes (found {len(ens)})"},
            )

        case_log_dir = self.artifacts_dir / "logs" / f"profiling-{backend}-{spec.case_id}"
        driver_log_local = case_log_dir / f"{scenario.bench_name}.log"
        driver = self.cluster.inv.driver()
        bench_bin = self.cluster.bin_path(driver, scenario.bench_name)

        started_cluster = False
        try:
            env: dict[str, str] = dict(scenario.env_overrides)
            secret_env: dict[str, str] = {}
            duration_secs = self.scaled_secs(scenario.duration_secs, minimum=5)

            if scenario.kind == "criterion":
                cmd = f"{shlex.quote(bench_bin)} --bench store_append_single"
            elif scenario.kind == "loopback":
                db_name = f"{self.cluster.inv.mysql.database_prefix}_loopback"
                self.cluster.reset_mysql_database(db_name)
                env.update({
                    "MYSQL_HOST": self.cluster.inv.mysql.host,
                    "MYSQL_PORT": str(self.cluster.inv.mysql.port),
                    "MYSQL_USER": self.cluster.inv.mysql.username,
                    "MYSQL_DATABASE": db_name,
                    "BENCH_PAYLOAD_BYTES": str(scenario.payload_bytes),
                    "BENCH_DURATION_SECS": str(duration_secs),
                })
                secret_env.update(self.cluster.creds.mysql_env())
                cmd = shlex.quote(bench_bin)
            else:
                profile = ClusterProfile(
                    case_tag=f"prof_{backend}_{spec.case_id}",
                    heartbeat_interval_ms=3000,
                    controller_interval_ms=3000,
                    s3_compression="lz4" if scenario.kind == "kafka" else "none",
                    use_local_s3=True,
                    start_brokers=scenario.requires_brokers,
                    broker_default_rf=scenario.rf,
                    enable_journal=self.journal_s3,
                    size_journal_from_disk=self.journal_s3,
                    broker_storage_class=2 if self.journal_s3 else 1,
                )
                started_cluster = True
                self.cluster.start_cluster(backend, profile)
                env["BENCH_STORAGE_CLASS"] = "journal_s3" if self.journal_s3 else "s3"
                sm_addr = self.cluster.inv.stream_managers()[0].sm_addr
                env.update({
                    "STREAM_MANAGER_ADDR": sm_addr,
                    "BENCH_RF": str(scenario.rf),
                    "BENCH_PAYLOAD_BYTES": str(scenario.payload_bytes),
                    "BENCH_DURATION_SECS": str(duration_secs),
                })
                if scenario.kind == "kafka":
                    env["KAFKA_BOOTSTRAP_SERVERS"] = ",".join(b.kafka_addr for b in brokers)
                    env["BENCH_TOPIC"] = f"bench-{spec.case_id.lower()}-{self.cluster.run_id}"
                cmd = shlex.quote(bench_bin)

            res = self.cluster.ssh.run(
                driver,
                cmd,
                env=env,
                secret_env=secret_env or None,
                timeout=max(180.0, duration_secs + 120.0),
                check=False,
            )

            en_telemetry = self.cluster.collect_all_en_telemetry() if started_cluster else []
            output = res.stdout + ("\n" + res.stderr if res.stderr else "")
            case_log_dir.mkdir(parents=True, exist_ok=True)
            driver_log_local.write_text(output, encoding="utf-8")

            if scenario.kind == "criterion":
                parsed = parse_criterion_output(output)
            elif scenario.kind == "kafka":
                parsed = parse_kafka_output(output)
            else:
                parsed = parse_pipeline_output(output)

            metrics = parsed["metrics"]
            inv = parsed["invariants"]
            if en_telemetry:
                metrics["peak_rss_gib"] = round(
                    max(float(t.get("rss_gib", 0.0)) for t in en_telemetry), 4
                )
                metrics["max_vma_count"] = max(
                    float(t.get("vma_count", 0.0)) for t in en_telemetry
                )
                metrics["s3_flushed_total"] = sum(
                    float(t.get("s3_flushes_ok", 0.0)) for t in en_telemetry
                )

            if started_cluster and self.journal_s3 and not self.cluster.ssh.dry_run:
                parsed["details"]["storage_class"] = "journal_s3"
                parsed["details"]["journal_sizes"] = profile.journal_sizes
                metrics["journal_bytes_written"] = sum(
                    t["journal_bytes_written_total"] for t in en_telemetry
                )
                # The two 4 KiB superblocks are not part of the usable ring.
                inv["journal_verified"] = (
                    len(profile.journal_sizes) == len(ens)
                    and {t["host"]: t["journal_capacity_bytes"] + 8192 for t in en_telemetry}
                    == profile.journal_sizes
                    and metrics["journal_bytes_written"] > 0
                )

            if self.cluster.ssh.dry_run:
                status = CaseStatus.SKIP if self.journal_s3 else CaseStatus.PASS
            else:
                ok = (res.returncode == 0 and bool(inv.get("summary_found"))
                      and inv.get("journal_verified", True))
                if scenario.kind == "kafka":
                    inv["kafka_valid"] = kafka_case_ok(parsed, env.get("BENCH_MODE", "both"))
                    ok = ok and inv["kafka_valid"]
                status = CaseStatus.PASS if ok else CaseStatus.FAIL

            return CaseResult(
                case_id=spec.case_id,
                suite=self.name,
                backend=backend,
                status=status,
                duration_s=time.monotonic() - t0,
                metrics=metrics,
                invariants=inv,
                details={
                    "kind": scenario.kind,
                    "rf": scenario.rf,
                    "payload_bytes": scenario.payload_bytes,
                    "telemetry": en_telemetry,
                    **parsed.get("details", {}),
                },
                log_path=str(driver_log_local),
            )
        except Exception as exc:
            return CaseResult(
                case_id=spec.case_id,
                suite=self.name,
                backend=backend,
                status=CaseStatus.ERROR,
                duration_s=time.monotonic() - t0,
                error=str(exc),
                log_path=str(driver_log_local) if driver_log_local.exists() else "",
            )
        finally:
            if started_cluster:
                self.cluster.stop_cluster(fetch_logs_dir=case_log_dir)
                if self.journal_s3 and profile.journal_sizes:
                    self.cluster.reset_journal_files()
