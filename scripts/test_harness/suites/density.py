"""Stream Density & Capacity Evaluation suite (``docs/testing/stream-density.md``).

Orchestrates ``examples/stream_density_bench.rs`` across uniform (``EXP1``-``EXP6``)
and 3-tier skewed (``S1``-``S5``) multi-tenant profiles with optional ``taskset``
CPU pinning and ``max_memory_bytes`` hard ``ArenaBudget`` verification.
"""

from __future__ import annotations

import logging
import re
import shlex
import time
from dataclasses import dataclass
from typing import Any

from ..cluster import ClusterProfile
from .base import CaseResult, CaseSpec, CaseStatus, SuiteRunner

LOG = logging.getLogger("test_harness.suites.density")


@dataclass(frozen=True)
class DensityScenario:
    case_id: str
    description: str
    rf: int
    streams: int
    min_extent_kb: int
    max_extent_mb: int
    cache_extents: int = 2
    scale_factor: int = 2
    extent_pool: bool = False
    duration_secs: int = 15
    create_workers: int = 32
    conns_per_node: int = 8
    in_flight_per_conn: int = 32
    skew: bool = False
    hot_pct: int = 10
    warm_pct: int = 40
    hot_traffic_pct: int = 85
    warm_traffic_pct: int = 14
    flush_interval_secs: int = 60
    s3_flush_concurrency: int = 4


DENSITY_SCENARIOS: tuple[DensityScenario, ...] = (
    # Uniform profiles (Exp1 - Exp6)
    DensityScenario("EXP1", "All-Hot 180 RF=2 (4/32 MiB, pool=true)", 2, 180, 4096, 32, extent_pool=True),
    DensityScenario("EXP2", "Warm 600 RF=3 (8/64 MiB, pool=false)", 3, 600, 8192, 64),
    DensityScenario("EXP3", "High-Density 10,000 RF=3 (1/16 MiB)", 3, 10_000, 1024, 16),
    DensityScenario("EXP4", "High-Density 15,000 RF=2 (1/16 MiB)", 2, 15_000, 1024, 16),
    DensityScenario("EXP5", "Ultra-High-Density 25,000 RF=3 (256 KiB/16 MiB)", 3, 25_000, 256, 16),
    DensityScenario("EXP6", "Ultra-High-Density Ceiling 40,000 RF=3 (256 KiB/16 MiB)", 3, 40_000, 256, 16),
    # 3-Tier Skewed Multi-Tenant profiles (S1 - S5)
    DensityScenario(
        "S1",
        "Skewed 1,000 RF=3 (1/16 MiB, 4x)",
        3,
        1_000,
        1024,
        16,
        scale_factor=4,
        duration_secs=30,
        skew=True,
        flush_interval_secs=300,
        s3_flush_concurrency=16,
    ),
    DensityScenario(
        "S2",
        "Skewed 5,000 RF=3 (256 KiB/16 MiB, 4x)",
        3,
        5_000,
        256,
        16,
        scale_factor=4,
        duration_secs=30,
        skew=True,
        flush_interval_secs=300,
        s3_flush_concurrency=16,
    ),
    DensityScenario(
        "S3",
        "Skewed 10,000 RF=2 (256 KiB/16 MiB, 4x)",
        2,
        10_000,
        256,
        16,
        scale_factor=4,
        duration_secs=30,
        skew=True,
        flush_interval_secs=300,
        s3_flush_concurrency=16,
    ),
    DensityScenario(
        "S4",
        "Skewed 10,000 RF=2 (256 KiB/4 MiB, 4x — zero bp)",
        2,
        10_000,
        256,
        4,
        scale_factor=4,
        duration_secs=30,
        skew=True,
        flush_interval_secs=300,
        s3_flush_concurrency=16,
    ),
    DensityScenario(
        "S5",
        "Skewed 10,000 RF=3 (256 KiB/4 MiB, 4x)",
        3,
        10_000,
        256,
        4,
        scale_factor=4,
        duration_secs=30,
        skew=True,
        flush_interval_secs=300,
        s3_flush_concurrency=16,
    ),
)

_SCENARIO_MAP = {s.case_id: s for s in DENSITY_SCENARIOS}

_CREATE_RE = re.compile(
    r"CREATE_DONE\s+elapsed=([0-9.]+)s\s+created=(\d+)/(\d+)\s+failed=(\d+)"
)
_INTERVAL_RE = re.compile(
    r"^\s*(\d+)s\s+([0-9.]+)\s+([0-9.]+)\s+(\d+)\s+(\d+)\s+([0-9.]+)\s+([0-9.]+)\s+([0-9.]+)\s*$"
)
_SUMMARY_RE = re.compile(
    r"DENSITY_SUMMARY\s+streams_created=(\d+)/(\d+)\s+avg_ops=([0-9.]+)\s+"
    r"avg_mb=([0-9.]+)\s+total_appends=(\d+)(?:\s+\(hot=(\d+)\s+warm=(\d+)\s+idle=(\d+)\))?"
    r"\s+errors=(\d+)\s+bp_sealed=(\d+)"
)


def parse_density_output(text: str) -> dict[str, Any]:
    """Parse ``examples/stream_density_bench.rs`` stdout into structured metrics."""
    metrics: dict[str, float] = {}
    invariants: dict[str, Any] = {
        "streams_created": 0,
        "streams_requested": 0,
        "create_failed": 0,
        "summary_found": False,
    }
    intervals: list[dict[str, float]] = []

    for raw in text.splitlines():
        line = raw.strip()
        m_create = _CREATE_RE.search(line)
        if m_create:
            metrics["create_elapsed_s"] = float(m_create.group(1))
            invariants["streams_created"] = int(m_create.group(2))
            invariants["streams_requested"] = int(m_create.group(3))
            invariants["create_failed"] = int(m_create.group(4))
            continue

        m_int = _INTERVAL_RE.match(raw)
        if m_int:
            intervals.append({
                "sec": float(m_int.group(1)),
                "ops_s": float(m_int.group(2)),
                "mb_s": float(m_int.group(3)),
                "errors": float(m_int.group(4)),
                "bp_sealed": float(m_int.group(5)),
                "avg_ms": float(m_int.group(6)),
                "p99_ms": float(m_int.group(7)),
                "p999_ms": float(m_int.group(8)),
            })
            continue

        m_sum = _SUMMARY_RE.search(line)
        if m_sum:
            invariants["summary_found"] = True
            invariants["streams_created"] = int(m_sum.group(1))
            invariants["streams_requested"] = int(m_sum.group(2))
            metrics["ops_s"] = float(m_sum.group(3))
            metrics["mb_s"] = float(m_sum.group(4))
            metrics["total_appends"] = float(m_sum.group(5))
            if m_sum.group(6) is not None:
                metrics["hot_appends"] = float(m_sum.group(6))
                metrics["warm_appends"] = float(m_sum.group(7))
                metrics["idle_appends"] = float(m_sum.group(8))
            metrics["errors"] = float(m_sum.group(9))
            metrics["bp_sealed"] = float(m_sum.group(10))

    if intervals:
        metrics["avg_ms"] = round(sum(r["avg_ms"] for r in intervals) / len(intervals), 3)
        metrics["p99_ms"] = max(r["p99_ms"] for r in intervals)
        metrics["p999_ms"] = max(r["p999_ms"] for r in intervals)

    return {
        "metrics": metrics,
        "invariants": invariants,
        "intervals": intervals,
    }


class DensitySuite(SuiteRunner):
    """Runs the uniform and skewed stream-density capacity experiments."""

    name = "density"

    @classmethod
    def list_cases(cls) -> list[CaseSpec]:
        return [
            CaseSpec(
                case_id=s.case_id,
                suite=cls.name,
                description=s.description,
                tags=("skewed" if s.skew else "uniform", f"rf{s.rf}"),
            )
            for s in DENSITY_SCENARIOS
        ]

    @classmethod
    def required_examples(cls) -> tuple[str, ...]:
        return ("stream_density_bench",)

    def run_case(self, spec: CaseSpec, backend: str) -> CaseResult:
        scenario = _SCENARIO_MAP[spec.case_id]
        t0 = time.monotonic()
        ens = self.cluster.inv.extent_nodes()
        if len(ens) < scenario.rf:
            return CaseResult(
                case_id=spec.case_id,
                suite=self.name,
                backend=backend,
                status=CaseStatus.SKIP,
                duration_s=0.0,
                details={"reason": f"requires >= {scenario.rf} extent_nodes (found {len(ens)})"},
            )

        profile = ClusterProfile(
            case_tag=f"density_{backend}_{spec.case_id}",
            heartbeat_interval_ms=3000,
            controller_interval_ms=3000,
            flush_interval_secs=scenario.flush_interval_secs,
            flushed_cache_ttl_secs=60,
            s3_compression="none",
            s3_flush_concurrency=scenario.s3_flush_concurrency,
            downstream_conns_per_peer=4,
            use_local_s3=True,
            apply_cpu_pin=True,
        )
        case_log_dir = self.artifacts_dir / "logs" / f"density-{backend}-{spec.case_id}"
        driver_log_local = case_log_dir / "stream_density_bench.log"

        try:
            self.cluster.start_cluster(backend, profile)
            driver = self.cluster.inv.driver()
            sm_addr = self.cluster.inv.stream_managers()[0].sm_addr
            duration_secs = self.scaled_secs(scenario.duration_secs, minimum=5)

            env = {
                "STREAM_MANAGER_ADDR": sm_addr,
                "DENSITY_PREFIX": f"dens-{backend}-{spec.case_id.lower()}-{self.cluster.run_id}",
                "DENSITY_STREAMS": str(scenario.streams),
                "DENSITY_RF": str(scenario.rf),
                "DENSITY_MIN_EXTENT_KB": str(scenario.min_extent_kb),
                "DENSITY_MAX_EXTENT_MB": str(scenario.max_extent_mb),
                "DENSITY_CACHE_EXTENTS": str(scenario.cache_extents),
                "DENSITY_SCALE_FACTOR": str(scenario.scale_factor),
                "DENSITY_EXTENT_POOL": "1" if scenario.extent_pool else "0",
                "DENSITY_CREATE_WORKERS": str(scenario.create_workers),
                "DENSITY_CONNS_PER_NODE": str(scenario.conns_per_node),
                "DENSITY_IN_FLIGHT_PER_CONN": str(scenario.in_flight_per_conn),
                "DENSITY_DURATION_SECS": str(duration_secs),
                "DENSITY_SKEW": "1" if scenario.skew else "0",
                "DENSITY_HOT_PCT": str(scenario.hot_pct),
                "DENSITY_WARM_PCT": str(scenario.warm_pct),
                "DENSITY_HOT_TRAFFIC_PCT": str(scenario.hot_traffic_pct),
                "DENSITY_WARM_TRAFFIC_PCT": str(scenario.warm_traffic_pct),
            }

            # Allow generous timeout for large stream creation counts (up to 40k streams).
            timeout_secs = max(180.0, duration_secs + (scenario.streams / 40.0) + 120.0)
            res = self.cluster.ssh.run(
                driver,
                shlex.quote(self.cluster.bin_path(driver, "stream_density_bench")),
                env=env,
                timeout=timeout_secs,
                check=False,
            )

            en_telemetry = self.cluster.collect_all_en_telemetry()
            output = res.stdout + ("\n" + res.stderr if res.stderr else "")
            case_log_dir.mkdir(parents=True, exist_ok=True)
            driver_log_local.write_text(output, encoding="utf-8")

            parsed = parse_density_output(output)
            metrics = parsed["metrics"]
            inv = parsed["invariants"]

            # Compute peak RSS, max VMA count, arena footprint, and check ArenaBudget overshoot.
            overshoot_bytes = 0.0
            if en_telemetry:
                metrics["peak_rss_gib"] = round(
                    max(float(t.get("rss_gib", 0.0)) for t in en_telemetry), 4
                )
                metrics["max_vma_count"] = max(
                    float(t.get("vma_count", 0.0)) for t in en_telemetry
                )
                metrics["peak_arena_gib"] = round(
                    max(float(t.get("arena_allocated_gib", 0.0)) for t in en_telemetry), 4
                )
                metrics["s3_flushed_total"] = sum(
                    float(t.get("s3_flushes_ok", 0.0)) for t in en_telemetry
                )
                for en_host, snap in zip(ens, en_telemetry):
                    if en_host.max_memory_bytes > 0:
                        allocated = float(snap.get("arena_active_bytes", 0.0)) + float(
                            snap.get("arena_pool_bytes", 0.0)
                        )
                        if allocated > en_host.max_memory_bytes:
                            overshoot_bytes = max(
                                overshoot_bytes, allocated - en_host.max_memory_bytes
                            )
            inv["arena_overshoot_bytes"] = overshoot_bytes

            if self.cluster.ssh.dry_run:
                status = CaseStatus.PASS
            else:
                ok = (
                    res.returncode == 0
                    and inv["summary_found"]
                    and inv["streams_created"] > 0
                    and overshoot_bytes == 0.0
                )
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
                    "rf": scenario.rf,
                    "streams": scenario.streams,
                    "skew": scenario.skew,
                    "telemetry": en_telemetry,
                    "intervals": parsed["intervals"],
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
            self.cluster.stop_cluster(fetch_logs_dir=case_log_dir)
