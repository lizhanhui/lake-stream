"""SLA Failover, RTO & RPO test suite (``docs/testing/sla.md``).

Orchestrates ``examples/failover_bench.rs`` across the 12-case matrix
(``A1``-``A8``, ``B1``-``B4``) on ``mysql`` and/or ``raft``, plus the 3-node
Raft leader-kill election case (``RAFT_ELECTION``).
"""

from __future__ import annotations

import logging
import re
import shlex
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..cluster import ClusterProfile
from ..inventory import HostSpec
from .base import CaseResult, CaseSpec, CaseStatus, SuiteRunner

LOG = logging.getLogger("test_harness.suites.sla")


@dataclass(frozen=True)
class SlaScenario:
    case_id: str
    description: str
    profile_name: str  # "A" (fast) or "B" (default)
    rf: int
    mode: str  # "active" | "idle" | "raft_election"
    signal: str  # "KILL" | "TERM"
    outage_secs: float
    fast_restart: bool = False
    prefer_en_index: int = 1
    heartbeat_interval_ms: int = 1000
    controller_interval_ms: int = 1000
    replication_timeout_ms: int = 500


SLA_SCENARIOS: tuple[SlaScenario, ...] = (
    # Profile A — Fast-Failover (1000ms HB, 1000ms controller, 500ms repl)
    SlaScenario("A1", "Fast RF=2 active SIGKILL (6s) -> restart", "A", 2, "active", "KILL", 6.0),
    SlaScenario("A2", "Fast RF=3 active SIGKILL (6s) -> restart", "A", 3, "active", "KILL", 6.0),
    SlaScenario(
        "A3",
        "Fast RF=2 active fast crash-restart (<50ms)",
        "A",
        2,
        "active",
        "KILL",
        0.02,
        fast_restart=True,
    ),
    SlaScenario(
        "A4",
        "Fast RF=3 active fast crash-restart (<50ms)",
        "A",
        3,
        "active",
        "KILL",
        0.02,
        fast_restart=True,
    ),
    SlaScenario("A5", "Fast RF=2 active graceful SIGTERM (5s) -> restart", "A", 2, "active", "TERM", 5.0),
    SlaScenario("A6", "Fast RF=3 active graceful SIGTERM (5s) -> restart", "A", 3, "active", "TERM", 5.0),
    SlaScenario("A7", "Fast RF=2 idle SIGKILL proactive failover", "A", 2, "idle", "KILL", 5.0),
    SlaScenario("A8", "Fast RF=3 idle SIGKILL proactive failover", "A", 3, "idle", "KILL", 5.0),
    # Profile B — Default Helm / Code Config (5000ms HB, 3000ms controller, 500ms repl)
    SlaScenario(
        "B1",
        "Default RF=2 active SIGKILL (14s) -> restart",
        "B",
        2,
        "active",
        "KILL",
        14.0,
        heartbeat_interval_ms=5000,
        controller_interval_ms=3000,
    ),
    SlaScenario(
        "B2",
        "Default RF=3 active SIGKILL (14s) -> restart",
        "B",
        3,
        "active",
        "KILL",
        14.0,
        heartbeat_interval_ms=5000,
        controller_interval_ms=3000,
    ),
    SlaScenario(
        "B3",
        "Default RF=2 idle SIGKILL proactive failover",
        "B",
        2,
        "idle",
        "KILL",
        10.0,
        prefer_en_index=0,
        heartbeat_interval_ms=5000,
        controller_interval_ms=3000,
    ),
    SlaScenario(
        "B4",
        "Default RF=3 idle SIGKILL proactive failover",
        "B",
        3,
        "idle",
        "KILL",
        10.0,
        prefer_en_index=0,
        heartbeat_interval_ms=5000,
        controller_interval_ms=3000,
    ),
    # 3-node Raft leader election & failover
    SlaScenario(
        "RAFT_ELECTION",
        "3-node Raft SM leader SIGKILL election + data-plane verification + rejoin",
        "A",
        3,
        "raft_election",
        "KILL",
        4.0,
    ),
)

_SCENARIO_MAP = {s.case_id: s for s in SLA_SCENARIOS}

_KV_RE = re.compile(r"([a-zA-Z0-9_]+)=([^\s]+)")


def _parse_kv_line(line: str) -> dict[str, str]:
    return dict(_KV_RE.findall(line))


def parse_failover_output(text: str) -> dict[str, Any]:
    """Parse ``examples/failover_bench.rs`` stdout into structured metrics and invariants."""
    streams: list[dict[str, Any]] = []
    idles: list[dict[str, Any]] = []
    verify: dict[str, int] = {}
    bench_pass = False

    for raw in text.splitlines():
        line = raw.strip()
        if line.startswith("STREAM_RESULT "):
            kv = _parse_kv_line(line)
            streams.append({
                "sid": int(kv.get("sid", 0)),
                "name": kv.get("name", ""),
                "role": kv.get("role", "UNKNOWN"),
                "init_pri": kv.get("init_pri", ""),
                "final_pri": kv.get("final_pri", ""),
                "epoch": kv.get("epoch", ""),
                "base_p50_ms": float(kv.get("base_p50_ms", 0.0)),
                "base_p99_ms": float(kv.get("base_p99_ms", 0.0)),
                "base_max_gap_ms": int(kv.get("base_max_gap_ms", 0)),
                "outage_write_rto_ms": int(kv.get("outage_write_rto_ms", 0)),
                "outage_write_errs": int(kv.get("outage_write_errs", 0)),
                "outage_ep_bumps": int(kv.get("outage_ep_bumps", 0)),
                "outage_read_rto_ms": int(kv.get("outage_read_rto_ms", 0)),
                "outage_read_errs": int(kv.get("outage_read_errs", 0)),
                "restart_write_gap_ms": int(kv.get("restart_write_gap_ms", 0)),
                "restart_write_errs": int(kv.get("restart_write_errs", 0)),
                "restart_ep_bumps": int(kv.get("restart_ep_bumps", 0)),
                "restart_read_gap_ms": int(kv.get("restart_read_gap_ms", 0)),
                "restart_read_errs": int(kv.get("restart_read_errs", 0)),
                "acked": int(kv.get("acked", 0)),
                "live_read_recs": int(kv.get("live_read_recs", 0)),
                "live_corrupt": int(kv.get("live_corrupt", 0)),
            })
        elif line.startswith("IDLE_RESULT "):
            kv = _parse_kv_line(line)
            idles.append({
                "sid": int(kv.get("sid", 0)),
                "name": kv.get("name", ""),
                "role": kv.get("role", "UNKNOWN"),
                "init_pri": kv.get("init_pri", ""),
                "final_pri": kv.get("final_pri", ""),
                "epoch": kv.get("epoch", ""),
                "proactive_failover_ms": int(kv.get("proactive_failover_ms", 0)),
                "post_write_ms": int(kv.get("post_write_ms", 0)),
            })
        elif line.startswith("VERIFY_SUMMARY "):
            kv = _parse_kv_line(line)
            verify = {
                "verified_acked": int(kv.get("verified_acked", 0)),
                "verified_unacked": int(kv.get("verified_unacked", 0)),
                "missing_acked": int(kv.get("missing_acked", 0)),
                "corrupted": int(kv.get("corrupted", 0)),
                "offset_gaps": int(kv.get("gaps", 0)),
                "sealed": int(kv.get("sealed", 0)),
                "flushed": int(kv.get("flushed", 0)),
            }
        elif "FAILOVER_BENCH_RESULT: PASS" in line:
            bench_pass = True

    metrics: dict[str, float] = {}
    invariants: dict[str, Any] = {
        "bench_pass": bench_pass,
        "missing_acked": verify.get("missing_acked", 0),
        "corrupted": verify.get("corrupted", 0),
        "offset_gaps": verify.get("offset_gaps", 0),
        "live_corrupt": sum(s["live_corrupt"] for s in streams),
        "outage_write_errs": sum(s["outage_write_errs"] for s in streams),
        "restart_write_errs": sum(s["restart_write_errs"] for s in streams),
        "verified_acked": verify.get("verified_acked", 0),
        "sealed": verify.get("sealed", 0),
        "flushed": verify.get("flushed", 0),
    }

    if streams:
        metrics["base_p50_ms"] = max(s["base_p50_ms"] for s in streams)
        metrics["base_p99_ms"] = max(s["base_p99_ms"] for s in streams)
        metrics["outage_write_rto_ms"] = float(max(s["outage_write_rto_ms"] for s in streams))
        metrics["outage_read_rto_ms"] = float(max(s["outage_read_rto_ms"] for s in streams))
        metrics["restart_write_gap_ms"] = float(max(s["restart_write_gap_ms"] for s in streams))
        for role in ("PRIMARY", "SECONDARY", "UNAFFECTED"):
            role_streams = [s for s in streams if s["role"] == role]
            if role_streams:
                prefix = role.lower()
                metrics[f"{prefix}_write_rto_ms"] = float(
                    max(s["outage_write_rto_ms"] for s in role_streams)
                )
                metrics[f"{prefix}_read_rto_ms"] = float(
                    max(s["outage_read_rto_ms"] for s in role_streams)
                )
                metrics[f"{prefix}_restart_gap_ms"] = float(
                    max(s["restart_write_gap_ms"] for s in role_streams)
                )

    if idles:
        metrics["proactive_failover_ms"] = float(max(i["proactive_failover_ms"] for i in idles))
        metrics["post_write_ms"] = float(max(i["post_write_ms"] for i in idles))
        for role in ("PRIMARY", "SECONDARY", "UNAFFECTED"):
            role_idles = [i for i in idles if i["role"] == role]
            if role_idles:
                metrics[f"{role.lower()}_proactive_failover_ms"] = float(
                    max(i["proactive_failover_ms"] for i in role_idles)
                )

    if verify:
        metrics["verified_acked"] = float(verify["verified_acked"])
        metrics["sealed_extents"] = float(verify["sealed"])
        metrics["flushed_extents"] = float(verify["flushed"])

    return {
        "streams": streams,
        "idles": idles,
        "verify": verify,
        "metrics": metrics,
        "invariants": invariants,
        "bench_pass": bench_pass,
    }


def _select_victim_host(
    topo_text: str, extent_nodes: list[HostSpec], prefer_index: int
) -> HostSpec:
    """Choose a victim ExtentNode that is a Primary in the stream topology if possible."""
    primaries: set[str] = set()
    for line in topo_text.splitlines():
        parts = line.split()
        if len(parts) >= 4:
            primaries.add(parts[3])

    if 0 <= prefer_index < len(extent_nodes):
        preferred = extent_nodes[prefer_index]
        if not primaries or preferred.en_addr in primaries:
            return preferred

    for en in extent_nodes:
        if en.en_addr in primaries:
            return en
    return extent_nodes[min(prefer_index, len(extent_nodes) - 1)]


class SlaSuite(SuiteRunner):
    """Runs the SLA failover matrix and Raft election check."""

    name = "sla"

    @classmethod
    def list_cases(cls) -> list[CaseSpec]:
        return [
            CaseSpec(
                case_id=s.case_id,
                suite=cls.name,
                description=s.description,
                tags=(f"profile-{s.profile_name.lower()}", f"rf{s.rf}", s.mode),
            )
            for s in SLA_SCENARIOS
        ]

    @classmethod
    def required_examples(cls) -> tuple[str, ...]:
        return ("failover_bench",)

    def _run_raft_election(self, spec: CaseSpec, backend: str) -> CaseResult:
        t0 = time.monotonic()
        sms = self.cluster.inv.stream_managers()
        if backend != "raft":
            return CaseResult(
                case_id=spec.case_id,
                suite=self.name,
                backend=backend,
                status=CaseStatus.SKIP,
                duration_s=0.0,
                details={"reason": "RAFT_ELECTION applies only to metadata_backend='raft'"},
            )
        if len(sms) < 3:
            return CaseResult(
                case_id=spec.case_id,
                suite=self.name,
                backend=backend,
                status=CaseStatus.SKIP,
                duration_s=0.0,
                details={"reason": f"requires >= 3 stream_manager hosts (found {len(sms)})"},
            )

        profile = ClusterProfile(
            case_tag="sla_raft_election",
            heartbeat_interval_ms=1000,
            controller_interval_ms=1000,
        )
        case_log_dir = self.artifacts_dir / "logs" / f"sla-{backend}-{spec.case_id}"
        try:
            self.cluster.start_cluster(backend, profile)
            old_leader, term1 = self.cluster.find_raft_leader(timeout_secs=20.0)
            followers = [h for h in sms if h.name != old_leader.name]
            query_follower = followers[0]

            t_kill = time.monotonic()
            self.cluster.kill_stream_manager(old_leader, sig="KILL", wait_exit_secs=5.0)

            new_leader, term2 = self.cluster.find_raft_leader(timeout_secs=20.0)
            election_ms = (time.monotonic() - t_kill) * 1000.0
            self.cluster.wait_extent_nodes_alive(backend, timeout_secs=20.0)

            # Exercise data plane through a remaining follower after election.
            driver = self.cluster.inv.driver()
            bench_bin = self.cluster.bin_path(driver, "failover_bench")
            run_dir = f"{driver.work_dir}/runs/{spec.case_id}"
            phase_file = f"{run_dir}/phase.txt"
            self.cluster.ssh.run(driver, f"mkdir -p {shlex.quote(run_dir)}", check=True)
            res = self.cluster.ssh.run(
                driver,
                shlex.quote(bench_bin),
                env={
                    "STREAM_MANAGER_ADDR": query_follower.sm_addr,
                    "FAILOVER_PREFIX": f"raft-elec-{self.cluster.run_id}",
                    "FAILOVER_RF": str(min(3, len(self.cluster.inv.extent_nodes()))),
                    "FAILOVER_STREAMS": "2",
                    "FAILOVER_MODE": "active",
                    "FAILOVER_DURATION_SECS": str(self.scaled_secs(5, minimum=3)),
                    "FAILOVER_POST_SETTLE_SECS": "2",
                    "FAILOVER_PHASE_FILE": phase_file,
                },
                timeout=120.0,
                check=False,
            )

            # Restart old leader and confirm it rejoins without breaking cluster health.
            self.cluster.restart_stream_manager(old_leader)
            self.cluster.wait_http_ok(old_leader, old_leader.sm_health_port, "/healthz")
            self.cluster.wait_extent_nodes_alive(backend, timeout_secs=20.0)

            parsed = parse_failover_output(res.stdout)
            if self.cluster.ssh.dry_run:
                status = CaseStatus.PASS
                parsed["invariants"]["bench_pass"] = True
            else:
                ok = (
                    res.returncode == 0
                    and parsed["bench_pass"]
                    and new_leader.name != old_leader.name
                    and term2 > term1
                    and parsed["invariants"]["missing_acked"] == 0
                    and parsed["invariants"]["corrupted"] == 0
                    and parsed["invariants"]["offset_gaps"] == 0
                )
                status = CaseStatus.PASS if ok else CaseStatus.FAIL

            metrics = {
                "election_ms": round(election_ms, 1),
                "old_term": float(term1),
                "new_term": float(term2),
                **parsed["metrics"],
            }
            return CaseResult(
                case_id=spec.case_id,
                suite=self.name,
                backend=backend,
                status=status,
                duration_s=time.monotonic() - t0,
                metrics=metrics,
                invariants=parsed["invariants"],
                details={
                    "old_leader": old_leader.name,
                    "new_leader": new_leader.name,
                    "term_transition": f"{term1}->{term2}",
                },
            )
        except Exception as exc:
            return CaseResult(
                case_id=spec.case_id,
                suite=self.name,
                backend=backend,
                status=CaseStatus.ERROR,
                duration_s=time.monotonic() - t0,
                error=str(exc),
            )
        finally:
            self.cluster.stop_cluster(fetch_logs_dir=case_log_dir)

    def run_case(self, spec: CaseSpec, backend: str) -> CaseResult:
        scenario = _SCENARIO_MAP[spec.case_id]
        if scenario.mode == "raft_election":
            return self._run_raft_election(spec, backend)

        t0 = time.monotonic()
        ens = self.cluster.inv.extent_nodes()
        if len(ens) < scenario.rf:
            return CaseResult(
                case_id=spec.case_id,
                suite=self.name,
                backend=backend,
                status=CaseStatus.SKIP,
                duration_s=0.0,
                details={
                    "reason": f"requires >= {scenario.rf} extent_nodes (found {len(ens)})"
                },
            )

        profile = ClusterProfile(
            case_tag=f"sla_{backend}_{spec.case_id}",
            heartbeat_interval_ms=scenario.heartbeat_interval_ms,
            controller_interval_ms=scenario.controller_interval_ms,
            replication_timeout_ms=scenario.replication_timeout_ms,
        )
        case_log_dir = self.artifacts_dir / "logs" / f"sla-{backend}-{spec.case_id}"
        driver_log_local = case_log_dir / "failover_bench.log"

        try:
            self.cluster.start_cluster(backend, profile)

            driver = self.cluster.inv.driver()
            run_dir = f"{driver.work_dir}/runs/sla-{backend}-{spec.case_id}"
            topo_file = f"{run_dir}/topo.txt"
            ready_file = f"{run_dir}/ready.txt"
            phase_file = f"{run_dir}/phase.txt"
            bench_log = f"{run_dir}/failover_bench.log"
            bench_pid = f"{run_dir}/failover_bench.pid"
            self.cluster.ssh.run(
                driver,
                f"rm -rf {shlex.quote(run_dir)} && mkdir -p {shlex.quote(run_dir)}",
                check=True,
            )

            sm_addr = self.cluster.inv.stream_managers()[0].sm_addr
            outage_secs = (
                scenario.outage_secs
                if scenario.fast_restart
                else max(1.0, scenario.outage_secs * self.duration_scale)
            )
            post_restart_secs = self.scaled_secs(4, minimum=2)
            fallback_secs = int(outage_secs + post_restart_secs + 45)

            bench_env = {
                "STREAM_MANAGER_ADDR": sm_addr,
                "FAILOVER_PREFIX": f"sla-{backend}-{spec.case_id.lower()}-{self.cluster.run_id}",
                "FAILOVER_RF": str(scenario.rf),
                "FAILOVER_STREAMS": "6",
                "FAILOVER_MODE": scenario.mode,
                "FAILOVER_TOPO_FILE": topo_file,
                "FAILOVER_READY_FILE": ready_file,
                "FAILOVER_PHASE_FILE": phase_file,
                "FAILOVER_DURATION_SECS": str(fallback_secs),
                "FAILOVER_POST_SETTLE_SECS": "3",
            }
            self.cluster.ssh.start_background(
                driver,
                f"failover-bench-{spec.case_id}",
                shlex.quote(self.cluster.bin_path(driver, "failover_bench")),
                log_path=bench_log,
                pid_path=bench_pid,
                env=bench_env,
            )

            # Wait for FAILOVER_READY_FILE.
            if not self.cluster.ssh.dry_run:
                ready_deadline = time.monotonic() + 60.0
                while time.monotonic() < ready_deadline:
                    if self.cluster.ssh.remote_file_exists(driver, ready_file):
                        break
                    time.sleep(0.2)
                else:
                    raise RuntimeError(f"timed out waiting for {ready_file}")

            topo_text = (
                ""
                if self.cluster.ssh.dry_run
                else self.cluster.ssh.read_remote_file(driver, topo_file)
            )
            victim = _select_victim_host(topo_text, ens, scenario.prefer_en_index)

            # Baseline warmup before outage.
            if not self.cluster.ssh.dry_run:
                time.sleep(2.0 if scenario.mode == "active" else 0.5)

            # Write OUTAGE_START marker and inject fault on victim host.
            outage_ms = int(time.time() * 1000)
            self.cluster.ssh.run(
                driver,
                f"printf '%s OUTAGE_START %s\\n' {outage_ms} {shlex.quote(victim.en_addr)} >> {shlex.quote(phase_file)}",
                check=True,
            )
            self.cluster.kill_extent_node(
                victim,
                sig=scenario.signal,
                wait_exit_secs=10.0 if scenario.signal == "TERM" else 2.0,
            )

            if scenario.mode == "active":
                if not self.cluster.ssh.dry_run:
                    time.sleep(outage_secs)
                restart_ms = int(time.time() * 1000)
                self.cluster.ssh.run(
                    driver,
                    f"printf '%s RESTART_START\\n' {restart_ms} >> {shlex.quote(phase_file)}",
                    check=True,
                )
                self.cluster.restart_extent_node(victim)
                if not self.cluster.ssh.dry_run:
                    time.sleep(post_restart_secs)
                stop_ms = int(time.time() * 1000)
                self.cluster.ssh.run(
                    driver,
                    f"printf '%s STOP\\n' {stop_ms} >> {shlex.quote(phase_file)}",
                    check=True,
                )

            # Wait for failover_bench process to exit and read its full output.
            if not self.cluster.ssh.dry_run:
                wait_deadline = time.monotonic() + fallback_secs + 60.0
                while time.monotonic() < wait_deadline:
                    if not self.cluster.ssh.is_pid_alive(driver, bench_pid):
                        break
                    time.sleep(0.3)
                else:
                    self.cluster.ssh.signal_pid(driver, bench_pid, "KILL")
                    raise RuntimeError("failover_bench timed out waiting for verification")

            output = (
                "FAILOVER_BENCH_RESULT: PASS\n"
                if self.cluster.ssh.dry_run
                else self.cluster.ssh.read_remote_file(driver, bench_log)
            )
            case_log_dir.mkdir(parents=True, exist_ok=True)
            driver_log_local.write_text(output, encoding="utf-8")

            parsed = parse_failover_output(output)
            inv = parsed["invariants"]
            if self.cluster.ssh.dry_run:
                status = CaseStatus.PASS
            else:
                ok = (
                    parsed["bench_pass"]
                    and inv["missing_acked"] == 0
                    and inv["corrupted"] == 0
                    and inv["offset_gaps"] == 0
                    and inv["live_corrupt"] == 0
                    and (scenario.mode != "active" or inv["outage_write_errs"] == 0)
                )
                status = CaseStatus.PASS if ok else CaseStatus.FAIL

            return CaseResult(
                case_id=spec.case_id,
                suite=self.name,
                backend=backend,
                status=status,
                duration_s=time.monotonic() - t0,
                metrics=parsed["metrics"],
                invariants=inv,
                details={
                    "rf": scenario.rf,
                    "mode": scenario.mode,
                    "signal": scenario.signal,
                    "victim": victim.name,
                    "victim_addr": victim.en_addr,
                    "streams": parsed["streams"],
                    "idles": parsed["idles"],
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
