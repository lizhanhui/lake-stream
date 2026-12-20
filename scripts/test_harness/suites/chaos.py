"""Chaos Engineering & Fault-Injection suite (``docs/testing/chaos-testing.md``).

Orchestrates ``examples/chaos_verify.rs`` + ChaosBlade (``blade``) across all
20 scenarios (``D1``-``D5``, ``P1``-``P3``, ``F1``-``F3``, ``C1``-``C3``,
``K1``-``K3``, ``S1``, ``M1``, ``R1``) with strict safety guardrails:
1. Never target any configured SSH port (or port 22).
2. Always enforce a bounded ``--timeout`` on every ``blade create`` command.
3. Track every ChaosBlade UID and destroy all active UIDs + ``SIGCONT`` frozen
   processes in ``finally`` blocks and emergency signal/atexit traps.
4. Restrict ``disk fill`` (``K2``) strictly to a dedicated isolated loop mount
   with a positive ``--reserve``.
"""

from __future__ import annotations

import json
import logging
import re
import shlex
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence

from ..cluster import ClusterManager, ClusterProfile
from ..inventory import HostSpec
from .base import CaseResult, CaseSpec, CaseStatus, SuiteRunner

LOG = logging.getLogger("test_harness.suites.chaos")

MAX_BLADE_TIMEOUT_SECS = 300
FORBIDDEN_DISK_FILL_PATHS = frozenset({
    "/",
    "/boot",
    "/etc",
    "/usr",
    "/var",
    "/home",
    "/root",
    "/tmp",
    "/data",
})


class ChaosBladeSafetyError(ValueError):
    """Raised when a ChaosBlade command violates safety guardrails."""


def _extract_flag_value(args: Sequence[str], flag: str) -> str | None:
    for idx, tok in enumerate(args):
        if tok == flag and idx + 1 < len(args):
            return args[idx + 1]
        if tok.startswith(flag + "="):
            return tok.split("=", 1)[1]
    return None


def _parse_port_spec(raw: str) -> set[int]:
    ports: set[int] = set()
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            lo_s, hi_s = part.split("-", 1)
            lo, hi = int(lo_s), int(hi_s)
            if hi - lo > 1024:
                raise ChaosBladeSafetyError(
                    f"port range '{part}' is too wide and risks impacting SSH"
                )
            ports.update(range(lo, hi + 1))
        else:
            ports.add(int(part))
    return ports


def validate_blade_create_args(
    args: Sequence[str], forbidden_ports: set[int]
) -> None:
    """Validate safety invariants on a ``blade create <args...>`` invocation."""
    if not args:
        raise ChaosBladeSafetyError("empty ChaosBlade create arguments")

    timeout_raw = _extract_flag_value(args, "--timeout")
    if timeout_raw is None:
        raise ChaosBladeSafetyError(
            f"ChaosBlade command missing mandatory --timeout flag: {' '.join(args)}"
        )
    try:
        timeout_val = int(timeout_raw)
    except ValueError as exc:
        raise ChaosBladeSafetyError(
            f"invalid --timeout value '{timeout_raw}': must be positive integer"
        ) from exc
    if not (1 <= timeout_val <= MAX_BLADE_TIMEOUT_SECS):
        raise ChaosBladeSafetyError(
            f"--timeout {timeout_val}s out of safe bounds 1..{MAX_BLADE_TIMEOUT_SECS}s"
        )

    # Network fault port safety: must scope to explicit non-SSH ports.
    if args[0] == "network":
        port_flags = ("--local-port", "--remote-port", "--destination-port")
        found_ports: set[int] = set()
        for pf in port_flags:
            val = _extract_flag_value(args, pf)
            if val is not None:
                found_ports.update(_parse_port_spec(val))
        if not found_ports:
            raise ChaosBladeSafetyError(
                f"network fault must explicitly scope ports (never blanket NIC): {' '.join(args)}"
            )
        overlap = found_ports & forbidden_ports
        if overlap:
            raise ChaosBladeSafetyError(
                f"network fault targets forbidden SSH port(s) {sorted(overlap)}: {' '.join(args)}"
            )

    # Disk fill safety: isolated mount path + positive --reserve required.
    if len(args) >= 2 and args[0] == "disk" and args[1] == "fill":
        path_val = _extract_flag_value(args, "--path")
        if not path_val:
            raise ChaosBladeSafetyError("disk fill requires explicit isolated --path")
        norm_path = "/" + path_val.strip("/") if path_val.startswith("/") else path_val
        if norm_path in FORBIDDEN_DISK_FILL_PATHS or len(norm_path.strip("/").split("/")) < 2:
            raise ChaosBladeSafetyError(
                f"disk fill path '{path_val}' is not an isolated loop subdirectory"
            )
        reserve_raw = _extract_flag_value(args, "--reserve")
        if reserve_raw is None:
            raise ChaosBladeSafetyError("disk fill requires positive --reserve")
        try:
            reserve_val = int(reserve_raw)
        except ValueError as exc:
            raise ChaosBladeSafetyError(f"invalid --reserve '{reserve_raw}'") from exc
        if reserve_val <= 0:
            raise ChaosBladeSafetyError(f"disk fill --reserve must be > 0, got {reserve_val}")


def validate_k2_mount(path: str, size_mb: int, mount: str) -> int:
    """Require an exact, bounded mount, not a directory on a shared disk."""
    fields = mount.split()
    if len(fields) != 5 or fields[0] != path:
        raise ChaosBladeSafetyError('K2 requires an exact mount point')
    _, source, fs_type, size, available = fields
    loop = re.fullmatch(r'/dev/loop[0-9]+', source)
    if not loop and (fs_type, source) != ('tmpfs', 'lake-stream-k2'):
        raise ChaosBladeSafetyError('K2 requires a loop device or dedicated lake-stream-k2 tmpfs')
    if not size.isdecimal() or not available.isdecimal() or not (
        0 <= int(available) <= int(size) <= size_mb * 1024**2 and int(size) > 0
    ):
        raise ChaosBladeSafetyError('K2 mount has invalid or excessive capacity')
    return int(available)


def parse_blade_uid(stdout: str) -> str:
    """Extract the ChaosBlade experiment UID from JSON or plain output."""
    text = stdout.strip()
    if not text:
        return ""
    try:
        obj = json.loads(text)
        if isinstance(obj, dict):
            res = obj.get("result")
            if isinstance(res, str):
                return res
    except json.JSONDecodeError:
        pass
    m = re.search(r'"result"\s*:\s*"([a-fA-F0-9]+)"', text)
    if m:
        return m.group(1)
    return ""


class ChaosBladeController:
    """Safe wrapper around remote ``blade create`` / ``blade destroy`` with UID tracking."""

    def __init__(self, cluster: ClusterManager) -> None:
        self.cluster = cluster
        self.active_uids: list[tuple[HostSpec, str]] = []
        self.forbidden_ports = cluster.inv.all_ssh_ports()
        self.cluster.register_cleanup(self.destroy_all)

    def create(self, host: HostSpec, args: Sequence[str]) -> str:
        validate_blade_create_args(args, self.forbidden_ports)
        cmd = " ".join([shlex.quote(host.blade_bin), "create", *(shlex.quote(a) for a in args)])
        res = self.cluster.ssh.run(host, cmd, check=True, timeout=30.0)
        uid = "dryrun-uid" if self.cluster.ssh.dry_run else parse_blade_uid(res.stdout)
        if uid:
            self.active_uids.append((host, uid))
        return uid

    def destroy(self, host: HostSpec, uid: str) -> None:
        if not uid:
            return
        cmd = f"{shlex.quote(host.blade_bin)} destroy {shlex.quote(uid)}"
        self.cluster.ssh.run(host, cmd, check=False, timeout=20.0)
        self.active_uids = [(h, u) for h, u in self.active_uids if not (h.name == host.name and u == uid)]

    def destroy_all(self) -> None:
        for host, uid in reversed(list(self.active_uids)):
            try:
                self.cluster.ssh.run(
                    host,
                    f"{shlex.quote(host.blade_bin)} destroy {shlex.quote(uid)}",
                    check=False,
                    timeout=15.0,
                )
            except Exception as exc:  # pragma: no cover - best-effort cleanup
                LOG.warning("blade destroy %s on %s failed: %s", uid, host.name, exc)
        self.active_uids.clear()
        # Ensure no extent-node or stream-manager process remains SIGSTOP-frozen.
        for host in self.cluster.inv.hosts:
            try:
                self.cluster.ssh.run(
                    host,
                    "pkill -CONT -x extent-node 2>/dev/null || true; "
                    "pkill -CONT -x stream-manager 2>/dev/null || true",
                    check=False,
                    timeout=10.0,
                )
            except Exception:
                pass


@dataclass(frozen=True)
class ChaosScenario:
    case_id: str
    phase: str
    description: str
    duration_secs: int = 28
    fault_start_secs: int = 5
    fault_duration_secs: int = 10
    cycles: int = 1
    cycle_off_secs: int = 0
    rf: int = 3
    senders: int = 2
    pipeline: int = 8
    live_reader: bool = False
    requires_mysql: bool = False
    requires_k2_loop: bool = False


CHAOS_SCENARIOS: tuple[ChaosScenario, ...] = (
    # Phase 1 — Tier 1: Infrastructure Performance Degradation
    ChaosScenario("D1", "tier1", "Slow Secondary Link (200ms +/- 50ms)", 30, 5, 14),
    ChaosScenario("D2", "tier1", "Latency > Quorum Timeout (650ms on Primary)", 28, 5, 10),
    ChaosScenario("D3", "tier1", "Secondary Packet Loss (5%)", 30, 5, 14),
    ChaosScenario("D4", "tier1", "Primary S3 Outage (drop port 9000)", 28, 5, 10),
    ChaosScenario("D5", "tier1", "Secondary CPU Saturation (95%)", 28, 5, 10),
    # Phase 1 — Tier 2: Disasters, Process Freezes & Split-Brain
    ChaosScenario("P1", "tier2", "Primary Process Freeze (SIGSTOP 10s -> SIGCONT)", 28, 5, 10),
    ChaosScenario("P2", "tier2", "Asymmetric Primary Partition (outbound 9800,9801)", 28, 5, 10),
    ChaosScenario("P3", "tier2", "Majority Loss / Double Fault (2 of 3 ENs SIGSTOP 6s)", 28, 5, 6),
    # Phase 2 — Group A: Periodic Short Faults / Flapping
    ChaosScenario("F1", "flapping", "Periodic Replication Flap (3s ON / 3s OFF x 5)", 42, 4, 3, cycles=5, cycle_off_secs=3),
    ChaosScenario("F2", "flapping", "Periodic S3 Micro-Outages (4s ON / 4s OFF x 4)", 44, 4, 4, cycles=4, cycle_off_secs=4),
    ChaosScenario("F3", "flapping", "Hypervisor / GC Micro-Freezes (2s SIGSTOP / 3s run x 3)", 32, 4, 2, cycles=3, cycle_off_secs=3),
    # Phase 2 — Group B: Continuous / Sustained Degradation
    ChaosScenario("C1", "sustained", "Sustained S3 Slowdown (2500ms +/- 500ms, 24s)", 36, 4, 24),
    ChaosScenario("C2", "sustained", "Sustained Packet Reorder (25%, 12s)", 28, 5, 12),
    ChaosScenario("C3", "sustained", "Sustained Wire Corruption (2%, 12s)", 28, 5, 12),
    # Phase 2 — Group C: Disk I/O, Disk-Full & MySQL Outage
    ChaosScenario("K1", "storage", "S3 Backing Disk I/O Burn + Live Reader", 32, 5, 16, live_reader=True),
    ChaosScenario("K2", "storage", "S3 Backing Disk 100% Full (isolated loop Silo)", 30, 5, 12, requires_k2_loop=True),
    ChaosScenario("K3", "storage", "MySQL Outage (drop port 3306 on SM)", 28, 5, 10, requires_mysql=True),
    # Phase 2 — Group D: SM Freeze, RAM Pressure & Live Reader Under Crash
    ChaosScenario("S1", "control", "StreamManager Freeze (SIGSTOP 8s -> SIGCONT)", 28, 5, 8),
    ChaosScenario("M1", "control", "Host RAM Pressure (75% mem load, Allocator steering)", 30, 2, 22, rf=2),
    ChaosScenario("R1", "control", "Primary SIGKILL + Restart (5s) + Live Reader", 28, 5, 5, live_reader=True),
)

_SCENARIO_MAP = {s.case_id: s for s in CHAOS_SCENARIOS}

_KV_RE = re.compile(r"([a-zA-Z0-9_]+)=([^\s]+)")


def chaos_case_ok(parsed: dict[str, Any], *, live_reader: bool) -> bool:
    """Every chaos scenario enables full read-back, including live-reader runs."""
    inv = parsed["invariants"]
    metrics = parsed["metrics"]
    return bool(
        parsed["bench_pass"]
        and inv["complete_summary"]
        and metrics.get("extents_total", 0) > 0
        and metrics.get("acked_records", 0) >= inv["unique_acked"] > 0
        and metrics.get("verified_acked") == inv["verify_target"] == inv["unique_acked"]
        and inv["missing_acked"] == inv["corrupted"] == inv["offset_gaps"] == 0
        and inv["dup_acked"] == inv["live_corrupt"] == 0
        and (
            not live_reader
            or (metrics.get("live_ok_reads", 0) > 0 and metrics.get("live_ok_records", 0) > 0)
        )
    )


def parse_chaos_output(text: str) -> dict[str, Any]:
    """Parse ``examples/chaos_verify.rs`` output into structured metrics and invariants."""
    metrics: dict[str, float] = {}
    invariants: dict[str, Any] = {
        "bench_pass": False,
        "missing_acked": 0,
        "corrupted": 0,
        "offset_gaps": 0,
        "dup_acked": 0,
        "live_corrupt": 0,
    }
    details: dict[str, Any] = {}
    verdicts = []
    required = {
        "WRITE_DONE": {"acked", "unique_acked", "dup_acked"},
        "METADATA_CHECK": {"extents", "gaps"},
        "READ_VERIFY": {"verified_acked", "missing_acked", "corrupted"},
        "LIVE_READ_DONE": {"ok_reads", "ok_records", "corrupt_records"},
    }
    seen = set()
    complete = True

    for raw in text.splitlines():
        line = raw.strip()
        tag = line.partition(" ")[0]
        if tag == "CHAOS_VERIFY_RESULT:":
            verdicts.append(line)
            continue
        if tag not in required and tag != "CHAOS_START":
            continue
        kv = dict(_KV_RE.findall(line))
        if tag in required:
            if tag in seen or not required[tag] <= kv.keys():
                complete = False
            seen.add(tag)
        if tag == "CHAOS_START":
            details["initial_primary"] = kv.get("primary", "")
            details["stream_id"] = kv.get("stream_id", "")
        elif tag == "LIVE_READ_DONE":
            metrics["live_ok_reads"] = float(int(kv.get("ok_reads", 0)))
            metrics["live_ok_records"] = float(int(kv.get("ok_records", 0)))
            metrics["live_err_reads"] = float(int(kv.get("err_reads", 0)))
            invariants["live_corrupt"] = int(kv.get("corrupt_records", 0))
        elif tag == "WRITE_DONE":
            elapsed_s = float(kv.get("elapsed", "0s").rstrip("s") or 0.0)
            acked = int(kv.get("acked", 0))
            metrics["elapsed_s"] = elapsed_s
            metrics["acked_records"] = float(acked)
            invariants["unique_acked"] = int(kv.get("unique_acked", 0))
            if elapsed_s > 0:
                metrics["ops_s"] = round(acked / elapsed_s, 1)
            metrics["write_errors"] = float(int(kv.get("errors", 0)))
            metrics["seals"] = float(int(kv.get("seals", 0)))
            metrics["max_zero_streak_s"] = float(
                int(kv.get("max_zero_streak", "0s").rstrip("s") or 0)
            )
            invariants["dup_acked"] = int(kv.get("dup_acked", 0))
        elif tag == "METADATA_CHECK":
            metrics["extents_total"] = float(int(kv.get("extents", 0)))
            metrics["sealed_extents"] = float(int(kv.get("sealed_or_flushed", 0)))
            metrics["flushed_extents"] = float(int(kv.get("flushed_with_s3_key", 0)))
            invariants["offset_gaps"] = int(kv.get("gaps", 0))
        elif tag == "READ_VERIFY":
            ver_raw = kv.get("verified_acked", "0/0")
            numerator, _, denominator = ver_raw.partition("/")
            verified = int(numerator or 0)
            invariants["verify_target"] = int(denominator or 0)
            metrics["verified_acked"] = float(verified)
            metrics["verified_unacked"] = float(int(kv.get("verified_unacked", 0)))
            invariants["missing_acked"] = int(kv.get("missing_acked", 0))
            invariants["corrupted"] = int(kv.get("corrupted", 0))

    invariants["bench_pass"] = verdicts == ["CHAOS_VERIFY_RESULT: PASS"]
    invariants["complete_summary"] = complete and {
        "WRITE_DONE", "METADATA_CHECK", "READ_VERIFY"
    } <= seen

    return {
        "metrics": metrics,
        "invariants": invariants,
        "details": details,
        "bench_pass": invariants["bench_pass"],
    }


def _s3_port_from_endpoint(endpoint: str) -> int:
    m = re.search(r":(\d+)(?:/|$)", endpoint)
    if m:
        return int(m.group(1))
    return 443 if endpoint.startswith("https://") else 9000


class ChaosSuite(SuiteRunner):
    """Runs the 20-scenario ChaosBlade fault-injection verification suite."""

    name = "chaos"

    @classmethod
    def list_cases(cls) -> list[CaseSpec]:
        return [
            CaseSpec(
                case_id=s.case_id,
                suite=cls.name,
                description=s.description,
                tags=(s.phase, f"rf{s.rf}"),
            )
            for s in CHAOS_SCENARIOS
        ]

    @classmethod
    def required_examples(cls) -> tuple[str, ...]:
        return ("chaos_verify",)

    def _inject_scenario_fault(
        self,
        scenario: ChaosScenario,
        blade: ChaosBladeController,
        primary: HostSpec,
        secondaries: list[HostSpec],
        sm_host: HostSpec,
    ) -> None:
        sec0 = secondaries[0] if secondaries else primary
        s3_port = _s3_port_from_endpoint(self.cluster.inv.s3.endpoint)
        fault_dur = self.scaled_secs(scenario.fault_duration_secs, minimum=2)
        timeout_arg = str(fault_dur + 10)
        cid = scenario.case_id

        if cid == "D1":
            uid = blade.create(
                sec0,
                [
                    "network",
                    "delay",
                    "--interface",
                    sec0.nic,
                    "--local-port",
                    str(sec0.en_port),
                    "--time",
                    "200",
                    "--offset",
                    "50",
                    "--timeout",
                    timeout_arg,
                ],
            )
            self._sleep(fault_dur)
            blade.destroy(sec0, uid)
        elif cid == "D2":
            uid = blade.create(
                primary,
                [
                    "network",
                    "delay",
                    "--interface",
                    primary.nic,
                    "--remote-port",
                    str(primary.en_port),
                    "--time",
                    "650",
                    "--timeout",
                    timeout_arg,
                ],
            )
            self._sleep(fault_dur)
            blade.destroy(primary, uid)
        elif cid == "D3":
            uid = blade.create(
                sec0,
                [
                    "network",
                    "loss",
                    "--interface",
                    sec0.nic,
                    "--local-port",
                    str(sec0.en_port),
                    "--percent",
                    "5",
                    "--timeout",
                    timeout_arg,
                ],
            )
            self._sleep(fault_dur)
            blade.destroy(sec0, uid)
        elif cid == "D4":
            uid = blade.create(
                primary,
                [
                    "network",
                    "drop",
                    "--network-traffic",
                    "out",
                    "--destination-port",
                    str(s3_port),
                    "--timeout",
                    timeout_arg,
                ],
            )
            self._sleep(fault_dur)
            blade.destroy(primary, uid)
        elif cid == "D5":
            uid = blade.create(
                sec0,
                ["cpu", "fullload", "--cpu-percent", "95", "--timeout", timeout_arg],
            )
            self._sleep(fault_dur)
            blade.destroy(sec0, uid)
        elif cid == "P1":
            uid = blade.create(
                primary,
                ["process", "stop", "--process", "extent-node", "--timeout", timeout_arg],
            )
            self._sleep(fault_dur)
            blade.destroy(primary, uid)
            self.cluster.ssh.signal_pid(primary, self.cluster.pid_path(primary, "extent-node"), "CONT")
        elif cid == "P2":
            uid = blade.create(
                primary,
                [
                    "network",
                    "drop",
                    "--network-traffic",
                    "out",
                    "--destination-port",
                    f"{sm_host.sm_port},{primary.en_port}",
                    "--timeout",
                    timeout_arg,
                ],
            )
            self._sleep(fault_dur)
            blade.destroy(primary, uid)
        elif cid == "P3":
            targets = [primary, sec0]
            uids = [
                (
                    h,
                    blade.create(
                        h,
                        ["process", "stop", "--process", "extent-node", "--timeout", timeout_arg],
                    ),
                )
                for h in targets
            ]
            self._sleep(fault_dur)
            for h, uid in uids:
                blade.destroy(h, uid)
                self.cluster.ssh.signal_pid(h, self.cluster.pid_path(h, "extent-node"), "CONT")
        elif cid == "F1":
            off_s = self.scaled_secs(scenario.cycle_off_secs, minimum=1)
            for i in range(scenario.cycles):
                target = [primary, *secondaries][i % (1 + len(secondaries))]
                uid = blade.create(
                    target,
                    [
                        "network",
                        "drop",
                        "--network-traffic",
                        "out",
                        "--destination-port",
                        str(target.en_port),
                        "--timeout",
                        timeout_arg,
                    ],
                )
                self._sleep(fault_dur)
                blade.destroy(target, uid)
                self._sleep(off_s)
        elif cid == "F2":
            off_s = self.scaled_secs(scenario.cycle_off_secs, minimum=1)
            for _ in range(scenario.cycles):
                uid = blade.create(
                    primary,
                    [
                        "network",
                        "drop",
                        "--network-traffic",
                        "out",
                        "--destination-port",
                        str(s3_port),
                        "--timeout",
                        timeout_arg,
                    ],
                )
                self._sleep(fault_dur)
                blade.destroy(primary, uid)
                self._sleep(off_s)
        elif cid == "F3":
            off_s = self.scaled_secs(scenario.cycle_off_secs, minimum=1)
            for i in range(scenario.cycles):
                target = [primary, *secondaries][i % (1 + len(secondaries))]
                uid = blade.create(
                    target,
                    ["process", "stop", "--process", "extent-node", "--timeout", timeout_arg],
                )
                self._sleep(fault_dur)
                blade.destroy(target, uid)
                self.cluster.ssh.signal_pid(target, self.cluster.pid_path(target, "extent-node"), "CONT")
                self._sleep(off_s)
        elif cid == "C1":
            uid = blade.create(
                primary,
                [
                    "network",
                    "delay",
                    "--interface",
                    primary.nic,
                    "--remote-port",
                    str(s3_port),
                    "--time",
                    "2500",
                    "--offset",
                    "500",
                    "--timeout",
                    timeout_arg,
                ],
            )
            self._sleep(fault_dur)
            blade.destroy(primary, uid)
        elif cid == "C2":
            uid = blade.create(
                sec0,
                [
                    "network",
                    "reorder",
                    "--interface",
                    sec0.nic,
                    "--local-port",
                    str(sec0.en_port),
                    "--percent",
                    "25",
                    "--correlation",
                    "50",
                    "--gap",
                    "3",
                    "--time",
                    "50",
                    "--timeout",
                    timeout_arg,
                ],
            )
            self._sleep(fault_dur)
            blade.destroy(sec0, uid)
        elif cid == "C3":
            uid = blade.create(
                sec0,
                [
                    "network",
                    "corrupt",
                    "--interface",
                    sec0.nic,
                    "--local-port",
                    str(sec0.en_port),
                    "--percent",
                    "2",
                    "--timeout",
                    timeout_arg,
                ],
            )
            self._sleep(fault_dur)
            blade.destroy(sec0, uid)
        elif cid == "K1":
            burn_host = (
                self.cluster.inv.host_by_name(self.cluster.inv.s3.k2_loop_host)
                if self.cluster.inv.s3.k2_loop_host
                else sm_host
            )
            uid = blade.create(
                burn_host,
                [
                    "disk",
                    "burn",
                    "--read",
                    "--write",
                    "--path",
                    burn_host.work_dir,
                    "--size",
                    "64",
                    "--timeout",
                    timeout_arg,
                ],
            )
            self._sleep(fault_dur)
            blade.destroy(burn_host, uid)
        elif cid == "K2":
            fixture = self.cluster.inv.s3
            loop_host = self.cluster.inv.host_by_name(fixture.k2_loop_host)
            path = fixture.k2_loop_dir
            if not fixture.k2_loop_bucket or not re.fullmatch(r'/[\w.-]+(?:/[\w.-]+)+', path) or any(
                part in ('.', '..') for part in path.split('/')
            ):
                raise ChaosBladeSafetyError('K2 requires a dedicated bucket and absolute mount path')

            def available() -> int:
                result = self.cluster.ssh.run(
                    loop_host, shlex.join(['findmnt', '-bnro', 'TARGET,SOURCE,FSTYPE,SIZE,AVAIL', '-M', path]),
                    check=True, timeout=5.0,
                )
                return validate_k2_mount(path, fixture.k2_loop_size_mb, result.stdout)

            live = not self.cluster.ssh.dry_run
            if live and available() < 64 * 1024**2:
                raise ChaosBladeSafetyError('K2 fixture is already full')
            uid = blade.create(loop_host, [
                'disk', 'fill', '--path', path, '--reserve', '4', '--timeout', timeout_arg,
            ])
            if not uid:
                raise ChaosBladeSafetyError('K2 did not return an experiment ID')
            try:
                self._sleep(fault_dur)
                if live:
                    free = available()
                    LOG.info('K2 remaining bytes during fill: %d', free)
                    if free > 8 * 1024**2:
                        raise RuntimeError('K2 did not exhaust the isolated filesystem')
            finally:
                blade.destroy(loop_host, uid)
            if live and available() < 64 * 1024**2:
                raise RuntimeError('K2 capacity was not restored')
        elif cid == "K3":
            uid = blade.create(
                sm_host,
                [
                    "network",
                    "drop",
                    "--network-traffic",
                    "out",
                    "--destination-port",
                    str(self.cluster.inv.mysql.port),
                    "--timeout",
                    timeout_arg,
                ],
            )
            self._sleep(fault_dur)
            blade.destroy(sm_host, uid)
        elif cid == "S1":
            uid = blade.create(
                sm_host,
                ["process", "stop", "--process", "stream-manager", "--timeout", timeout_arg],
            )
            self._sleep(fault_dur)
            blade.destroy(sm_host, uid)
            self.cluster.ssh.signal_pid(sm_host, self.cluster.pid_path(sm_host, "stream-manager"), "CONT")
        elif cid == "M1":
            uid = blade.create(
                sec0,
                [
                    "mem",
                    "load",
                    "--mode",
                    "ram",
                    "--mem-percent",
                    "75",
                    "--avoid-being-killed",
                    "--timeout",
                    timeout_arg,
                ],
            )
            self._sleep(fault_dur)
            blade.destroy(sec0, uid)
        elif cid == "R1":
            self.cluster.kill_extent_node(primary, sig="KILL", wait_exit_secs=2.0)
            self._sleep(fault_dur)
            self.cluster.restart_extent_node(primary)

    def _sleep(self, secs: float) -> None:
        if not self.cluster.ssh.dry_run and secs > 0:
            time.sleep(secs)

    def run_case(self, spec: CaseSpec, backend: str) -> CaseResult:
        scenario = _SCENARIO_MAP[spec.case_id]
        t0 = time.monotonic()
        ens = self.cluster.inv.extent_nodes()

        if scenario.requires_mysql and backend != "mysql":
            return CaseResult(
                case_id=spec.case_id,
                suite=self.name,
                backend=backend,
                status=CaseStatus.SKIP,
                duration_s=0.0,
                details={"reason": "K3 (MySQL outage) applies only to metadata_backend='mysql'"},
            )
        if scenario.requires_k2_loop and not (
            self.cluster.inv.s3.k2_loop_host
            and self.cluster.inv.s3.k2_loop_endpoint
            and self.cluster.inv.s3.k2_loop_dir
        ):
            return CaseResult(
                case_id=spec.case_id,
                suite=self.name,
                backend=backend,
                status=CaseStatus.SKIP,
                duration_s=0.0,
                details={
                    "reason": "K2 requires s3.k2_loop_host, k2_loop_endpoint, and k2_loop_dir in inventory"
                },
            )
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
            case_tag=f"chaos_{backend}_{spec.case_id}",
            heartbeat_interval_ms=2000,
            controller_interval_ms=2000,
            replication_timeout_ms=500,
            secondary_heal_grace_secs=5,
            flushed_cache_ttl_secs=60,
            override_s3_endpoint=(
                self.cluster.inv.s3.k2_loop_endpoint if scenario.requires_k2_loop else ""
            ),
            override_s3_bucket=(
                self.cluster.inv.s3.k2_loop_bucket if scenario.requires_k2_loop else ""
            ),
        )
        case_log_dir = self.artifacts_dir / "logs" / f"chaos-{backend}-{spec.case_id}"
        driver_log_local = case_log_dir / "chaos_verify.log"
        blade = ChaosBladeController(self.cluster)

        try:
            self.cluster.start_cluster(backend, profile)
            driver = self.cluster.inv.driver()
            sm_host = self.cluster.inv.stream_managers()[0]
            run_dir = f"{driver.work_dir}/runs/chaos-{backend}-{spec.case_id}"
            bench_log = f"{run_dir}/chaos_verify.log"
            bench_pid = f"{run_dir}/chaos_verify.pid"
            self.cluster.ssh.run(
                driver,
                f"rm -rf {shlex.quote(run_dir)} && mkdir -p {shlex.quote(run_dir)}",
                check=True,
            )

            duration_secs = self.scaled_secs(scenario.duration_secs, minimum=8)
            env = {
                "STREAM_MANAGER_ADDR": sm_host.sm_addr,
                "CHAOS_STREAM_NAME": f"chaos-{backend}-{spec.case_id.lower()}-{self.cluster.run_id}",
                "CHAOS_RF": str(scenario.rf),
                "CHAOS_SENDERS": str(scenario.senders),
                "CHAOS_PIPELINE": str(scenario.pipeline),
                "CHAOS_DURATION_SECS": str(duration_secs),
                "CHAOS_POST_SETTLE_SECS": "3",
                "CHAOS_VERIFY_READ": "1",
                "CHAOS_LIVE_READER": "1" if scenario.live_reader else "0",
            }
            self.cluster.ssh.start_background(
                driver,
                f"chaos-verify-{spec.case_id}",
                shlex.quote(self.cluster.bin_path(driver, "chaos_verify")),
                log_path=bench_log,
                pid_path=bench_pid,
                env=env,
            )

            self._sleep(self.scaled_secs(scenario.fault_start_secs, minimum=1))

            # Identify the actual Primary ExtentNode from CHAOS_START if available.
            primary = ens[0]
            if not self.cluster.ssh.dry_run:
                partial = self.cluster.ssh.run(
                    driver, f"head -n 5 {shlex.quote(bench_log)}", check=False
                ).stdout
                m = re.search(r"primary=([^\s]+)", partial)
                if m:
                    resolved = self.cluster.inv.host_by_en_addr(m.group(1))
                    if resolved is not None:
                        primary = resolved
            secondaries = [h for h in ens if h.name != primary.name]

            self._inject_scenario_fault(scenario, blade, primary, secondaries, sm_host)

            # Wait for chaos_verify to finish write + read-back oracle.
            if not self.cluster.ssh.dry_run:
                wait_deadline = time.monotonic() + duration_secs + 120.0
                while time.monotonic() < wait_deadline:
                    if not self.cluster.ssh.is_pid_alive(driver, bench_pid):
                        break
                    time.sleep(0.5)
                else:
                    self.cluster.ssh.signal_pid(driver, bench_pid, "KILL")
                    raise RuntimeError("chaos_verify timed out waiting for verification")

            en_telemetry = self.cluster.collect_all_en_telemetry()
            output = (
                "CHAOS_VERIFY_RESULT: PASS\n"
                if self.cluster.ssh.dry_run
                else self.cluster.ssh.read_remote_file(driver, bench_log)
            )
            case_log_dir.mkdir(parents=True, exist_ok=True)
            driver_log_local.write_text(output, encoding="utf-8")

            parsed = parse_chaos_output(output)
            inv = parsed["invariants"]
            if en_telemetry:
                parsed["metrics"]["peak_rss_gib"] = max(
                    float(t.get("rss_gib", 0.0)) for t in en_telemetry
                )
                parsed["metrics"]["max_vma_count"] = max(
                    float(t.get("vma_count", 0.0)) for t in en_telemetry
                )

            if self.cluster.ssh.dry_run:
                status = CaseStatus.PASS
            else:
                ok = chaos_case_ok(parsed, live_reader=scenario.live_reader)
                if scenario.requires_k2_loop:
                    # A healthy read-back alone cannot prove the storage fault fired.
                    metrics = parsed["metrics"]
                    metrics["s3_flush_errors"] = sum(t["s3_flushes_error"] for t in en_telemetry)
                    inv["storage_failure_observed"] = metrics["s3_flush_errors"] > 0
                    inv["flush_backlog_drained"] = (
                        metrics.get("flushed_extents", 0) == metrics.get("sealed_extents", 0) > 0
                    )
                    ok = ok and inv["storage_failure_observed"] and inv["flush_backlog_drained"]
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
                    "phase": scenario.phase,
                    "primary_target": primary.name,
                    "telemetry": en_telemetry,
                    **parsed["details"],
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
            blade.destroy_all()
            self.cluster.stop_cluster(fetch_logs_dir=case_log_dir)
