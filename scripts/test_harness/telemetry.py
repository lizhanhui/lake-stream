"""Prometheus ``/metrics`` scraper and Linux ``/proc/<pid>`` telemetry collector."""

from __future__ import annotations

import math
import re
import shlex
import urllib.error
import urllib.request
from dataclasses import dataclass, field

from .inventory import HostSpec
from .ssh import SshExecutor

_SAMPLE_RE = re.compile(
    r"^(?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*)"
    r"(?:\{(?P<labels>[^}]*)\})?\s+"
    r"(?P<value>[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?|[+-]?Inf|NaN)"
    r"(?:\s+\d+)?$"
)
_LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')


@dataclass(frozen=True)
class MetricSample:
    """Single Prometheus metric sample."""

    name: str
    labels: dict[str, str]
    value: float


@dataclass
class ExtentNodeTelemetry:
    """Normalized resource & storage snapshot for a single ExtentNode."""

    host: str
    node_id: str
    rss_bytes: float = 0.0
    arena_active_bytes: float = 0.0
    arena_pool_bytes: float = 0.0
    arena_written_bytes: float = 0.0
    budget_remaining_bytes: float = 0.0
    extents_active: float = 0.0
    extents_sealed: float = 0.0
    extents_flushed: float = 0.0
    extents_pool: float = 0.0
    streams_backpressured: float = 0.0
    s3_flushes_ok: float = 0.0
    s3_flushes_error: float = 0.0
    ack_timeouts_total: float = 0.0
    downstream_dropped_frames_total: float = 0.0
    vma_count: int = 0
    raw_metrics: dict[str, float] = field(default_factory=dict)

    @property
    def rss_gib(self) -> float:
        return self.rss_bytes / (1024.0**3)

    @property
    def arena_allocated_gib(self) -> float:
        return (self.arena_active_bytes + self.arena_pool_bytes) / (1024.0**3)


def parse_prometheus_text(text: str) -> dict[str, list[MetricSample]]:
    """Parse Prometheus text exposition format into ``{metric_name: [samples]}``."""
    metrics: dict[str, list[MetricSample]] = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        match = _SAMPLE_RE.match(line)
        if not match:
            continue
        name = match.group("name")
        labels_raw = match.group("labels") or ""
        labels: dict[str, str] = {}
        for lk, lv in _LABEL_RE.findall(labels_raw):
            labels[lk] = lv.replace('\\"', '"').replace("\\\\", "\\")
        val_str = match.group("value")
        if val_str == "NaN":
            val = math.nan
        elif val_str in ("+Inf", "Inf"):
            val = math.inf
        elif val_str == "-Inf":
            val = -math.inf
        else:
            val = float(val_str)
        metrics.setdefault(name, []).append(MetricSample(name=name, labels=labels, value=val))
    return metrics


def sum_metric(
    metrics: dict[str, list[MetricSample]],
    name: str,
    label_filter: dict[str, str] | None = None,
) -> float:
    """Sum all finite sample values for ``name`` matching ``label_filter``."""
    total = 0.0
    for sample in metrics.get(name, []):
        if math.isnan(sample.value) or math.isinf(sample.value):
            continue
        if label_filter and any(sample.labels.get(k) != v for k, v in label_filter.items()):
            continue
        total += sample.value
    return total


def fetch_http_text(url: str, *, timeout: float = 5.0) -> str | None:
    """Fetch plain text over HTTP using ``urllib.request``."""
    req = urllib.request.Request(url, headers={"Accept": "text/plain"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.read().decode("utf-8", errors="replace")
    except (urllib.error.URLError, TimeoutError, OSError):
        return None


def scrape_remote_metrics(
    ssh: SshExecutor,
    host: HostSpec,
    port: int,
    *,
    path: str = "/metrics",
    timeout: float = 5.0,
) -> dict[str, list[MetricSample]]:
    """Scrape Prometheus metrics from a remote host via SSH loopback curl (with HTTP fallback)."""
    if port <= 0 or ssh.dry_run:
        return {}
    res = ssh.run(
        host,
        f"curl -sf --max-time {int(max(1, timeout))} http://127.0.0.1:{port}{path}",
        timeout=timeout + 5.0,
        check=False,
    )
    if res.returncode == 0 and res.stdout:
        return parse_prometheus_text(res.stdout)
    direct = fetch_http_text(f"http://{host.advertise_ip}:{port}{path}", timeout=timeout)
    if direct:
        return parse_prometheus_text(direct)
    return {}


def collect_proc_vma_and_rss(
    ssh: SshExecutor, host: HostSpec, pid_path: str
) -> tuple[int, int]:
    """Return ``(vma_count, vm_rss_bytes)`` for the PID stored in ``pid_path``."""
    if ssh.dry_run:
        return (0, 0)
    cmd = (
        f"if [ -f {shlex.quote(pid_path)} ]; then "
        f"pid=$(cat {shlex.quote(pid_path)}); "
        f"if [ -n \"$pid\" ] && [ -r \"/proc/$pid/maps\" ]; then "
        f"vma=$(wc -l < \"/proc/$pid/maps\"); "
        f"rss_kb=$(awk '/^VmRSS:/ {{print $2}}' \"/proc/$pid/status\" 2>/dev/null || echo 0); "
        f"echo \"$vma $rss_kb\"; "
        f"fi; fi"
    )
    res = ssh.run(host, cmd, check=False, timeout=15.0)
    if res.returncode != 0 or not res.stdout.strip():
        return (0, 0)
    parts = res.stdout.strip().split()
    try:
        vma = int(parts[0])
        rss_bytes = int(parts[1]) * 1024 if len(parts) > 1 else 0
        return (vma, rss_bytes)
    except ValueError:
        return (0, 0)


def collect_en_telemetry(
    ssh: SshExecutor,
    host: HostSpec,
    pid_path: str,
) -> ExtentNodeTelemetry:
    """Collect a combined Prometheus + ``/proc`` telemetry snapshot from an ExtentNode."""
    snap = ExtentNodeTelemetry(host=host.name, node_id=host.effective_node_id)
    if ssh.dry_run:
        return snap

    metrics = scrape_remote_metrics(ssh, host, host.en_metrics_port)
    vma_count, proc_rss = collect_proc_vma_and_rss(ssh, host, pid_path)

    snap.vma_count = vma_count
    prom_rss = sum_metric(metrics, "en_memory_process_rss_bytes")
    snap.rss_bytes = prom_rss if prom_rss > 0 else float(proc_rss)
    snap.arena_active_bytes = sum_metric(metrics, "en_memory_arena_active_bytes")
    snap.arena_pool_bytes = sum_metric(metrics, "en_memory_arena_pool_bytes")
    snap.arena_written_bytes = sum_metric(metrics, "en_memory_arena_written_bytes")
    snap.budget_remaining_bytes = sum_metric(metrics, "en_memory_budget_remaining_bytes")

    # Support both current (mutable/immutable/flushed) and legacy (active/sealed/flushed) labels.
    snap.extents_active = sum_metric(metrics, "en_extents_total", {"state": "mutable"}) or sum_metric(
        metrics, "en_extents_total", {"state": "active"}
    )
    snap.extents_sealed = sum_metric(
        metrics, "en_extents_total", {"state": "immutable"}
    ) or sum_metric(metrics, "en_extents_total", {"state": "sealed"})
    snap.extents_flushed = sum_metric(metrics, "en_extents_total", {"state": "flushed"})
    snap.extents_pool = sum_metric(metrics, "en_extents_total", {"state": "pool"})

    snap.streams_backpressured = sum_metric(metrics, "en_streams_backpressured")
    snap.s3_flushes_ok = sum_metric(metrics, "en_s3_flushes_total", {"status": "ok"}) or sum_metric(
        metrics, "en_s3_flushes_total", {"status": "success"}
    )
    snap.s3_flushes_error = sum_metric(metrics, "en_s3_flushes_total", {"status": "error"})
    snap.ack_timeouts_total = sum_metric(metrics, "en_ack_timeouts_total")
    snap.downstream_dropped_frames_total = sum_metric(
        metrics, "en_downstream_dropped_frames_total"
    )
    snap.raw_metrics = {
        "rss_gib": round(snap.rss_gib, 4),
        "arena_allocated_gib": round(snap.arena_allocated_gib, 4),
        "arena_active_bytes": snap.arena_active_bytes,
        "arena_pool_bytes": snap.arena_pool_bytes,
        "budget_remaining_bytes": snap.budget_remaining_bytes,
        "extents_active": snap.extents_active,
        "extents_sealed": snap.extents_sealed,
        "extents_flushed": snap.extents_flushed,
        "streams_backpressured": snap.streams_backpressured,
        "s3_flushes_ok": snap.s3_flushes_ok,
        "s3_flushes_error": snap.s3_flushes_error,
        "ack_timeouts_total": snap.ack_timeouts_total,
        "journal_capacity_bytes": sum_metric(metrics, "en_journal_capacity_bytes"),
        "journal_bytes_written_total": sum_metric(metrics, "en_journal_bytes_written_total"),
        "journal_used_bytes": sum_metric(metrics, "en_journal_used_bytes"),
        "downstream_dropped_frames_total": snap.downstream_dropped_frames_total,
        "vma_count": float(snap.vma_count),
    }
    return snap
