"""Structured JSON reporting, Markdown rendering, and baseline regression gating.

Exit-code contract:
- ``0``: All executed cases passed with no functional or performance regressions.
- ``2``: Functional failure or regression (case FAIL/ERROR, PASS -> FAIL/ERROR,
  or RPO/integrity invariant breach).
- ``3``: Performance / RTO / resource regression exceeding configured thresholds
  (when no functional failure occurred).
"""

from __future__ import annotations

import json
import subprocess
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from .inventory import ClusterInventory
from .suites.base import CaseStatus, SuiteResult

SCHEMA_VERSION = 1

EXIT_OK = 0
EXIT_FUNCTIONAL_REGRESSION = 2
EXIT_PERFORMANCE_REGRESSION = 3

# Metric direction & category classification for baseline comparison.
THROUGHPUT_METRICS = frozenset({
    "ops_s",
    "mb_s",
    "produce_rec_s",
    "produce_mb_s",
    "consume_rec_s",
    "consume_mb_s",
})
LATENCY_METRICS = frozenset({
    "avg_ms",
    "p50_ms",
    "p99_ms",
    "p999_ms",
    "base_p99_ms",
    "e2e_avg_ms",
    "e2e_p99_ms",
})
RTO_METRICS = frozenset({
    "outage_write_rto_ms",
    "outage_read_rto_ms",
    "primary_write_rto_ms",
    "secondary_write_rto_ms",
    "proactive_failover_ms",
    "primary_proactive_failover_ms",
    "secondary_proactive_failover_ms",
    "restart_write_gap_ms",
    "election_ms",
})
MEMORY_METRICS = frozenset({
    "peak_rss_gib",
    "max_vma_count",
})

HARD_ZERO_INVARIANTS = (
    "missing_acked",
    "corrupted",
    "offset_gaps",
    "live_corrupt",
    "dup_acked",
    "arena_overshoot_bytes",
)


@dataclass(frozen=True)
class RegressionThresholds:
    """Configurable performance regression gate thresholds."""

    max_throughput_drop_pct: float = 10.0
    max_latency_increase_pct: float = 20.0
    latency_noise_floor_ms: float = 0.1
    max_rto_increase_pct: float = 20.0
    max_rto_increase_ms: float = 25.0
    max_memory_increase_pct: float = 20.0
    memory_rss_noise_floor_gib: float = 0.05
    vma_noise_floor: float = 10.0


@dataclass
class MetricDelta:
    suite: str
    backend: str
    case_id: str
    metric: str
    category: str  # "throughput" | "latency" | "rto" | "memory"
    baseline: float
    candidate: float
    delta: float
    delta_pct: float
    verdict: str  # "OK" | "IMPROVED" | "REGRESSION"
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "suite": self.suite,
            "backend": self.backend,
            "case_id": self.case_id,
            "metric": self.metric,
            "category": self.category,
            "baseline": round(self.baseline, 4),
            "candidate": round(self.candidate, 4),
            "delta": round(self.delta, 4),
            "delta_pct": round(self.delta_pct, 2),
            "verdict": self.verdict,
            "reason": self.reason,
        }


@dataclass
class ComparisonResult:
    baseline_meta: dict[str, Any]
    candidate_meta: dict[str, Any]
    thresholds: RegressionThresholds
    functional_regressions: list[dict[str, Any]] = field(default_factory=list)
    performance_regressions: list[MetricDelta] = field(default_factory=list)
    improvements: list[MetricDelta] = field(default_factory=list)
    all_deltas: list[MetricDelta] = field(default_factory=list)
    new_cases: list[str] = field(default_factory=list)
    missing_cases: list[str] = field(default_factory=list)

    @property
    def exit_code(self) -> int:
        if self.functional_regressions:
            return EXIT_FUNCTIONAL_REGRESSION
        if self.performance_regressions:
            return EXIT_PERFORMANCE_REGRESSION
        return EXIT_OK

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": SCHEMA_VERSION,
            "exit_code": self.exit_code,
            "baseline": self.baseline_meta,
            "candidate": self.candidate_meta,
            "thresholds": {
                "max_throughput_drop_pct": self.thresholds.max_throughput_drop_pct,
                "max_latency_increase_pct": self.thresholds.max_latency_increase_pct,
                "latency_noise_floor_ms": self.thresholds.latency_noise_floor_ms,
                "max_rto_increase_pct": self.thresholds.max_rto_increase_pct,
                "max_rto_increase_ms": self.thresholds.max_rto_increase_ms,
                "max_memory_increase_pct": self.thresholds.max_memory_increase_pct,
            },
            "summary": {
                "functional_regressions": len(self.functional_regressions),
                "performance_regressions": len(self.performance_regressions),
                "improvements": len(self.improvements),
                "compared_metrics": len(self.all_deltas),
                "new_cases": len(self.new_cases),
                "missing_cases": len(self.missing_cases),
            },
            "functional_regressions": self.functional_regressions,
            "performance_regressions": [d.to_dict() for d in self.performance_regressions],
            "improvements": [d.to_dict() for d in self.improvements],
            "all_deltas": [d.to_dict() for d in self.all_deltas],
            "new_cases": self.new_cases,
            "missing_cases": self.missing_cases,
        }


def collect_git_metadata(repo_root: Path) -> dict[str, Any]:
    """Read current git SHA, branch, and dirty flag without mutating the repo."""

    def _git(*args: str) -> str:
        try:
            proc = subprocess.run(
                ["git", *args],
                cwd=repo_root,
                text=True,
                capture_output=True,
                timeout=5,
                check=False,
            )
            return proc.stdout.strip() if proc.returncode == 0 else ""
        except OSError:
            return ""

    sha = _git("rev-parse", "--short=12", "HEAD") or "unknown"
    branch = _git("rev-parse", "--abbrev-ref", "HEAD") or "unknown"
    dirty = bool(_git("status", "--porcelain"))
    return {"git_sha": sha, "git_branch": branch, "git_dirty": dirty}


def build_run_document(
    inventory: ClusterInventory,
    suites: list[SuiteResult],
    *,
    backend: str,
    duration_s: float,
    repo_root: Path,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Build the schema-versioned ``results.json`` document for a test run."""
    git_meta = collect_git_metadata(repo_root)
    all_cases = [c for s in suites for c in s.cases]
    summary = {
        "total": len(all_cases),
        "pass": sum(1 for c in all_cases if c.status == CaseStatus.PASS),
        "fail": sum(1 for c in all_cases if c.status == CaseStatus.FAIL),
        "error": sum(1 for c in all_cases if c.status == CaseStatus.ERROR),
        "skip": sum(1 for c in all_cases if c.status == CaseStatus.SKIP),
    }

    return {
        "schema_version": SCHEMA_VERSION,
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        **git_meta,
        "cluster_name": inventory.name,
        "cluster_description": inventory.description,
        "backend": backend,
        "dry_run": dry_run,
        "duration_s": round(duration_s, 3),
        "hosts": [
            {
                "name": h.name,
                "ssh_host": h.ssh_host,
                "advertise_ip": h.advertise_ip,
                "roles": list(h.roles),
                "availability_zone": h.availability_zone,
                "placement_group": h.placement_group,
            }
            for h in inventory.hosts
        ],
        "summary": summary,
        "suites": [s.to_dict() for s in suites],
    }


def run_has_functional_failures(run_doc: dict[str, Any]) -> bool:
    """Return True if any case failed, errored, or breached a hard zero invariant."""
    for suite in run_doc.get("suites", []):
        for case in suite.get("cases", []):
            if case.get("status") in ("FAIL", "ERROR"):
                return True
            if _case_invariant_violations(case):
                return True
    return False


def _case_invariant_violations(case: dict[str, Any]) -> list[str]:
    if case.get("status") == "SKIP":
        return []
    invariants = case.get("invariants", {})
    violations: list[str] = []
    for key in HARD_ZERO_INVARIANTS:
        val = invariants.get(key, 0)
        if isinstance(val, (int, float)) and val > 0:
            violations.append(f"{key}={val}")
    # Active SLA cases must have zero client write errors during outage.
    details = case.get("details", {})
    if case.get("suite") == "sla" and details.get("mode") == "active":
        outage_errs = invariants.get("outage_write_errs", 0)
        if isinstance(outage_errs, (int, float)) and outage_errs > 0:
            violations.append(f"outage_write_errs={outage_errs}")
    return violations


def _index_cases(run_doc: dict[str, Any]) -> dict[tuple[str, str, str], dict[str, Any]]:
    idx: dict[tuple[str, str, str], dict[str, Any]] = {}
    for suite in run_doc.get("suites", []):
        sname = str(suite.get("suite", ""))
        backend = str(suite.get("backend", ""))
        for case in suite.get("cases", []):
            cid = str(case.get("case_id", ""))
            idx[(sname, backend, cid)] = case
    return idx


def _classify_metric(name: str) -> str | None:
    if name in THROUGHPUT_METRICS:
        return "throughput"
    if name in LATENCY_METRICS:
        return "latency"
    if name in RTO_METRICS:
        return "rto"
    if name in MEMORY_METRICS:
        return "memory"
    return None


def compare_runs(
    baseline_doc: dict[str, Any],
    candidate_doc: dict[str, Any],
    thresholds: RegressionThresholds | None = None,
) -> ComparisonResult:
    """Compare ``candidate_doc`` against ``baseline_doc`` and evaluate regression gates."""
    th = thresholds or RegressionThresholds()
    base_cases = _index_cases(baseline_doc)
    cand_cases = _index_cases(candidate_doc)

    res = ComparisonResult(
        baseline_meta={
            "git_sha": baseline_doc.get("git_sha", "unknown"),
            "git_branch": baseline_doc.get("git_branch", "unknown"),
            "timestamp_utc": baseline_doc.get("timestamp_utc", ""),
            "cluster_name": baseline_doc.get("cluster_name", ""),
        },
        candidate_meta={
            "git_sha": candidate_doc.get("git_sha", "unknown"),
            "git_branch": candidate_doc.get("git_branch", "unknown"),
            "timestamp_utc": candidate_doc.get("timestamp_utc", ""),
            "cluster_name": candidate_doc.get("cluster_name", ""),
        },
        thresholds=th,
    )

    all_keys = sorted(set(base_cases) | set(cand_cases))
    for key in all_keys:
        suite, backend, cid = key
        label = f"{suite}/{backend}/{cid}"
        b_case = base_cases.get(key)
        c_case = cand_cases.get(key)

        if b_case is None and c_case is not None:
            res.new_cases.append(label)
            if c_case.get("status") in ("FAIL", "ERROR"):
                res.functional_regressions.append({
                    "case": label,
                    "reason": f"new case ended with status {c_case.get('status')}",
                    "error": c_case.get("error", ""),
                })
            else:
                viols = _case_invariant_violations(c_case)
                if viols:
                    res.functional_regressions.append({
                        "case": label,
                        "reason": "invariant violation: " + ", ".join(viols),
                    })
            continue

        if c_case is None:
            res.missing_cases.append(label)
            continue

        b_status = str(b_case.get("status", ""))
        c_status = str(c_case.get("status", ""))

        # Functional regression checks.
        viols = _case_invariant_violations(c_case)
        if b_status == "PASS" and c_status in ("FAIL", "ERROR"):
            res.functional_regressions.append({
                "case": label,
                "reason": f"status regressed {b_status} -> {c_status}",
                "error": c_case.get("error", ""),
            })
        elif c_status in ("FAIL", "ERROR"):
            res.functional_regressions.append({
                "case": label,
                "reason": f"candidate status is {c_status} (baseline was {b_status})",
                "error": c_case.get("error", ""),
            })
        elif viols:
            res.functional_regressions.append({
                "case": label,
                "reason": "invariant violation: " + ", ".join(viols),
            })

        if b_status != "PASS" or c_status != "PASS":
            continue

        # Metric comparisons on matched PASS cases.
        b_metrics = b_case.get("metrics", {})
        c_metrics = c_case.get("metrics", {})
        shared_metrics = sorted(set(b_metrics) & set(c_metrics))
        for mname in shared_metrics:
            cat = _classify_metric(mname)
            if cat is None:
                continue
            b_val = float(b_metrics[mname])
            c_val = float(c_metrics[mname])
            if b_val <= 0.0 and c_val <= 0.0:
                continue

            delta = c_val - b_val
            delta_pct = (delta / b_val * 100.0) if b_val > 0.0 else (100.0 if c_val > 0 else 0.0)

            verdict = "OK"
            reason = ""
            if cat == "throughput":
                if b_val > 0 and (-delta_pct) > th.max_throughput_drop_pct:
                    verdict = "REGRESSION"
                    reason = f"throughput dropped {-delta_pct:.1f}% (limit {th.max_throughput_drop_pct:.1f}%)"
                elif delta_pct >= 5.0:
                    verdict = "IMPROVED"
            elif cat == "latency":
                if delta > th.latency_noise_floor_ms and delta_pct > th.max_latency_increase_pct:
                    verdict = "REGRESSION"
                    reason = (
                        f"latency increased +{delta_pct:.1f}% (+{delta:.2f} ms; "
                        f"limit +{th.max_latency_increase_pct:.1f}% & >{th.latency_noise_floor_ms} ms)"
                    )
                elif (-delta) > th.latency_noise_floor_ms and (-delta_pct) >= 10.0:
                    verdict = "IMPROVED"
            elif cat == "rto":
                if delta > th.max_rto_increase_ms and delta_pct > th.max_rto_increase_pct:
                    verdict = "REGRESSION"
                    reason = (
                        f"RTO increased +{delta:.1f} ms (+{delta_pct:.1f}%; "
                        f"limit +{th.max_rto_increase_ms:.0f} ms & +{th.max_rto_increase_pct:.1f}%)"
                    )
                elif (-delta) > th.max_rto_increase_ms and (-delta_pct) >= 10.0:
                    verdict = "IMPROVED"
            elif cat == "memory":
                noise = th.vma_noise_floor if mname == "max_vma_count" else th.memory_rss_noise_floor_gib
                if delta > noise and delta_pct > th.max_memory_increase_pct:
                    verdict = "REGRESSION"
                    reason = f"resource footprint grew +{delta_pct:.1f}% (limit +{th.max_memory_increase_pct:.1f}%)"
                elif (-delta) > noise and (-delta_pct) >= 10.0:
                    verdict = "IMPROVED"

            md = MetricDelta(
                suite=suite,
                backend=backend,
                case_id=cid,
                metric=mname,
                category=cat,
                baseline=b_val,
                candidate=c_val,
                delta=delta,
                delta_pct=delta_pct,
                verdict=verdict,
                reason=reason,
            )
            res.all_deltas.append(md)
            if verdict == "REGRESSION":
                res.performance_regressions.append(md)
            elif verdict == "IMPROVED":
                res.improvements.append(md)

    return res


def _fmt_num(val: float | int | None, suffix: str = "", digits: int = 1) -> str:
    if val is None:
        return "—"
    if isinstance(val, int) or (isinstance(val, float) and val.is_integer() and digits == 0):
        return f"{int(val):,}{suffix}"
    return f"{val:,.{digits}f}{suffix}"


def render_run_markdown(run_doc: dict[str, Any]) -> str:
    """Render a human-readable ``report.md`` matching ``docs/testing/`` tables."""
    s = run_doc.get("summary", {})
    dirty = " (dirty)" if run_doc.get("git_dirty") else ""
    lines: list[str] = [
        f"# Lake Stream Cluster Test Report — `{run_doc.get('cluster_name', '')}`",
        "",
        "## Run Metadata",
        "",
        f"- **Timestamp (UTC):** `{run_doc.get('timestamp_utc', '')}`",
        f"- **Git Revision:** `{run_doc.get('git_sha', 'unknown')}` on `{run_doc.get('git_branch', 'unknown')}`{dirty}",
        f"- **Cluster:** `{run_doc.get('cluster_name', '')}` ({run_doc.get('cluster_description', '')})",
        f"- **Metadata Backend:** `{run_doc.get('backend', '')}`",
        f"- **Total Duration:** `{run_doc.get('duration_s', 0):.1f} s`",
        f"- **Dry Run:** `{run_doc.get('dry_run', False)}`",
        "",
        "### Hosts",
        "",
        "| Name | SSH Host | Advertise IP | Roles | Fault Domain |",
        "|---|---|---|---|---|",
    ]
    for h in run_doc.get("hosts", []):
        fd = "/".join(x for x in (h.get("availability_zone"), h.get("placement_group")) if x) or "—"
        lines.append(
            f"| `{h['name']}` | `{h['ssh_host']}` | `{h['advertise_ip']}` | "
            f"{', '.join(h.get('roles', []))} | {fd} |"
        )

    lines.extend([
        "",
        "## Executive Summary",
        "",
        f"- **Total Cases:** `{s.get('total', 0)}` | **PASS:** `{s.get('pass', 0)}` | "
        f"**FAIL:** `{s.get('fail', 0)}` | **ERROR:** `{s.get('error', 0)}` | **SKIP:** `{s.get('skip', 0)}`",
        "",
    ])

    failed_cases = [
        (suite["suite"], suite["backend"], c)
        for suite in run_doc.get("suites", [])
        for c in suite.get("cases", [])
        if c.get("status") in ("FAIL", "ERROR")
    ]
    if failed_cases:
        lines.append("### Failures & Errors")
        lines.append("")
        for sname, backend, c in failed_cases:
            err = c.get("error") or ", ".join(_case_invariant_violations(c)) or "failed assertions"
            lines.append(f"- **`{sname}/{backend}/{c['case_id']}`** (`{c['status']}`): {err}")
        lines.append("")

    # Per-suite tables matching docs/testing/*.md structure.
    for suite in run_doc.get("suites", []):
        sname = suite["suite"]
        backend = suite["backend"]
        cases = suite.get("cases", [])
        lines.append(f"## Suite: `{sname}` (`backend={backend}`, `{suite['status']}`)")
        lines.append("")

        if sname == "sla":
            lines.append(
                "| Case | RF | Mode | Primary Write RTO | Secondary Write RTO | Read RTO | "
                "Restart Gap | Write Errs | Verified ACKed | Missing / Corrupt / Gaps | Result |"
            )
            lines.append("|---|---:|---|---:|---:|---:|---:|---:|---:|---|---|")
            for c in cases:
                m = c.get("metrics", {})
                inv = c.get("invariants", {})
                d = c.get("details", {})
                p_rto = m.get("primary_write_rto_ms", m.get("primary_proactive_failover_ms", m.get("election_ms")))
                s_rto = m.get("secondary_write_rto_ms", m.get("secondary_proactive_failover_ms"))
                mode = d.get("mode", "—")
                storage_class = d.get("storage_class")
                if storage_class and storage_class != "s3":
                    mode = f"{mode}/{storage_class}"
                lines.append(
                    f"| **{c['case_id']}** | {d.get('rf', '—')} | {mode} | "
                    f"{_fmt_num(p_rto, ' ms', 0)} | {_fmt_num(s_rto, ' ms', 0)} | "
                    f"{_fmt_num(m.get('outage_read_rto_ms'), ' ms', 0)} | "
                    f"{_fmt_num(m.get('restart_write_gap_ms'), ' ms', 0)} | "
                    f"{inv.get('outage_write_errs', 0)} | "
                    f"{_fmt_num(inv.get('verified_acked'), '', 0)} | "
                    f"{inv.get('missing_acked', 0)} / {inv.get('corrupted', 0)} / {inv.get('offset_gaps', 0)} | "
                    f"**{c['status']}** |"
                )
        elif sname == "chaos":
            lines.append(
                "| Case | Phase | Verified ACKed | `max_zero_streak` | S3 Flushed | "
                "Live Read Recs | Peak RSS | Missing / Corrupt / Gaps | Result |"
            )
            lines.append("|---|---|---:|---:|---:|---:|---:|---|---|")
            for c in cases:
                m = c.get("metrics", {})
                inv = c.get("invariants", {})
                d = c.get("details", {})
                lines.append(
                    f"| **{c['case_id']}** | {d.get('phase', '—')} | "
                    f"{_fmt_num(m.get('verified_acked'), '', 0)} | "
                    f"{_fmt_num(m.get('max_zero_streak_s'), ' s', 0)} | "
                    f"{_fmt_num(m.get('flushed_extents'), '', 0)} / {_fmt_num(m.get('sealed_extents'), '', 0)} | "
                    f"{_fmt_num(m.get('live_ok_records'), '', 0)} | "
                    f"{_fmt_num(m.get('peak_rss_gib'), ' GiB', 2)} | "
                    f"{inv.get('missing_acked', 0)} / {inv.get('corrupted', 0)} / {inv.get('offset_gaps', 0)} | "
                    f"**{c['status']}** |"
                )
        elif sname == "density":
            lines.append(
                "| Case | RF | Streams | Create Time | Throughput (ops/s) | MB/s | "
                "Avg / p99 | Peak Arena | Peak RSS | Max VMAs | Result |"
            )
            lines.append("|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---|")
            for c in cases:
                m = c.get("metrics", {})
                d = c.get("details", {})
                lines.append(
                    f"| **{c['case_id']}** | {d.get('rf', '—')} | {_fmt_num(d.get('streams'), '', 0)} | "
                    f"{_fmt_num(m.get('create_elapsed_s'), ' s', 2)} | "
                    f"{_fmt_num(m.get('ops_s'), '', 0)} | {_fmt_num(m.get('mb_s'), '', 2)} | "
                    f"{_fmt_num(m.get('avg_ms'), ' ms', 2)} / {_fmt_num(m.get('p99_ms'), ' ms', 2)} | "
                    f"{_fmt_num(m.get('peak_arena_gib'), ' GiB', 2)} | "
                    f"{_fmt_num(m.get('peak_rss_gib'), ' GiB', 2)} | "
                    f"{_fmt_num(m.get('max_vma_count'), '', 0)} | **{c['status']}** |"
                )
        else:
            lines.append(
                "| Case | Kind | Throughput (ops/s) | MB/s | Avg | p99 | p99.9 | "
                "E2E p99 | Peak RSS | Result |"
            )
            lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---|")
            for c in cases:
                m = c.get("metrics", {})
                d = c.get("details", {})
                lines.append(
                    f"| **{c['case_id']}** | {d.get('kind', '—')} | "
                    f"{_fmt_num(m.get('ops_s'), '', 0)} | {_fmt_num(m.get('mb_s'), '', 2)} | "
                    f"{_fmt_num(m.get('avg_ms'), ' ms', 3)} | {_fmt_num(m.get('p99_ms'), ' ms', 3)} | "
                    f"{_fmt_num(m.get('p999_ms'), ' ms', 3)} | {_fmt_num(m.get('e2e_p99_ms'), ' ms', 2)} | "
                    f"{_fmt_num(m.get('peak_rss_gib'), ' GiB', 2)} | **{c['status']}** |"
                )
        lines.append("")

    return "\n".join(lines).rstrip() + "\n"


def render_comparison_markdown(comp: ComparisonResult) -> str:
    """Render a Markdown diff report comparing candidate vs. baseline."""
    b = comp.baseline_meta
    c = comp.candidate_meta
    verdict_label = (
        "FAIL (Functional Regression)"
        if comp.exit_code == EXIT_FUNCTIONAL_REGRESSION
        else (
            "FAIL (Performance Regression)"
            if comp.exit_code == EXIT_PERFORMANCE_REGRESSION
            else "PASS"
        )
    )
    lines: list[str] = [
        "# Lake Stream Cluster Test Comparison Report",
        "",
        f"- **Verdict:** **{verdict_label}** (exit code `{comp.exit_code}`)",
        f"- **Baseline:** `{b.get('git_sha')}` (`{b.get('git_branch')}`, `{b.get('timestamp_utc')}`, cluster `{b.get('cluster_name')}`)",
        f"- **Candidate:** `{c.get('git_sha')}` (`{c.get('git_branch')}`, `{c.get('timestamp_utc')}`, cluster `{c.get('cluster_name')}`)",
        f"- **Functional Regressions:** `{len(comp.functional_regressions)}` | "
        f"**Performance Regressions:** `{len(comp.performance_regressions)}` | "
        f"**Improvements:** `{len(comp.improvements)}`",
        "",
    ]

    if comp.functional_regressions:
        lines.append("## Functional Regressions (Hard Fail)")
        lines.append("")
        for item in comp.functional_regressions:
            extra = f" — `{item['error']}`" if item.get("error") else ""
            lines.append(f"- **`{item['case']}`**: {item['reason']}{extra}")
        lines.append("")

    if comp.performance_regressions:
        lines.append("## Performance / RTO / Resource Regressions")
        lines.append("")
        lines.append("| Case | Metric | Baseline | Candidate | Delta | Reason |")
        lines.append("|---|---|---:|---:|---:|---|")
        for d in comp.performance_regressions:
            lines.append(
                f"| `{d.suite}/{d.backend}/{d.case_id}` | `{d.metric}` | "
                f"{d.baseline:.3f} | {d.candidate:.3f} | {d.delta_pct:+.1f}% | {d.reason} |"
            )
        lines.append("")

    if comp.improvements:
        lines.append("## Notable Improvements")
        lines.append("")
        lines.append("| Case | Metric | Baseline | Candidate | Delta |")
        lines.append("|---|---|---:|---:|---:|")
        for d in comp.improvements:
            lines.append(
                f"| `{d.suite}/{d.backend}/{d.case_id}` | `{d.metric}` | "
                f"{d.baseline:.3f} | {d.candidate:.3f} | {d.delta_pct:+.1f}% |"
            )
        lines.append("")

    if comp.all_deltas:
        lines.append("## All Compared Metrics")
        lines.append("")
        lines.append("| Case | Metric | Category | Baseline | Candidate | Delta | Verdict |")
        lines.append("|---|---|---|---:|---:|---:|---|")
        for d in comp.all_deltas:
            lines.append(
                f"| `{d.suite}/{d.backend}/{d.case_id}` | `{d.metric}` | {d.category} | "
                f"{d.baseline:.3f} | {d.candidate:.3f} | {d.delta_pct:+.1f}% | **{d.verdict}** |"
            )
        lines.append("")

    if comp.new_cases:
        lines.append("## New Cases (Not in Baseline)")
        lines.append("")
        for label in comp.new_cases:
            lines.append(f"- `{label}`")
        lines.append("")

    if comp.missing_cases:
        lines.append("## Missing Cases (Present in Baseline Only)")
        lines.append("")
        for label in comp.missing_cases:
            lines.append(f"- `{label}`")
        lines.append("")

    return "\n".join(lines).rstrip() + "\n"


def write_run_artifacts(out_dir: Path, run_doc: dict[str, Any]) -> tuple[Path, Path]:
    """Write ``results.json`` and ``report.md`` into ``out_dir``."""
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / "results.json"
    md_path = out_dir / "report.md"
    json_path.write_text(json.dumps(run_doc, indent=2, sort_keys=False) + "\n", encoding="utf-8")
    md_path.write_text(render_run_markdown(run_doc), encoding="utf-8")
    return json_path, md_path


def write_comparison_artifacts(
    comp: ComparisonResult,
    *,
    md_path: Path | None = None,
    json_path: Path | None = None,
) -> None:
    if md_path is not None:
        md_path.parent.mkdir(parents=True, exist_ok=True)
        md_path.write_text(render_comparison_markdown(comp), encoding="utf-8")
    if json_path is not None:
        json_path.parent.mkdir(parents=True, exist_ok=True)
        json_path.write_text(json.dumps(comp.to_dict(), indent=2) + "\n", encoding="utf-8")


def load_run_json(path: str | Path) -> dict[str, Any]:
    p = Path(path)
    return json.loads(p.read_text(encoding="utf-8"))
