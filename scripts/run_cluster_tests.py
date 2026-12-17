#!/usr/bin/env python3
"""Reusable multi-host cluster test harness CLI for Lake Stream.

Subcommands:
- ``list``: List available test suites and individual cases.
- ``doctor``: Non-destructive pre-flight check (SSH, ports, blade, MySQL, creds).
- ``run``: Build (optional), deploy, execute suite(s), emit ``results.json`` +
  ``report.md``, and optionally diff against ``--baseline``.
- ``compare``: Compare two ``results.json`` runs and enforce regression gates.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Sequence

# Allow invoking as `python3 scripts/run_cluster_tests.py` from any working dir.
_SCRIPTS_DIR = Path(__file__).resolve().parent
_REPO_ROOT = _SCRIPTS_DIR.parent
if str(_SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS_DIR))

from test_harness.cluster import CargoBuilder, ClusterManager  # noqa: E402
from test_harness.inventory import (  # noqa: E402
    InventoryError,
    load_env_file,
    load_inventory,
)
from test_harness.report import (  # noqa: E402
    EXIT_FUNCTIONAL_REGRESSION,
    EXIT_OK,
    RegressionThresholds,
    build_run_document,
    compare_runs,
    load_run_json,
    render_comparison_markdown,
    run_has_functional_failures,
    write_comparison_artifacts,
    write_run_artifacts,
)
from test_harness.ssh import SshExecutor  # noqa: E402
from test_harness.suites import SUITE_CLASSES, SuiteResult  # noqa: E402


def _add_threshold_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--max-throughput-drop-pct",
        type=float,
        default=10.0,
        help="Max allowed throughput drop percentage before flagging regression (default: 10).",
    )
    parser.add_argument(
        "--max-latency-increase-pct",
        type=float,
        default=20.0,
        help="Max allowed latency increase percentage (default: 20).",
    )
    parser.add_argument(
        "--max-rto-increase-pct",
        type=float,
        default=20.0,
        help="Max allowed failover RTO increase percentage (default: 20).",
    )
    parser.add_argument(
        "--max-rto-increase-ms",
        type=float,
        default=25.0,
        help="Absolute failover RTO increase floor in ms (default: 25).",
    )
    parser.add_argument(
        "--max-memory-increase-pct",
        type=float,
        default=20.0,
        help="Max allowed RSS/VMA increase percentage (default: 20).",
    )


def _thresholds_from_args(args: argparse.Namespace) -> RegressionThresholds:
    return RegressionThresholds(
        max_throughput_drop_pct=args.max_throughput_drop_pct,
        max_latency_increase_pct=args.max_latency_increase_pct,
        max_rto_increase_pct=args.max_rto_increase_pct,
        max_rto_increase_ms=args.max_rto_increase_ms,
        max_memory_increase_pct=args.max_memory_increase_pct,
    )


def _resolve_suites(suite_arg: str) -> list[str]:
    if suite_arg == "all":
        return list(SUITE_CLASSES.keys())
    selected = [s.strip().lower() for s in suite_arg.split(",") if s.strip()]
    unknown = [s for s in selected if s not in SUITE_CLASSES]
    if unknown:
        raise ValueError(
            f"unknown suite(s): {', '.join(unknown)}; valid: {', '.join(SUITE_CLASSES)} or all"
        )
    return selected


def _resolve_backends(backend_arg: str, default_backend: str) -> list[str]:
    val = (backend_arg or default_backend).strip().lower()
    if val == "both":
        return ["mysql", "raft"]
    if val in ("mysql", "raft"):
        return [val]
    raise ValueError(f"invalid --backend '{val}' (expected: mysql, raft, both)")


def _merged_env(env_file: str | None) -> dict[str, str]:
    merged = dict(os.environ)
    if env_file:
        merged.update(load_env_file(env_file))
    return merged


def _cmd_list(args: argparse.Namespace) -> int:
    suites = _resolve_suites(args.suite)
    payload: dict[str, list[dict[str, object]]] = {}
    for sname in suites:
        cls = SUITE_CLASSES[sname]
        payload[sname] = [
            {
                "case_id": c.case_id,
                "description": c.description,
                "tags": list(c.tags),
            }
            for c in cls.list_cases()
        ]
    if args.json:
        print(json.dumps(payload, indent=2))
        return EXIT_OK

    for sname, cases in payload.items():
        print(f"[{sname}] ({len(cases)} cases)")
        for c in cases:
            tags = f" ({', '.join(c['tags'])})" if c["tags"] else ""
            print(f"  {c['case_id']:24s} {c['description']}{tags}")
        print()
    return EXIT_OK


def _cmd_doctor(args: argparse.Namespace) -> int:
    inv = load_inventory(args.cluster)
    suites = _resolve_suites(args.suite)
    backends = _resolve_backends(args.backend, inv.default_backend)
    require_mysql = "mysql" in backends or (
        "profiling" in suites and bool(inv.brokers())
    )
    creds = inv.resolve_credentials(
        _merged_env(args.env_file),
        require_mysql=require_mysql and not args.dry_run,
        require_s3=not args.dry_run,
    )
    ssh = SshExecutor(inv.ssh, dry_run=args.dry_run)
    mgr = ClusterManager(inv, ssh, creds, run_id="doctor")
    try:
        checks = mgr.doctor(
            backend=args.backend or inv.default_backend,
            suites=suites,
        )
    finally:
        ssh.close()

    all_ok = True
    for chk in checks:
        status = "OK" if chk["ok"] else "FAIL"
        if not chk["ok"]:
            all_ok = False
        print(f"  [{status:4s}] {chk['check']:30s} {chk['detail']}")
    return EXIT_OK if all_ok else 1


def _cmd_run(args: argparse.Namespace) -> int:
    inv = load_inventory(args.cluster)
    suites = _resolve_suites(args.suite)
    backends = _resolve_backends(args.backend, inv.default_backend)
    cases_filter = (
        [c.strip() for c in args.cases.split(",") if c.strip()] if args.cases else None
    )
    if cases_filter and len(suites) > 1:
        raise ValueError("--cases can only be used when running a single --suite")

    require_mysql = "mysql" in backends or (
        "profiling" in suites and bool(inv.brokers())
    )
    creds = inv.resolve_credentials(
        _merged_env(args.env_file),
        require_mysql=require_mysql and not args.dry_run,
        require_s3=not args.dry_run,
    )

    ts_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_dir = Path(args.out) if args.out else (_REPO_ROOT / "artifacts" / f"{inv.name}-{ts_tag}")
    out_dir.mkdir(parents=True, exist_ok=True)

    # Collect required binaries across all requested suites.
    req_bins: set[str] = set()
    req_examples: set[str] = set()
    req_benches: set[tuple[str | None, str]] = set()
    for sname in suites:
        cls = SUITE_CLASSES[sname]
        req_bins.update(cls.required_bins())
        req_examples.update(cls.required_examples())
        req_benches.update(cls.required_benches())

    target_dir = Path(inv.cargo_target_dir) if inv.cargo_target_dir else None
    builder = CargoBuilder(_REPO_ROOT, target_dir=target_dir, dry_run=args.dry_run)
    artifacts = builder.build(
        bins=req_bins,
        examples=req_examples,
        benches=req_benches,
        skip_build=args.skip_build,
    )

    ssh = SshExecutor(inv.ssh, dry_run=args.dry_run)
    mgr = ClusterManager(inv, ssh, creds, run_id=ts_tag)
    mgr.install_traps()

    t_start = time.monotonic()
    suite_results: list[SuiteResult] = []
    try:
        mgr.deploy_binaries(
            artifacts,
            driver_examples=req_examples,
            driver_benches=[b for _pkg, b in req_benches],
        )
        for backend in backends:
            for sname in suites:
                runner = SUITE_CLASSES[sname](
                    mgr,
                    out_dir,
                    duration_scale=args.duration_scale,
                )
                suite_results.append(runner.run(backend, selected_cases=cases_filter))
    finally:
        mgr.emergency_cleanup()

    run_doc = build_run_document(
        inv,
        suite_results,
        backend=args.backend or inv.default_backend,
        duration_s=time.monotonic() - t_start,
        repo_root=_REPO_ROOT,
        dry_run=args.dry_run,
    )
    json_path, md_path = write_run_artifacts(out_dir, run_doc)
    print(f"Wrote report artifacts:\n  JSON: {json_path}\n  MD:   {md_path}")

    if args.baseline:
        base_doc = load_run_json(args.baseline)
        comp = compare_runs(base_doc, run_doc, _thresholds_from_args(args))
        diff_md = out_dir / "comparison.md"
        diff_json = out_dir / "comparison.json"
        write_comparison_artifacts(comp, md_path=diff_md, json_path=diff_json)
        print(f"Wrote comparison artifacts:\n  JSON: {diff_json}\n  MD:   {diff_md}")
        return comp.exit_code

    return EXIT_FUNCTIONAL_REGRESSION if run_has_functional_failures(run_doc) else EXIT_OK


def _cmd_compare(args: argparse.Namespace) -> int:
    base_doc = load_run_json(args.baseline)
    cand_doc = load_run_json(args.candidate)
    comp = compare_runs(base_doc, cand_doc, _thresholds_from_args(args))

    md_path = Path(args.out) if args.out else None
    json_path = Path(args.json_out) if args.json_out else None
    if md_path or json_path:
        write_comparison_artifacts(comp, md_path=md_path, json_path=json_path)
    else:
        print(render_comparison_markdown(comp))
    return comp.exit_code


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="run_cluster_tests.py",
        description="Reusable multi-host cluster test harness & regression reporter for Lake Stream.",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging.")
    sub = parser.add_subparsers(dest="command", required=True)

    # list
    p_list = sub.add_parser("list", help="List available suites and test cases.")
    p_list.add_argument("--suite", default="all", help="Suite name (sla, chaos, density, profiling, all).")
    p_list.add_argument("--json", action="store_true", help="Output JSON.")
    p_list.set_defaults(func=_cmd_list)

    # doctor
    p_doc = sub.add_parser("doctor", help="Run non-destructive cluster pre-flight checks.")
    p_doc.add_argument("--cluster", required=True, help="Path to cluster TOML inventory.")
    p_doc.add_argument("--env-file", default=None, help="Optional dotenv file with credentials.")
    p_doc.add_argument("--suite", default="all", help="Suites to check prerequisites for.")
    p_doc.add_argument("--backend", default="", help="Metadata backend: mysql, raft, or both.")
    p_doc.add_argument("--dry-run", action="store_true", help="Simulate checks without SSH calls.")
    p_doc.set_defaults(func=_cmd_doctor)

    # run
    p_run = sub.add_parser("run", help="Build, deploy, run suites, and generate reports.")
    p_run.add_argument("--cluster", required=True, help="Path to cluster TOML inventory.")
    p_run.add_argument("--env-file", default=None, help="Optional dotenv file with credentials.")
    p_run.add_argument("--suite", default="all", help="Suite name(s) comma-separated or 'all'.")
    p_run.add_argument("--backend", default="", help="Metadata backend: mysql, raft, or both.")
    p_run.add_argument("--cases", default="", help="Comma-separated case IDs (single suite only).")
    p_run.add_argument("--out", default="", help="Output directory for results.json, report.md, logs.")
    p_run.add_argument("--baseline", default="", help="Optional baseline results.json for regression gate.")
    p_run.add_argument("--skip-build", action="store_true", help="Reuse existing local release binaries.")
    p_run.add_argument("--dry-run", action="store_true", help="Simulate orchestration without SSH/cargo.")
    p_run.add_argument(
        "--duration-scale",
        type=float,
        default=1.0,
        help="Scale factor for test durations (e.g. 0.5 for quick smoke runs; default: 1.0).",
    )
    _add_threshold_args(p_run)
    p_run.set_defaults(func=_cmd_run)

    # compare
    p_cmp = sub.add_parser("compare", help="Compare candidate results.json against a baseline.")
    p_cmp.add_argument("baseline", help="Baseline results.json path.")
    p_cmp.add_argument("candidate", help="Candidate results.json path.")
    p_cmp.add_argument("--out", default="", help="Optional output path for comparison Markdown.")
    p_cmp.add_argument("--json-out", default="", help="Optional output path for comparison JSON.")
    _add_threshold_args(p_cmp)
    p_cmp.set_defaults(func=_cmd_compare)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        return int(args.func(args))
    except (InventoryError, ValueError, FileNotFoundError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
