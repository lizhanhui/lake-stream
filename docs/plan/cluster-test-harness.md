# Reusable Multi-Host Python Test Harness & Regression Reporter

## Overview

All four verification suites documented in [docs/testing/](../testing/) (`sla`, `chaos`, `density`, `profiling`) already have Rust measurement drivers ([examples/failover_bench.rs](../../examples/failover_bench.rs), [examples/chaos_verify.rs](../../examples/chaos_verify.rs), [examples/stream_density_bench.rs](../../examples/stream_density_bench.rs), and `benches/*`), but running them repeatedly across Linux clusters (`root@{tx,tx2,tx3}.dev` or `mgr.cloud` + `en{1..4}.cloud`) currently requires manual SSH orchestration, config generation, fault injection, cleanup, and ad-hoc log scraping.

This plan builds a **zero-dependency Python 3 (3.11+ stdlib only)** orchestration and reporting package under `scripts/test_harness/` with a single CLI entrypoint `scripts/run_cluster_tests.py` supporting:

1. **Declarative cluster inventories (TOML)**: Describe arbitrary SSH topologies (co-located `tx/tx2/tx3.dev` or split `mgr.cloud` + `en1..4.cloud`), SSH user/port/NIC, AZ/PG fault domains, `mysql` vs `raft` StreamManager backends, and S3 endpoints (injecting credentials strictly from environment variables — never hardcoded).
2. **Local build + `rsync`/`scp` distribution**: Compile release binaries once locally (or reuse with `--skip-build`), distribute only required binaries to each host role, generate per-host TOML configs, and manage full daemon lifecycle + guaranteed `atexit`/signal teardown.
3. **Modular suite runners**: Run one case (`--suite sla --cases A1,A5`), one suite (`--suite chaos`), or all suites (`--suite all`), across `mysql`, `raft`, or `both` metadata backends.
4. **Structured reporting & regression gating**: Emit `results.json` + `report.md` per run and provide a `compare` subcommand (or `--baseline <prev.json>`) that computes metric deltas, flags functional regressions and threshold breaches, and exits non-zero on failure.

## Architecture

```mermaid
flowchart LR
    CLI["scripts/run_cluster_tests.py (run | compare | list | doctor)"] --> Inv["Cluster Inventory TOML (tomllib + env creds)"]
    CLI --> Builder["Local Cargo Builder + rsync/scp Deployer"]
    CLI --> Suites["Suite Runners (sla, chaos, density, profiling)"]
    Suites --> ClusterMgr["ClusterManager (SSH daemon lifecycle, clean DB/Raft/S3, health checks)"]
    Suites --> Metrics["Telemetry Collector (Prometheus /metrics + /proc/pid/maps)"]
    ClusterMgr --> Hosts["Target Linux Hosts (SSH: SM, EN, Broker, ChaosBlade)"]
    Suites --> Artifacts["Output Dir: results.json, report.md, raw logs"]
    Artifacts --> Comparator["Baseline Comparator (deltas, functional breaks, perf thresholds)"]
```

## 1. Package Layout

- `scripts/run_cluster_tests.py` — Executable CLI entrypoint (`run`, `compare`, `list`, `doctor`).
- `scripts/test_harness/__init__.py`
- `scripts/test_harness/inventory.py` — Parses cluster TOML inventories (`tomllib`), resolves SSH connection params, host roles (`stream_managers`, `extent_nodes`, `brokers`, `driver`), NIC interface, AZ/PG, and credential env-var names (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `MYSQL_PASSWORD` — fails fast if required env vars are missing; never uses default MinIO secrets).
- `scripts/test_harness/ssh.py` — Stdlib `subprocess` wrapper around `ssh`, `rsync`/`scp`, persistent `ControlMaster` multiplexing, remote background PID tracking, and remote command timeouts.
- `scripts/test_harness/cluster.py` — Remote cluster lifecycle:
  - Binary sync (`stream-manager`, `extent-node`, `lake-broker`, `lsctl`, and suite-specific example/bench binaries).
  - Config rendering (`stream-manager.toml`, `extent-node.toml`, `lake-broker.toml`) using current config keys (`controller_interval_ms`, `[rocksdb]`, `metadata_backend = "mysql" | "raft"`).
  - Per-case clean reset (MySQL `DROP/CREATE DATABASE`, Raft RocksDB dir wipe, S3 test prefix purge via `aws`/S3 helper or fresh namespace per run).
  - Startup readiness checks (`/healthz`, `/readyz`, `lsctl describe extent-node`), `atexit`/`SIGINT`/`SIGTERM` cleanup trap (kills daemons, destroys any active ChaosBlade UIDs, sends `SIGCONT` to frozen processes, unmounts disposable loop volumes).
- `scripts/test_harness/telemetry.py` — Scrapes Prometheus `GET /metrics` from `ExtentNode` (`:9811`) and `StreamManager` (`:9810`) using `urllib.request`, plus remote `/proc/<pid>/maps` VMA counts and RSS snapshots.
- `scripts/test_harness/suites/`:
  - `base.py` — Common `CaseResult` / `SuiteResult` dataclasses and status enums (`PASS`, `FAIL`, `SKIP`, `ERROR`).
  - `sla.py` — Orchestrates [examples/failover_bench.rs](../../examples/failover_bench.rs) for the 12-case matrix (`A1`–`A8`, `B1`–`B4`) on `mysql` and/or `raft` (plus 3-node Raft leader-kill election case): reads `FAILOVER_TOPO_FILE` / `FAILOVER_READY_FILE`, writes `<unix_ms> OUTAGE_START|RESTART_START|STOP` to `FAILOVER_PHASE_FILE`, triggers `SIGKILL`/`SIGTERM`/fast-restart on the victim host over SSH, and parses `STREAM_RESULT`, `IDLE_RESULT`, and `FAILOVER_BENCH_RESULT`.
  - `chaos.py` — Orchestrates [examples/chaos_verify.rs](../../examples/chaos_verify.rs) + remote `blade` (ChaosBlade) for all 20 scenarios (`D1`–`D5`, `P1`–`P3`, `F1`–`F3`, `C1`–`C3`, `K1`–`K3`, `S1`, `M1`, `R1`): enforces safety guardrails (never targets SSH port, mandatory `--timeout` on every `blade create`, tracks every UID for guaranteed `blade destroy` in `finally`/signal traps, isolates `K2` disk-fill on a disposable loop mount), and parses `READ_VERIFY` + `CHAOS_VERIFY_RESULT`.
  - `density.py` — Orchestrates [examples/stream_density_bench.rs](../../examples/stream_density_bench.rs) across uniform (`Exp1`–`Exp6`) and skewed (`S1`–`S5`) profiles with optional `taskset` CPU pinning and `max_memory_bytes`, parsing `DENSITY_SUMMARY` + interval latencies + Prometheus memory/extent/flush gauges + VMA counts.
  - `profiling.py` — Orchestrates release benchmarks (`store_append`, `pipeline_append`, `pipeline_append_cluster`, `concurrent_multi_stream_cluster`, `kafka_cluster`), parsing throughput (`ops/s`, `MB/s`), latency (`avg`, `p50`, `p99`, `p99.9`), errors, and S3 flushed counts.
- `scripts/test_harness/report.py` — Writes `results.json` (schema-versioned: `git_sha`, `git_branch`, `git_dirty`, `timestamp_utc`, `cluster_name`, `hosts`, `backend`, `suites -> cases -> metrics`), renders human-readable `report.md`, and implements `compare(baseline_json, candidate_json, thresholds)` producing `comparison.md` + `comparison.json`.
- `scripts/test_harness/clusters/`:
  - `tx-3node.example.toml` — Example inventory for co-located 3-host cluster (`root@{tx,tx2,tx3}.dev`).
  - `cloud-split.example.toml` — Example inventory for split control/data cluster (`mgr.cloud` + `en{1..4}.cloud`).
  - `.env.example` — Credential environment variable template with `CHANGE_ME_STRONG_SECRET` placeholders.

## 2. CLI Interface & Common Workflows

- **Pre-flight check (`doctor`)**: Verifies SSH connectivity, remote ports free, `blade` availability (for `chaos`), MySQL connectivity (for `mysql` backend), and S3 credentials env vars without mutating cluster state.
- **Run a single suite or subset of cases**:
  ```bash
  python3 scripts/run_cluster_tests.py run \
    --cluster scripts/test_harness/clusters/tx-3node.toml \
    --suite sla --backend both --cases A1,A3,A5 \
    --baseline artifacts/v0.24.0/results.json \
    --out artifacts/opt-stream-gate
  ```
- **Run all suites (pre-release validation)**:
  ```bash
  python3 scripts/run_cluster_tests.py run \
    --cluster scripts/test_harness/clusters/cloud-split.toml \
    --suite all --backend raft --out artifacts/release-candidate
  ```
- **Standalone comparison & regression gate**:
  ```bash
  python3 scripts/run_cluster_tests.py compare \
    artifacts/baseline/results.json artifacts/candidate/results.json \
    --max-throughput-drop-pct 10 \
    --max-latency-increase-pct 20 \
    --max-rto-increase-ms 25 \
    --out artifacts/candidate/diff.md
  ```

## 3. Report & Regression Detection Semantics

- **Functional regressions (always hard fail, exit code `2`)**:
  - Any case transitioning `PASS -> FAIL/ERROR`, or any RPO/integrity invariant failure (`missing_acked > 0`, `corrupted > 0`, `offset_gaps > 0`, `live_corrupt > 0`, active `outage_write_errs > 0`).
- **Performance regressions (configurable thresholds, exit code `3`)**:
  - Throughput (`ops_s`, `mb_s`) drop exceeding `--max-throughput-drop-pct` (default `10%`).
  - Latency (`p99_ms`, `p999_ms`, `base_p99_ms`) increase exceeding `--max-latency-increase-pct` (default `20%`, ignoring tiny `< 0.1 ms` noise).
  - Failover RTO (`outage_write_rto_ms`, `outage_read_rto_ms`, `proactive_failover_ms`) increase exceeding both percentage and absolute floor (`--max-rto-increase-ms`, default `25 ms`).
  - Resource footprint (`peak_rss_gib`, `max_vma_count`) growth exceeding `--max-memory-increase-pct` (default `20%`).
- **Markdown report (`report.md` & `diff.md`)**:
  - Metadata header (git SHA, branch, dirty status, cluster topology, metadata backend, runtime).
  - Executive summary (pass/fail/regression counts, broken cases, top performance deltas).
  - Per-suite tables matching the structure of [docs/testing/sla.md](../testing/sla.md), [docs/testing/chaos-testing.md](../testing/chaos-testing.md), [docs/testing/stream-density.md](../testing/stream-density.md), and [docs/testing/profiling-kafka-throughput.md](../testing/profiling-kafka-throughput.md) so release notes can copy directly from the generated report.

## 4. Verification Plan

- Add Python `unittest` suite under `scripts/test_harness/tests/` covering:
  - Inventory TOML parsing & validation (co-located 3-node and split `mgr` + `en1..4` topologies, missing-credential rejection, SSH-port ChaosBlade safety guardrails).
  - Output parsers against real sample outputs from `failover_bench`, `chaos_verify`, `stream_density_bench`, and `benches/*` + Prometheus `/metrics` text parsing.
  - Baseline comparator & regression threshold logic (functional break detection, perf regression flagging, noise-floor handling, Markdown rendering, exit codes).
  - Dry-run orchestration (`--dry-run`) verifying generated configs, SSH commands, and ChaosBlade safety flags without touching remote hosts.
- Run `python3 -m unittest discover -s scripts/test_harness/tests` and `python3 scripts/run_cluster_tests.py list` + `--dry-run` checks.
