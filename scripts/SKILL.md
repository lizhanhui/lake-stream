---
name: cluster-test-harness
description: >-
  Orchestrates multi-host Lake Stream cluster verification suites (sla, chaos,
  density, profiling) across Linux SSH host inventories and enforces baseline
  regression gates via scripts/run_cluster_tests.py. Use when running
  pre-release validation, failover/SLA benchmarks, ChaosBlade fault injection,
  stream density tests, performance profiling, or comparing cluster test
  reports across commits or refactors.
---

# Lake Stream Cluster Test Harness

Use `scripts/run_cluster_tests.py` (Python 3.11+ stdlib only, zero `pip` dependencies) to build release binaries locally, sync them over `rsync`/`scp`, orchestrate daemons and workloads over SSH, scrape Prometheus `/metrics` + `/proc/<pid>/maps`, emit `results.json` + `report.md`, and compare runs against a baseline.

## Safety & Security Invariants

Follow these rules on every invocation:

- **Never hardcode secrets in TOML inventories or command lines.** Inventories must reference credentials by env var name (`password_env`, `access_key_env`, `secret_key_env`). Literal secret keys (`mysql_password`, `aws_access_key_id`, etc.) and default MinIO credentials are rejected by `test_harness/inventory.py`.
- **Pass secrets via environment variables or a mode-`0600` `.env` file (`--env-file`).** Do not commit real `.env` or host-specific `*.toml` inventories containing production IPs.
- **Never bypass ChaosBlade guardrails.** `test_harness/suites/chaos.py` enforces mandatory bounded `--timeout`, forbids targeting any configured SSH port (plus port `22`), restricts `K2` `disk fill` to an isolated loop subdirectory with positive `--reserve`, and registers `atexit`/`SIGINT`/`SIGTERM` cleanup traps.
- **Check local disk space before building.** Set `CARGO_TARGET_DIR` and `TMPDIR` to a volume with free space (e.g. `/data/repo/lake-stream/target` and `/data/tmp`) if `/` is constrained.

## Standard Workflow

Track progress through these steps when executing cluster tests:

```
Task Progress:
- [ ] Step 1: Discover available suites and case IDs (`list`)
- [ ] Step 2: Select or author cluster inventory TOML + credential env
- [ ] Step 3: Verify config and host readiness (`doctor` + optional `--dry-run`)
- [ ] Step 4: Execute suite(s) (`run`) with `--out` (and optional `--baseline`)
- [ ] Step 5: Inspect `report.md`, `comparison.md`, and exit code; triage failures
```

### Step 1: Discover Suites and Case IDs

Execute:
```bash
python3 scripts/run_cluster_tests.py list --suite all
# Machine-readable JSON:
python3 scripts/run_cluster_tests.py list --suite sla --json
```

| Suite | Cases | Driver Binary | Key Metrics & Invariants |
|---|---|---|---|
| `sla` | `A1`–`A8`, `B1`–`B4`, `J1`–`J3`, `RAFT_ELECTION` | `examples/failover_bench` | Write/Read RTO, restart gap, proactive failover ms, `missing_acked=0`, `corrupted=0`, `offset_gaps=0`, active `outage_write_errs=0`. `J1`–`J3` are `JournalS3` power-loss RPO checks (`RF = 1, 2, 3`): `pre_kill_acked > 0` and every stream flushed |
| `chaos` | `D1`–`D5`, `P1`–`P3`, `F1`–`F3`, `C1`–`C3`, `K1`–`K3`, `S1`, `M1`, `R1` | `examples/chaos_verify` + `blade` | Verified ACKed records, `max_zero_streak_s`, S3 flushed count, live-read corruption `0`, RPO `0` |
| `density` | `EXP1`–`EXP6` (uniform), `S1`–`S5` (skewed) | `examples/stream_density_bench` | `ops_s`, `mb_s`, `p99_ms`, `peak_rss_gib`, `max_vma_count`, `arena_overshoot_bytes=0` |
| `profiling` | `STORE_APPEND`, `PIPELINE_LOOPBACK_*`, `PIPELINE_CLUSTER_*`, `MULTI_STREAM_*`, `KAFKA_*` | `benches/*` (`store_append`, `pipeline_append*`, `concurrent_multi_stream_cluster`, `kafka_cluster`) | `ops_s`, `mb_s`, `avg_ms`/`p99_ms`/`p999_ms`, Kafka `e2e_p99_ms`, `0` errors |

Backend auto-skip rules:
- `RAFT_ELECTION` runs on `raft` with `>= 3` `stream_manager` hosts; auto-skips otherwise.
- `J1`–`J3` run on both backends when the inventory has at least `RF` ExtentNodes. They enable a per-node journal ring (`{work_dir}/journal/{node_id}.ring`, wiped at case start and kept across restart) and `flush_interval_secs = 0`.
- `K3` (MySQL outage) and `PIPELINE_LOOPBACK_*` run on `mysql`; auto-skip on `raft`.
- `K2` requires `s3.k2_loop_host`, `k2_loop_endpoint`, and `k2_loop_dir` in the inventory; auto-skips otherwise.
- `KAFKA_*` requires at least one host with role `broker`; auto-skips otherwise.

### Step 2: Select or Author a Cluster Inventory

Start from the provided templates:
- Co-located 3-node cluster (`root@{tx,tx2,tx3}.dev`): [test_harness/clusters/tx-3node.example.toml](test_harness/clusters/tx-3node.example.toml)
- Split control/data/driver cluster (`mgr.cloud` + `en{1..4}.cloud` + `en5.cloud`): [test_harness/clusters/cloud-split.example.toml](test_harness/clusters/cloud-split.example.toml)
- Credential env template: [test_harness/clusters/.env.example](test_harness/clusters/.env.example)

Required fields per `[[hosts]]` entry: `name`, `ssh_host`, `advertise_ip`, `roles` (subset of `stream_manager`, `extent_node`, `broker`, `driver`). Optional per-host overrides include `ssh_user`, `ssh_port`, `ssh_key`, `nic`, `availability_zone`, `placement_group`, `work_dir`, `cpu_pin`, `worker_cores`, `max_memory_bytes`, `local_s3_endpoint`, and `blade_bin`.

### Step 3: Pre-Flight Check (`doctor` & `--dry-run`)

Always run `doctor` before mutating remote cluster state. It checks SSH reachability, port availability, `blade` availability (for `chaos`), and MySQL connectivity (for `mysql`) without starting daemons or resetting databases:

```bash
python3 scripts/run_cluster_tests.py doctor \
  --cluster scripts/test_harness/clusters/tx-3node.toml \
  --env-file scripts/test_harness/clusters/.env \
  --suite sla --backend both
```

Validate orchestration and generated report layout offline without touching remote hosts or running Cargo:

```bash
python3 scripts/run_cluster_tests.py run \
  --cluster scripts/test_harness/clusters/tx-3node.example.toml \
  --suite all --backend both --dry-run --out /data/tmp/dryrun-check
```

### Step 4: Execute Suites (`run`)

**Targeted regression check (fast iteration after a refactor):**
```bash
CARGO_TARGET_DIR=/data/repo/lake-stream/target TMPDIR=/data/tmp \
python3 scripts/run_cluster_tests.py run \
  --cluster scripts/test_harness/clusters/tx-3node.toml \
  --env-file scripts/test_harness/clusters/.env \
  --suite sla --backend both --cases A1,A3,A5 \
  --baseline artifacts/baseline/results.json \
  --out artifacts/candidate
```

**Re-run without recompiling (`--skip-build`) or shortened durations (`--duration-scale`):**
```bash
python3 scripts/run_cluster_tests.py run \
  --cluster scripts/test_harness/clusters/tx-3node.toml \
  --env-file scripts/test_harness/clusters/.env \
  --suite chaos --backend raft --cases D1,P1,P2,R1 \
  --skip-build --duration-scale 0.5 --out artifacts/chaos-smoke
```

**Full pre-release validation across all suites:**
```bash
python3 scripts/run_cluster_tests.py run \
  --cluster scripts/test_harness/clusters/cloud-split.toml \
  --env-file scripts/test_harness/clusters/.env \
  --suite all --backend raft --out artifacts/release-candidate
```

Note: `--cases` is valid only when selecting a single `--suite`.

### Step 5: Compare Reports & Interpret Exit Codes

Run standalone comparison between any two `results.json` artifacts:

```bash
python3 scripts/run_cluster_tests.py compare \
  artifacts/baseline/results.json \
  artifacts/candidate/results.json \
  --max-throughput-drop-pct 10 \
  --max-latency-increase-pct 20 \
  --max-rto-increase-pct 20 \
  --max-rto-increase-ms 25 \
  --max-memory-increase-pct 20 \
  --out artifacts/candidate/comparison.md \
  --json-out artifacts/candidate/comparison.json
```

| Exit Code | Meaning | Agent Action |
|---|---|---|
| `0` | All executed cases passed; no functional or performance regressions | Report summary from `report.md` / `comparison.md` |
| `1` | CLI usage, inventory validation, missing credential env, or `doctor` failure | Fix inventory/env/host prerequisite and re-run `doctor` |
| `2` | Functional failure or regression (`FAIL`/`ERROR`, `PASS -> FAIL`, or hard invariant breach: `missing_acked > 0`, `corrupted > 0`, `offset_gaps > 0`, `live_corrupt > 0`, active `outage_write_errs > 0`, `arena_overshoot_bytes > 0`) | Inspect `<out>/logs/<suite>-<backend>-<case>/` daemon & driver logs before proceeding |
| `3` | Performance, RTO, or memory regression exceeding thresholds (zero functional failures) | Inspect `comparison.md` deltas and verify whether regression is real or environment noise |

Noise-floor behavior: tiny latency increases `<= 0.1 ms` and RTO increases `<= --max-rto-increase-ms` (default `25 ms`) do not trigger exit code `3`.

## Output Artifacts Layout

Every `run` writes to `--out`:
- `results.json`: Schema-versioned (`schema_version = 1`) run record with git SHA/branch/dirty state, cluster metadata, per-case metrics, and invariants.
- `report.md`: Release-note-ready Markdown tables aligned with `docs/testing/*.md`.
- `comparison.md` & `comparison.json`: Emitted when `--baseline` is supplied.
- `logs/<suite>-<backend>-<case>/`: Downloaded `stream-manager`, `extent-node`, `lake-broker`, and benchmark driver logs for post-mortem debugging.

## Verifying Harness Changes

When modifying any module under `scripts/test_harness/`, run the stdlib unit test suite immediately:

```bash
TMPDIR=/data/tmp python3 -m unittest discover -s scripts/test_harness/tests -v
```

## Additional Resources

- Architecture and design specification: [../docs/plan/cluster-test-harness.md](../docs/plan/cluster-test-harness.md)
- Suite specifications: [../docs/testing/sla.md](../docs/testing/sla.md), [../docs/testing/chaos-testing.md](../docs/testing/chaos-testing.md), [../docs/testing/stream-density.md](../docs/testing/stream-density.md), [../docs/testing/profiling-kafka-throughput.md](../docs/testing/profiling-kafka-throughput.md)
