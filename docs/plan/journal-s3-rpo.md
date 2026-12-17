# JournalS3 RPO = 0 Suites (`RF = 1, 2, 3`)

## Overview

The existing SLA matrix in [scripts/test_harness/suites/sla.py](../../scripts/test_harness/suites/sla.py) and [examples/failover_bench.rs](../../examples/failover_bench.rs) creates `StorageClass::S3` streams and kills one ExtentNode. That cannot prove the JournalS3 claim: acknowledged bytes survive loss of every ExtentNode's RAM before any S3 flush, including `RF = 1`.

In-process coverage already exists for `RF = 1` and `RF = 3` in [tests/journal_s3_durability.rs](../../tests/journal_s3_durability.rs) (`rf1_journals3_abrupt_crash_and_restart_recovers_all_acked_records_to_s3`, `rf3_journals3_full_cluster_power_loss_recovers_all_acked_records`). These new cases are the multi-host version of that procedure, plus the missing `RF = 2` case. StreamManager stays up (MySQL or Raft). Only ExtentNode RAM is discarded.

```mermaid
sequenceDiagram
    participant Bench as failover_bench
    participant SM as StreamManager
    participant ENs as ExtentNodes
    Bench->>SM: Create JournalS3 streams and ACK records
    Bench->>Bench: Assert every extent is still Mutable
    Note over ENs: SIGKILL all ENs, journal files kept
    ENs->>ENs: Restart, replay ring before Connect
    Bench->>SM: seal(initial epoch)
    SM->>ENs: Accept recovered_from_journal end offset
    ENs->>SM: Flush recovered extent to S3
    Bench->>SM: Read 0..max_acked, missing_acked must be 0
```

## Cases

Add three scenarios to `SLA_SCENARIOS` in [scripts/test_harness/suites/sla.py](../../scripts/test_harness/suites/sla.py):

- `J1` — `RF = 1`, `storage_class = journal_s3`, mode `power_loss`
- `J2` — `RF = 2`, same fault
- `J3` — `RF = 3`, same fault

Skip a case when the inventory has fewer ExtentNodes than its RF. Run on both `mysql` and `raft`. Pass when `failover_bench` prints `FAILOVER_BENCH_RESULT: PASS` and `missing_acked = 0`, `corrupted = 0`, `offset_gaps = 0`, `pre_kill_acked > 0`, and `flushed` extents cover every stream. Do not require `outage_write_errs = 0`; there is no writer during the outage. [scripts/test_harness/report.py](../../scripts/test_harness/report.py) already applies that write-error gate only when `details.mode == "active"`.

Workload: 3 streams, 128 records of 1 KiB each (under the bench's 4 MiB `min_capacity`). `flush_interval_secs = 0` disables time-based seal. Before the kill, the bench fails if any extent is already `Immutable` or `Flushed`, so a pass cannot be explained by an early S3 upload.

Heartbeat and controller intervals are 30s. SSH stops hosts one at a time; a 1s controller could seal a half-dead replica set and hide the journal path. The bench calls `StreamClient::seal` only after every ExtentNode is `Alive` again. Replay runs before `Connect` in [components/extent-node/src/lib.rs](../../components/extent-node/src/lib.rs), so the seal sees `recovered_from_journal`. `RF = 1` takes the primary fast path; `RF >= 2` falls back to the primary journal when every Secondary returns `UnknownStream` ([components/stream-manager/src/store/seal_resolution.rs](../../components/stream-manager/src/store/seal_resolution.rs)).

## Harness and bench

[examples/failover_bench.rs](../../examples/failover_bench.rs):

- `FAILOVER_STORAGE_CLASS` (`s3` default, `memory`, `journal_s3`) passed into `setup_streams`. Existing `active` / `idle` cases stay on `S3`.
- New `FAILOVER_MODE=power_loss`: append `FAILOVER_RECORDS`, assert extents are still `Mutable`, write the ready file, wait for `OUTAGE_START` then `RESTART_START`, seal each stream at its initial epoch (retry while nodes finish registration; an already-advanced epoch is success), wait until each pre-kill extent is `Flushed` with `s3_key` and `end_offset >= records`, append 5 post-recovery records, then the existing `verify_all_streams` read of `0..=max_acked`.
- Print `JOURNAL_RPO storage_class=... rf=... streams=... pre_kill_acked=... post_recovery_appends=...` before `VERIFY_SUMMARY`.

[scripts/test_harness/cluster.py](../../scripts/test_harness/cluster.py):

- `ClusterProfile.enable_journal` plus `journal_size_bytes` (64 MiB), `journal_io_depth`, `journal_max_batch_bytes`, `journal_direct_io`.
- When enabled, `render_extent_node_toml` writes `journal_path = "{work_dir}/journal/{node_id}.ring"` and the size fields. Default profiles omit `journal_path`, so `A*` / `B*` nodes stay journal-free.
- `start_cluster` deletes those ring files once per case. `restart_extent_node` keeps them so replay sees the pre-kill batches.

`SlaSuite._run_power_loss` starts that profile, runs the bench, writes `OUTAGE_START`, `SIGKILL`s every ExtentNode and waits until each pid is gone, restarts them all, waits until `lsctl describe extent-node` shows them `Alive`, writes `RESTART_START`, then parses the log. Dry-run still returns `PASS` without sleeping on `is_pid_alive`.

Parser and unit tests:

- `parse_failover_output` records `pre_kill_acked`.
- [scripts/test_harness/tests/test_inventory_and_configs.py](../../scripts/test_harness/tests/test_inventory_and_configs.py): default EN toml has no `journal_path`; a journal profile renders the ring path, `journal_size_bytes`, `journal_direct_io`, and `flush_interval_secs = 0`, with no S3 secrets.
- [scripts/test_harness/tests/test_parsers_and_telemetry.py](../../scripts/test_harness/tests/test_parsers_and_telemetry.py): parse a `JOURNAL_RPO` sample.
- `python3 -m unittest discover -s scripts/test_harness/tests` and a `--dry-run` of `--suite sla --cases J1,J2,J3`.

Update the suite table in [scripts/SKILL.md](../../scripts/SKILL.md) so `sla` lists `J1`–`J3`.

## Docs

In [docs/testing/sla.md](../testing/sla.md):

- Section 1.1: RPO goal rows for `JournalS3` at `RF = 1` and for simultaneous ExtentNode power loss at `RF = 2` and `RF = 3` (0 acknowledged records; journal replay plus S3 flush after seal). Keep the existing `S3` / `Memory` rows.
- Note that JournalS3 full data-plane reboot is the seal path where Secondaries answer `UnknownStream` and the Primary answer is `recovered_from_journal`.
- New section 6 describing `J1`–`J3`: fault, why `flush_interval_secs = 0` and the mutable-extent precheck, 30s heartbeat/controller, journal path under `work_dir` (wiped at case start, kept across restart), pass invariants, and the reproduce command:

```bash
python3 scripts/run_cluster_tests.py run \
  --cluster scripts/test_harness/clusters/tx-3node.toml \
  --env-file scripts/test_harness/clusters/.env \
  --suite sla --backend both --cases J1,J2,J3 \
  --out artifacts/journal-rpo
```

Do not invent measured pass counts. The section is the suite contract; numbers come from a later harness run. Add a checklist item that zero-RPO workloads, including `RF = 1`, use `storage-class=JournalS3` on `journal_enabled` ExtentNodes and are checked by `J1`–`J3`.
