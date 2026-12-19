# Production readiness on a dedicated Linux farm

Use `scripts/run_cluster_tests.py` from the repository root. The `readiness` suite is opt-in and **not** part of `run --suite all`. Python selects the fault owner, controls processes via the existing SSH inventory, waits for observations, checks ranges and budgets, and writes normal harness reports. `scripts/readiness/probe.rs` runs on the driver for native client traffic and independent cold reads. See [the acceptance matrix](../plan/production-readiness.md#next-production-readiness-scenarios).

## Prerequisites and isolation

- Use disposable hosts, a private test network, free inventory ports and a dedicated object-store bucket. Do not run alongside a production cluster or another run on those ports. The harness starts and stops processes, resets test metadata and removes test journals between trials. It never reboots a host.
- The [three-node inventory](../../scripts/test_harness/clusters/tx-3node.example.toml) uses numeric IP addresses for SSH and advertised endpoints, port 36000. No resolver changes are needed. For other farms copy it, set Linux host IPs, roles, CPU assignments, data paths and ports. Provide at least three journal-enabled ExtentNodes and, for Raft, at least three managers. Use a Linux driver with access to the same bucket, `curl`, `awk`, `sha256sum`, and writable local storage on each node.
- Use Python 3.11+, SSH and the repository's Rust, FlatBuffers and RocksDB build prerequisites on the controller. Build for the hosts' architecture and libc. Each host also needs `python3` and Linux `/proc`. Dedicated builds use `--features fault-injection` and a build-scoped `LAKE_BUILD_TEST_HOOKS=1`. Only `fault_extent_node` and `fault_stream_manager` under `<target>/readiness/release/examples` install the controller. The harness maps these examples to the two daemon names in its disposable deployment. Rebuild once before using `--skip-build` after this change. Never deploy the examples as production releases.
- `readiness` is a suite name, not a Cargo feature. Normal `cargo build --all-features` compiles out hook arguments and actions. `fail` is a dev-dependency. The production binary entry points do not install a dispatcher, read fault configuration or open control sockets.
- Supply scoped `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` via the environment or a private `--env-file` using the inventory variable names. MySQL also requires `MYSQL_PASSWORD` and permission to create the disposable databases. Do not commit secrets. Each run has a distinct work subdirectory and database prefix. Retire leftover test directories, databases and object prefixes after collecting evidence according to your retention policy.

## Plan and execute

```bash
inventory=scripts/test_harness/clusters/tx-3node.example.toml
python3 scripts/run_cluster_tests.py list --suite readiness
python3 scripts/run_cluster_tests.py run --cluster "$inventory" --suite readiness \
  --backend both --dry-run --out artifacts/readiness-plan
```

Dry runs check selection and provisioning, do not contact hosts, and report `SKIP`, never evidence of a pass. Check prerequisites with `doctor --cluster "$inventory" --suite readiness --backend raft` before a live run. The following commands use environment credentials and explicitly opt into disruptive tests:

```bash
python3 scripts/run_cluster_tests.py run --cluster "$inventory" --suite readiness \
  --backend raft --dedicated-farm --cases P0-1,P0-2,P0-3,P0-4,P0-5 \
  --out artifacts/readiness-p0
python3 scripts/run_cluster_tests.py run --cluster "$inventory" --suite readiness \
  --backend both --dedicated-farm --cases P1-1,P1-2 --readiness-streams 20 \
  --out artifacts/readiness-load
python3 scripts/run_cluster_tests.py run --cluster "$inventory" --suite readiness \
  --backend raft --dedicated-farm --cases P1-3 --previous-en "$PREVIOUS_EN" \
  --out artifacts/readiness-upgrade
```

`PREVIOUS_EN` must be a trusted, compatible Linux `extent-node` executable on the controller. The runner checks distinct hashes and fresh journal-enabled registrations, not release provenance. The `v0.25.0` tag predates JournalS3 support. Omit `--cases` to select all eight, including the upgrade prerequisite. P0-3 is Raft-only. Normal `sla` cases J1–J3 remain separate.

## Evidence and interpretation

`results.json` and `report.md` summarize each backend. Inspect `logs/readiness-<backend>-<case>/<variant>/events.json` for the workload, matched fault markers, incarnation changes, expected offsets, metadata snapshots and observations. Treat a missing marker, missing metric or incomplete trial as no proof. A failing assertion in one variant does not suppress the next independent variant. An infrastructure error can stop the remaining variants of that case.

| Case | How the controller establishes the fault |
|---|---|
| P0-1 | Fail uploads before the first restart. Observe a failed upload and committed immutable data, then stop all nodes again. Check cold reads, released pins and the ability to resume without force repair. |
| P0-2 | Select two RF=1 streams on one owner. Require high occupancy and backpressure in a 4 MiB ring, then write through wraparound and verify both streams. |
| P0-3 | Hold rollover notifications and prove that the manager sees only E1. Arm the leader before rejoining the replicas, since automatic recovery can race the client. Stop the leader at the observed before/after transaction marker. Require a different leader, higher term, fenced stale writes and complete ACK ranges. |
| P0-4 | Reject a data write using a bad descriptor on `io_uring` or an invalid position on portable `pwrite`. Require the fatal I/O path, a failed direct append and recovery of every earlier ACK. At RF=3 the secondary watermark must reach the configured failing offset before the write fails. |
| P0-5 | Race 12 independent seal clients. Require all successful responses and retries to agree on one writable successor. For an epoch jump, `DescribeTransitions` must show only `Superseded` intermediate placements and one final `Ready` placement, all at the same boundary. Check the old route is fenced and append at the recovered boundary. |
| P1-1 | Delay uploads by 750 ms, then fail uploads, then recover. Require positive workload progress, bounded samples and cold reads. |
| P1-2 | Pace hot and warm idempotent writers at 5 and 120 ms respectively. Half the streams retain a quiet prefix. Stop the first hot primary and require failover, resumed writes and cold verification of every stream. |
| P1-3 | Replace one ExtentNode at a time, starting with the primary. Verify fresh registrations, epoch handoff, live reads, concurrent duplicate retries and cold payloads. This does not upgrade managers or brokers. |

The test examples use `fail` to arm and clear named points. Python sends bounded actions over SSH to a private Unix socket for the current role and PID. A separate controller thread handles requests. Hot paths publish in-memory observations and never poll files. Only the driver uses files for workload progress and stop signals. Runtime rules disappear on restart; P0-1 explicitly supplies an upload rule before the first replay. A missed condition fails the trial rather than counting as a hit.

For P0-4, `--readiness-fault-offset` sets the ACK prefix length and the failing offset (default 16, range 1–60 to keep the test within one extent). The secondary watermark condition comes from that same argument.

Faults simulate process loss or errors at storage boundaries, not electrical failure, media corruption or provider-wide outages. Journal occupancy measures the persisted checkpoint, so the drain check also observes the actual pin tracker rather than requiring immediate checkpoint writes.

P1 defaults are smoke budgets, not a production SLA: `--readiness-streams 10` (10–200 for P1-2), `--readiness-rss-mib 4096` and `--readiness-pending 128` per node, `--readiness-recovery-secs 60`, `--readiness-p99-ms 1000` and `--readiness-errors 10` per active stream. `--duration-scale` scales the default 12-second observation intervals. The traffic driver has a 900-second safety deadline. Keep the intervals and restart time within this limit. Use the separate density and profiling suites for large-scale performance qualification.
