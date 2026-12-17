# Parallelize `reconcile_sweep` & Batch-Balanced `Epoch(0)` Placement

## Overview

Live 3-host cluster runs via `scripts/run_cluster_tests.py` (`--suite density`) exposed a **6–9× regression in bulk `CreateStream` throughput** introduced when stream creation moved from concurrent RPC handlers into the declarative `StreamController` transition loop:

- `EXP1` (180 streams, MySQL): `0.27 s` → `1.98 s`
- `EXP2` (600 streams, MySQL): `1.02 s` → `6.92 s`
- `S2` (5,000 streams, MySQL): `93.98 s` (~53 streams/s)
- `EXP3` (10,000 streams, Raft): `291.21 s` (~34 streams/s vs `31.9 s` baseline), pushing early-created streams past `flush_interval_secs = 60` and triggering flush backpressure (`bp_sealed = 1,511`, `avg_ops` `173k` → `71.3k`)

**Root cause:** Unlike `reconcile_failures_and_transitions` and `reconcile_capacity` in [components/stream-manager/src/controller/stream_controller.rs](../../components/stream-manager/src/controller/stream_controller.rs) (which both fan out via `future::join_all`), `StreamManagerStore::reconcile_sweep` in [components/stream-manager/src/store/epoch_reconciler.rs](../../components/stream-manager/src/store/epoch_reconciler.rs) processes its page of transitions in a **sequential `for row in rows` loop** (`concurrency = 1`). Each `Epoch(0)` stream pays two sequential durable commits (`allocate_initial_extent` + `mark_ready_if_current`) plus `RegisterExtent` RPCs (~20–30 ms), preventing OpenRaft WAL group-commit and MySQL connection-pool pipelining.

## Architecture

```mermaid
flowchart LR
    List["list_non_terminal_transitions(32)"] --> Dedup["Deduplicate by stream_id (oldest row per stream)"]
    Dedup --> Split{"Epoch(0) Pending rows present?"}
    Split -->|Yes| Snap["1x get_allocation_snapshot() + in-memory Allocator::pick_from_snapshot (updates primary_counts)"]
    Split -->|No| Fanout
    Snap --> Fanout["future::join_all(reconcile_single_transition) across wave"]
    Fanout --> Raft["OpenRaft WAL group-commit / MySQL pool pipelining"]
    Fanout --> Wake["if full_page && repaired > 0: transition_wake().notify_one()"]
```

## 1. Snapshot-Based Balanced Batch Allocation

In [components/stream-manager/src/allocator.rs](../../components/stream-manager/src/allocator.rs):

- Add a synchronous, lock-free helper on `Allocator`:
  ```rust
  pub fn pick_from_snapshot(
      &self,
      snapshot: &mut AllocationSnapshot,
      desired: usize,
      min_count: usize,
      exclude_addrs: &[String],
  ) -> Result<Vec<NodeRow>, StorageError>
  ```
- Internally call `self.select_from_candidates_with_stats(snapshot.alive_nodes.clone(), &snapshot.node_metrics, &snapshot.primary_counts, desired, min_count, exclude_addrs)`.
- On `Ok(nodes)`, increment `*snapshot.primary_counts.entry(nodes[0].addr.clone()).or_insert(0) += 1` so subsequent picks in the same wave spread Primaries evenly across all `Alive` ExtentNodes instead of skewing an entire batch onto a single node.
- Keep `pick_nodes_excluding` delegating to the same core logic (zero duplication).

## 2. Concurrent Wave Execution in `reconcile_sweep`

In [components/stream-manager/src/store/epoch_reconciler.rs](../../components/stream-manager/src/store/epoch_reconciler.rs):

- Thread an optional `preselected_replicas: Option<Vec<(String, u8)>>` into `drive_activation_locked` (and a small private helper so existing callers like `seal_advance.rs`, `startup_and_register.rs`, and `ensure_epoch_ready` stay unchanged):
  - When `row.epoch == Epoch(0) && row.new_extent_id.is_none()`, use `preselected_replicas` if `Some(replicas)` (still reading `stream_row` to construct `StreamConfig`), otherwise fall back to `self.allocator.pick_nodes(rf, rf).await`.
- Extract the body of the `for row in rows` loop in `reconcile_sweep` into `async fn reconcile_single_transition(&self, row: EpochTransitionRow, preselected_replicas: Option<Vec<(String, u8)>>) -> bool`.
- Update `reconcile_sweep(&self, limit: u32)`:
  1. Fetch `rows = self.store.list_non_terminal_transitions(limit).await?` and compute stuck gauges identically to today.
  2. Filter `rows` to at most one row per `stream_id` (preserving oldest-first order) so two transitions for the same stream never contend on `StreamGate::try_acquire` in the same wave.
  3. Identify `Epoch(0)` `Pending` rows (`row.activation == ActivationState::Pending && row.epoch == Epoch(0) && row.new_extent_id.is_none()`). If any exist, fetch one `AllocationSnapshot` via `self.store.get_allocation_snapshot().await` and concurrently fetch their `StreamRow`s (for `replication_factor`) via `future::join_all`, then call `self.allocator.pick_from_snapshot(&mut snapshot, rf, rf, &[])` in-memory to assign each `Epoch(0)` row its balanced `Vec<(String, u8)>`. If snapshot fetch or an individual pick fails (e.g., insufficient Alive nodes), leave `preselected = None` so `drive_activation_locked` records the normal `placement_failed` transition event without aborting other rows in the wave.
  4. Execute `future::join_all` over all deduplicated rows calling `self.reconcile_single_transition(row, preselected)` and sum the `repaired` booleans.
  5. Preserve `if full_page && repaired > 0 { self.transition_wake().notify_one(); }` so large bursts drain back-to-back without waiting for the periodic tick.

## 3. Tune Transition Sweep Wave Size

In [components/stream-manager/src/controller/stream_controller.rs](../../components/stream-manager/src/controller/stream_controller.rs):

- Add `const TRANSITION_SWEEP_BATCH_SIZE: u32 = 32;` (matching default `mysql_max_connections = 32` and `DENSITY_CREATE_WORKERS = 32`, while giving OpenRaft 32 concurrent proposals per WAL group-commit wave).
- Replace hardcoded `reconcile_sweep(16)` in `StreamController::spawn_transition_loop` and `StreamController::reconcile_failures_and_transitions` with `reconcile_sweep(TRANSITION_SWEEP_BATCH_SIZE)`.

## 4. Verification Plan

1. **Unit tests:**
   - [components/stream-manager/src/allocator.rs](../../components/stream-manager/src/allocator.rs): Add test asserting `pick_from_snapshot` across 9 calls on 3 equal-load nodes produces exact `3 / 3 / 3` Primary distribution while preserving AZ/PG diversity.
   - [components/stream-manager/src/store/tests.rs](../../components/stream-manager/src/store/tests.rs): Add test declaring 24 `Epoch(0)` streams across 3 mock ExtentNodes and running a single `reconcile_sweep(32)`, asserting all 24 become `Ready` in one sweep with balanced `8 / 8 / 8` Primary placement.
2. **Workspace checks:**
   - `cargo fmt --check`, `cargo clippy --workspace --all-targets`, and `cargo test -p stream-manager` (plus `raft_multi_sm_failover` / `failover_and_readiness`).
3. **Live 3-host cluster A/B benchmark (`scripts/run_cluster_tests.py`):**
   - Rebuild release binaries and run `--suite density --backend mysql --cases EXP1,EXP2,EXP3,S2` and `--suite density --backend raft --cases EXP1,EXP2,EXP3`, verifying `EXP3` creation time drops from `291 s` back toward `<= 40 s` with `bp_sealed = 0` and balanced Primary distribution (`~3,333` per node).
   - Compare against `artifacts/tx-3node-density-mysql/results.json` using `scripts/run_cluster_tests.py compare` and run `--suite sla --backend both --cases A1,A2,A5,RAFT_ELECTION` to confirm zero failover regressions.
