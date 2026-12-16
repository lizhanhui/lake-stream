# Kubernetes-Style Declarative Node Isolation & Single-Responsibility Controllers

## Overview

Today `UnisolateNode` is already declarative (`Draining -> Alive` + wake controller + return `NodeDetail`), whereas `IsolateNode` is an imperative hybrid: it blocks the RPC for up to 3-5 s running evacuation/S3-offload batches, does **not** persist `IsolateMode` (`Planned` vs `Panic`), duplicates drain logic between `isolate.rs` and `heartbeat_checker.rs`, and forces both `lsctl isolate --wait` and `ExtentNode::stop()` to re-send `IsolateNode` RPCs in loops to finish dense drains or preserve `Panic` intent across passes. Meanwhile, `heartbeat_checker.rs` has grown into a monolith handling node expiry, stream failover, node draining, degraded-RF re-expansion, sealed-only reopening, epoch-transition sweeps, stale S3 flushes, and metadata retention GC.

This plan unifies `IsolateNode`, `UnisolateNode`, `lsctl isolate`, and `ExtentNode::stop()` under a Kubernetes `kube-controller-manager`-style architecture:

1. **Single-responsibility controllers under `controller/`**: Replace `heartbeat_checker.rs` with a `controller/` module tree — `ControllerManager` (`mod.rs`), `NodeController` (`node_controller.rs`), `StreamController` (`stream_controller.rs`), and `GcController` (`gc_controller.rs`) — sharing one leader lease/renewal loop and per-pass `ReconcileContext`.
2. **Persisted desired drain intent**: Store `drain_mode: Option<IsolateMode>` (`None`, `Planned`, `Panic`) alongside `NodeState::Draining` in both MySQL and OpenRaft + RocksDB so `Planned`/`Panic` intent survives dense multi-pass drains, client disconnects, and SM leadership failovers.
3. **Pure declarative `IsolateNode` RPC**: `handle_isolate_node` only validates the target, persists `state = Draining` and `drain_mode = Some(mode)`, wakes `controller_wake().notify_one()`, and returns `NodeDetail` immediately.
4. **`NodeController` owns all node drain work**: Woken immediately by `controller_wake`, `NodeController` drives `Planned` evacuation, `Panic` `SealedOnly` durability seals for under-quorum streams, and `Panic`/dead-primary peer S3 offload, deleting the duplicated pass loop in `isolate.rs`.
5. **Unified status contract & pure watchers**: Unify `IsolateNodeResp` on `NodeDetail` (removing `IsolateNodeResult`), add `drain_mode` to `NodeDetail`, and make `lsctl isolate --wait` and `ExtentNode::stop()` pure `DescribeNode` status watchers.

## Architecture

```mermaid
flowchart LR
    CLI["lsctl isolate / unisolate"] -->|"IsolateNode(target, mode) / UnisolateNode(target)"| SMHandler["SM RPC Handlers (persist spec + wake)"]
    ENStop["ExtentNode::stop (SIGTERM)"] -->|"IsolateNode(self, Panic)"| SMHandler
    SMHandler -->|"commit state + drain_mode"| Meta["MetadataStore (MySQL / OpenRaft)"]
    SMHandler -.->|"controller_wake().notify_one()"| Mgr["ControllerManager (controller/mod.rs)"]
    Meta -->|"NodeDetail"| SMHandler

    subgraph controllers [Single-Responsibility Controllers]
        Mgr --> NodeCtrl["NodeController (expiry -> Dead, Planned/Panic drain, peer S3 offload)"]
        Mgr --> StreamCtrl["StreamController (failover, Epoch0/Pending sweep, re-expand, reopen)"]
        Mgr --> GcCtrl["GcController (stale S3 flush delegation, metadata retention GC)"]
    end

    NodeCtrl --> ENs["ExtentNodes"]
    StreamCtrl --> ENs
    GcCtrl --> ENs
    CLI -.->|"--wait: poll DescribeNode"| Meta
    ENStop -.->|"poll DescribeNode until drained"| Meta
```

## 1. Shared Types & Wire Protocol (`common`, `rpc`)

- **Extend `NodeDetail` & remove `IsolateNodeResult`** in [components/common/src/types.rs](../../components/common/src/types.rs):
  - Add `pub drain_mode: Option<IsolateMode>` to `NodeDetail` (`Some(Planned | Panic)` while `NodeState::Draining`, `None` otherwise).
  - Delete `IsolateNodeResult`.
- **Unify `IsolateNodeResp` on `NodeDetail`** in [components/rpc/flatbuffers/protocol.fbs](../../components/rpc/flatbuffers/protocol.fbs):
  - Add `has_drain_mode: bool = false;` and `drain_mode: IsolateMode = Planned;` to `table NodeDetail`.
  - Simplify `table IsolateNodeResp` to match `UnisolateNodeResp`:
    ```fbs
    table IsolateNodeResp {
        request_id: uint32;
        node: NodeDetail;
    }
    ```
- Update frame headers, codecs, and tests in:
  - [components/rpc/src/frame/header.rs](../../components/rpc/src/frame/header.rs) (`VariableHeader::IsolateNodeResp { request_id: u32, node: NodeDetail }`)
  - [components/rpc/src/frame/encode/cluster_and_admin.rs](../../components/rpc/src/frame/encode/cluster_and_admin.rs)
  - [components/rpc/src/frame/decode/cluster_and_admin.rs](../../components/rpc/src/frame/decode/cluster_and_admin.rs)
  - [components/rpc/src/frame/tests/discovery_and_admin.rs](../../components/rpc/src/frame/tests/discovery_and_admin.rs)

## 2. Metadata Layer (MySQL and OpenRaft + RocksDB)

- **Persist `drain_mode` on `node`**:
  - Add `drain_mode TINYINT UNSIGNED NULL DEFAULT NULL` to `node` in [components/stream-manager/migrations/V1__initial_schema.sql](../../components/stream-manager/migrations/V1__initial_schema.sql).
  - Add `has_drain_mode: bool` and `drain_mode: ubyte` to `StoredNode`, and `mode: ubyte` to `CmdMarkNodeDraining`, in [components/stream-manager/flatbuffers/sm_raft.fbs](../../components/stream-manager/flatbuffers/sm_raft.fbs).
  - Add `pub drain_mode: Option<IsolateMode>` to `NodeRow` ([components/stream-manager/src/metadata/types.rs](../../components/stream-manager/src/metadata/types.rs)) and `NodeRecord` ([components/stream-manager/src/metadata/raft/schema.rs](../../components/stream-manager/src/metadata/raft/schema.rs)) / `NodeRowWire` ([components/stream-manager/src/metadata/raft/types.rs](../../components/stream-manager/src/metadata/raft/types.rs)).
- **State transition invariants** in [components/stream-manager/src/metadata/mysql/nodes.rs](../../components/stream-manager/src/metadata/mysql/nodes.rs) and [components/stream-manager/src/metadata/raft/apply.rs](../../components/stream-manager/src/metadata/raft/apply.rs):
  - `mark_node_draining(node_id, mode: IsolateMode)`: transitions `Alive -> Draining` with `drain_mode = Some(mode)`; if already `Draining`, updates `drain_mode = Some(mode)` idempotently (enabling `Planned -> Panic` escalation or `Panic -> Planned` de-escalation).
  - `mark_node_alive_from_draining(node_id)` and `mark_node_dead(node_id)`: clear `drain_mode = None`.
  - `register_node_with_incarnation(...)`: preserves `state == Draining` **and** existing `drain_mode` on same-incarnation reconnect; clears `drain_mode = None` on fresh incarnation (`Alive`).
  - Populate `NodeDetail::drain_mode` in `describe_nodes` ([components/stream-manager/src/metadata/mysql/nodes.rs](../../components/stream-manager/src/metadata/mysql/nodes.rs) and [components/stream-manager/src/metadata/raft/queries.rs](../../components/stream-manager/src/metadata/raft/queries.rs)).
- **Expose draining-node metadata for the controller**:
  - Add `MetadataStore::get_draining_nodes() -> Result<Vec<NodeRow>, StorageError>` (MySQL + Raft) so `NodeController` knows every `Draining` node's `addr` and persisted `drain_mode` in one lookup.

## 3. StreamManager Handlers & Single-Responsibility Controllers (`controller/`)

- **Split `heartbeat_checker.rs` into `controller/`** (exported as `pub mod controller;` in [components/stream-manager/src/lib.rs](../../components/stream-manager/src/lib.rs)):
  - [components/stream-manager/src/controller/mod.rs](../../components/stream-manager/src/controller/mod.rs) (`ControllerManager`):
    - Owns leader election/lease renewal (`run_controller`, `reconcile_once`, `reconcile_once_with_lease`), `on_became_leader()`, startup reconciliation (`reconcile_on_startup_while`), `StreamManagerStore::controller_wake`, and `StreamManagerStore::transition_wake`.
    - Manages a dedicated leadership-fenced `StreamController::spawn_transition_loop` (started whenever holding leadership, including pre-acquired MySQL leases, and aborted immediately on leadership loss or shutdown) so `CreateStream` `Epoch(0)` placement and `Pending` transition sweeps are never head-of-line blocked behind slow blackhole failovers or drains.
    - Builds a shared per-pass `ReconcileContext` (`alive_nodes`, `alive_by_addr`, `probe_cache`, `lease_lost`) and invokes each sub-controller in deterministic order so expired nodes are always fenced before placement and reachability probes are cached across controllers:
      1. `NodeController::reconcile_liveness`
      2. `StreamController::reconcile_failures_and_transitions`
      3. `NodeController::reconcile_drains`
      4. `StreamController::reconcile_capacity`
      5. `GcController::reconcile_durability_and_gc`
    - Renames config key `heartbeat_check_interval_ms` to `controller_interval_ms` (`controllerIntervalMs` in Helm) for concept consistency.
  - [components/stream-manager/src/controller/node_controller.rs](../../components/stream-manager/src/controller/node_controller.rs) (`NodeController`):
    - `reconcile_liveness`: scans `get_expired_nodes()` and marks timed-out nodes `Dead`.
    - `reconcile_drains`: loads `draining_nodes = store.get_draining_nodes()?` (mapping `addr -> IsolateMode`, defaulting to `Planned`) and `get_active_streams_on_draining_nodes()?` (propagating list errors).
      - For streams with `cluster_alive_nodes >= rf_quorum`: applies `should_skip_draining_secondary_evacuation_verified` (Model 1 0-bump secondary skip) and evacuates via `seal_and_advance_epoch_planned`.
      - For streams with `cluster_alive_nodes < rf_quorum` and at least one live replica on a `Panic`-draining node: seals in place via `seal_only_for_panic`.
      - After evacuation batches, runs `offload_sealed_s3_extents_for_node(&node, mode)` for each `Draining` node (dead-primary DR flushes and `Panic` primary-to-secondary S3 offload).
  - [components/stream-manager/src/controller/stream_controller.rs](../../components/stream-manager/src/controller/stream_controller.rs) (`StreamController`):
    - `spawn_transition_loop`: dedicated leadership-fenced loop running `reconcile_sweep(16)` on `transition_wake` or `controller_interval_ms`.
    - `reconcile_failures_and_transitions`: drives `reconcile_sweep(16)` (`Epoch(0)` initial placement, `Pending` `RegisterExtent` retries, `Dead`/`Draining`/`Suspect` unready replacement, Phase 2 `SealCommit`, measuring stuck age from `created_age_ms` and propagating list errors) and fails over active streams with `!primary_alive || alive_count < epoch_quorum` (`seal_and_advance_epoch`).
    - `reconcile_capacity`: gently re-expands degraded epochs (`alive_count < configured_rf`, capped at `MAX_REEXPANSIONS_PER_TICK` onto reachable strictly-`Alive` nodes) and reopens `SealedOnly` streams (`get_streams_without_mutable_extent()?`, `should_reopen_sealed_only`) once `cluster_alive_nodes >= rf_quorum`.
  - [components/stream-manager/src/controller/gc_controller.rs](../../components/stream-manager/src/controller/gc_controller.rs) (`GcController`):
    - Drives `flush_stale_extents(flush_staleness_threshold_ms)` (`CARBON-016`) and periodic `prune_expired_metadata` (`CARBON-015`, tracking `last_gc_at`).
- **Declarative `handle_isolate_node`** in [components/stream-manager/src/isolate.rs](../../components/stream-manager/src/isolate.rs):
  - Resolve `target`, call `self.store.mark_node_draining(&resolved.node_id, mode).await`, call `self.controller_wake().notify_one()`, and return `IsolateNodeResp { request_id, node }` from `describe_nodes(Some(&resolved.node_id))` (mirroring `handle_unisolate_node`).
  - Delete `evacuate_active_streams_pass`, `EvacuationCounts`, `build_isolate_result`, `ISOLATE_BATCH_START_CUTOFF`, and `ISOLATE_PASS_BUDGET`.
  - Expose the shared helpers (`should_skip_draining_secondary_evacuation*`, `is_alive_peer_reachable_cached`, `seal_only_for_panic`, `offload_sealed_s3_extents_for_node`) for `NodeController`.
- **Drop special 12 s forward timeout for `IsolateNode`** in [components/stream-manager/src/router.rs](../../components/stream-manager/src/router.rs) (keep it only for `DeleteStream`, since `IsolateNode` is now a single metadata write).

## 4. Client SDK, `lsctl`, and `ExtentNode::stop()`

- **`NodeDetail` drain predicates** ([components/common/src/types.rs](../../components/common/src/types.rs)):
  - Add `NodeDetail::is_drain_complete()` (`state == Draining && active_primary_count == 0 && drain_safe`) shared by `lsctl` and `StreamClient::wait_node_drained`.
  - Add `NodeDetail::has_blocking_active_extents()` (`state == Draining && (active_primary_count > 0 || (active_secondary_count > 0 && !drain_safe))`) used by `ExtentNode::stop()` Step 1 so `RF=1` / `N=2, RF=2` `SIGTERM` does not stall waiting on its own Step 6 S3 upload or unrelated cluster-wide degraded streams.
- **`StreamClient`** ([components/client/src/stream_client/admin.rs](../../components/client/src/stream_client/admin.rs)):
  - Change `isolate_node(&self, target)` and `isolate_node_with_mode(&self, target, mode)` to return `Result<NodeDetail, StorageError>`.
  - Add `wait_node_drained(&self, node_id: &str, timeout: Duration, poll_interval: Duration) -> Result<NodeDetail, StorageError>` watching `describe_node(Some(node_id))` until `node.is_drain_complete()` (or aborting immediately if `Dead`/`Alive`).
- **`lsctl`** ([src/bin/lsctl.rs](../../src/bin/lsctl.rs)):
  - Remove `print_isolate_result` and `IsolateWaitJson`'s `IsolateNodeResult` dependency; render `NodeDetail` (including `Drain Mode: Planned | Panic | -`) consistently across `lsctl describe node`, `lsctl isolate`, and `lsctl unisolate`.
  - In `Commands::Isolate --wait`: remove the imperative re-issue loop (`active_client.isolate_node_with_mode(...)`) so `--wait` is strictly a read-only `DescribeNode` status watcher checking `NodeDetail::is_drain_complete()`.
- **`ExtentNode::stop()` & `StreamManagerClient`** ([components/extent-node/src/stream_manager_client.rs](../../components/extent-node/src/stream_manager_client.rs), [components/extent-node/src/lib.rs](../../components/extent-node/src/lib.rs)):
  - Change `isolate_self(&self, timeout)` to send `IsolateNode { target: node_id, mode: IsolateMode::Panic }` once and return `Option<NodeDetail>`.
  - Add `describe_self(&self, timeout) -> Result<Option<NodeDetail>, StorageError>` on `StreamManagerClient` (distinguishing `Ok(None)` on `UnknownNode` from `Err` on transient timeout/transport errors).
  - In `ExtentNode::stop()`: call `isolate_self` once; if `Some(detail)` and `detail.has_blocking_active_extents()`, poll `describe_self` (`20ms -> 100ms` capped backoff) until `!detail.has_blocking_active_extents()`, `Ok(None)`, `store.stream_epochs().is_empty()`, or `shutdown_isolate_timeout` expires (retrying transient `Err` rather than closing TCP ingress prematurely). Then proceed to `reject_new_seal_prepares()` as today.

## 5. Verification and Test Plan

- Update `IsolateNodeResp` / `NodeDetail` fixtures and call sites in:
  - [components/extent-node/src/store/tests/shutdown_and_failover.rs](../../components/extent-node/src/store/tests/shutdown_and_failover.rs)
  - [components/stream-manager/tests/raft_metadata_conformance.rs](../../components/stream-manager/tests/raft_metadata_conformance.rs) (verify `drain_mode` persistence, `Planned <-> Panic` update, and clearing on `Unisolate` / `Dead` / fresh incarnation)
  - [tests/node_isolation/graceful_drain_and_unisolate.rs](../../tests/node_isolation/graceful_drain_and_unisolate.rs)
  - [tests/node_isolation/panic_isolation_and_lsctl.rs](../../tests/node_isolation/panic_isolation_and_lsctl.rs)
  - [tests/node_isolation/quorum_and_reexpand.rs](../../tests/node_isolation/quorum_and_reexpand.rs)
  - [tests/node_isolation/seal_pruning_and_drain_safety.rs](../../tests/node_isolation/seal_pruning_and_drain_safety.rs)
  - [tests/node_isolation/sigterm_and_shutdown_durability.rs](../../tests/node_isolation/sigterm_and_shutdown_durability.rs)
  - [tests/raft_multi_sm_failover.rs](../../tests/raft_multi_sm_failover.rs)
  - [tests/kafka/idempotent_producer.rs](../../tests/kafka/idempotent_producer.rs)
- Add targeted regression tests verifying:
  - `IsolateNode(Planned)` and `IsolateNode(Panic)` return immediately with `NodeDetail { state: Draining, drain_mode: Some(mode), .. }`, and `NodeController` finishes evacuation / `Panic` `SealedOnly` + peer S3 offload without any second `IsolateNode` RPC.
  - Escalating `Planned -> Panic` on an already-`Draining` node persists `Panic` and triggers `SealedOnly` sealing on under-quorum streams.
  - `UnisolateNode` clears `drain_mode` back to `None` and triggers `StreamController`'s `ReexpandDegraded` / `ReopenSealedOnly`.
  - `lsctl isolate --wait` converges purely via `DescribeNode` polling.
- Run `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets`, `cargo test -p rpc -p client -p stream-manager -p extent-node`, `raft_multi_sm_failover`, and `node_isolation`.
