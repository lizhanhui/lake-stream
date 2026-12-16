# Kubernetes-Style Declarative Stream Creation and Reconciliation

## Overview

Today `CreateStream` mixes desired-state creation with synchronous `pick_nodes` + `RegisterExtent` execution and compensating deletion (`CmdRollbackInitialCreation`), creating cross-leader handoff and intra-leader gate races whenever the background reconciler touches the same `Pending` row.

This plan aligns stream creation with Kubernetes controller semantics:

1. **Pure declarative `CreateStream`**: `StreamManager` validates request bounds, commits the desired `Stream` spec at `Epoch(0)` with a `Pending` initial `Advance` transition (`new_extent_id = None`), triggers an immediate asynchronous reconcile on the Leader, and returns `CreateStreamResp { request_id, stream_id }` right away.
2. **Zero creation rollback**: `CmdRollbackInitialCreation` and `rollback_initial_creation_if_pending` are removed completely. Once created, a stream owns its name until an explicit `DeleteStream`.
3. **Reconciler-owned placement and activation**: The reconciler places `Epoch(0)` streams via `allocator.pick_nodes(rf, rf)`, atomically allocates `Epoch(1)` + `ExtentId(1)` + `stream_replica` rows (`allocate_initial_extent`), drives `RegisterExtent` to all replicas, and replaces `Dead`, `Draining`, or `Suspect` placements onto healthy peers.
4. **Pure async client SDK + lazy data-plane readiness**: Both `StreamClient::create_stream*` and `ClusterClient::create_stream*` return `Result<StreamId, StorageError>` immediately; data-plane operations (`append`, `open`, `read`) and explicit `wait_stream_ready` helpers await initial readiness when a stream exists with `0` ready extents.

## Lifecycle State Machine

```mermaid
stateDiagram-v2
    [*] --> Epoch0_Pending: "CreateStream commits spec (Epoch 0)"
    Epoch0_Pending --> Epoch0_Pending: "fewer than RF Alive nodes (record placement_failed)"
    Epoch0_Pending --> Epoch1_Pending: "allocate_initial_extent (supersede Epoch 0)"
    Epoch1_Pending --> Epoch1_Pending: "RegisterExtent error (mark suspect)"
    Epoch1_Pending --> EpochN_Pending: "replace Dead, Draining, or Suspect replica"
    Epoch1_Pending --> Ready: "all replicas ACK RegisterExtent"
    EpochN_Pending --> Ready: "all replicas ACK RegisterExtent"
    Ready --> [*]
```

## 1. Wire Protocol (`rpc`)

- Simplify `CreateStreamResp` in [components/rpc/flatbuffers/protocol.fbs](../../components/rpc/flatbuffers/protocol.fbs) to carry only `request_id` and `stream_id`:
  ```fbs
  table CreateStreamResp {
      request_id: uint32;
      stream_id: uint32;
  }
  ```
- Update `VariableHeader::CreateStreamResp` and frame codec/accessors/tests in:
  - [components/rpc/src/frame/header.rs](../../components/rpc/src/frame/header.rs)
  - [components/rpc/src/frame/mod.rs](../../components/rpc/src/frame/mod.rs) (remove `CreateStreamResp` from `extent_id()` and `epoch()`)
  - [components/rpc/src/frame/encode/data_and_seal.rs](../../components/rpc/src/frame/encode/data_and_seal.rs)
  - [components/rpc/src/frame/decode/data_and_seal.rs](../../components/rpc/src/frame/decode/data_and_seal.rs)
  - [components/rpc/src/frame/tests/lifecycle_and_replication.rs](../../components/rpc/src/frame/tests/lifecycle_and_replication.rs)

## 2. Metadata Layer (MySQL and Raft)

- **Remove rollback command and transactions**:
  - Delete `CmdRollbackInitialCreation` from [components/stream-manager/flatbuffers/sm_raft.fbs](../../components/stream-manager/flatbuffers/sm_raft.fbs), [components/stream-manager/src/metadata/raft/types.rs](../../components/stream-manager/src/metadata/raft/types.rs), and [components/stream-manager/src/metadata/raft/apply.rs](../../components/stream-manager/src/metadata/raft/apply.rs).
  - Delete `rollback_initial_creation_if_pending` from [components/stream-manager/src/metadata.rs](../../components/stream-manager/src/metadata.rs), [components/stream-manager/src/metadata/raft/mod.rs](../../components/stream-manager/src/metadata/raft/mod.rs), and [components/stream-manager/src/metadata/mysql/streams.rs](../../components/stream-manager/src/metadata/mysql/streams.rs).
- **Add declarative `create_stream` (`Epoch(0)`)**:
  - Default `stream.epoch` to `0` in [components/stream-manager/migrations/V1__initial_schema.sql](../../components/stream-manager/migrations/V1__initial_schema.sql).
  - Add `MetadataStore::create_stream(name, replication_factor, storage_class, timestamp_type, policy) -> Result<(StreamId, EpochTransitionRow), StorageError>`:
    - Inserts `stream` at `epoch = Epoch(0)`, `next_extent_id = 0` (`stream_sequence`), with no `extent` or `stream_replica` rows yet.
    - Inserts `(stream_id, Epoch(0), TransitionKind::Advance)` with `prev = None`, `new_extent_id = None`, `activation = ActivationState::Pending`, `phase2 = Phase2State::NotApplicable`, `actor = "create_stream"` (automatically indexed in MySQL `idx_sweep` and Raft `CF_TRANSITIONS_NON_TERMINAL`).
  - Retain `create_stream_with_initial_extent` for direct metadata seeding in existing seal/flush unit tests.
- **Add atomic `allocate_initial_extent(stream_id, nodes)` (`Epoch(0) -> Epoch(1)`)**:
  - Implement in [components/stream-manager/src/metadata/mysql/streams.rs](../../components/stream-manager/src/metadata/mysql/streams.rs) and via `CmdAllocateInitialExtent` in [components/stream-manager/flatbuffers/sm_raft.fbs](../../components/stream-manager/flatbuffers/sm_raft.fbs) + [components/stream-manager/src/metadata/raft/apply.rs](../../components/stream-manager/src/metadata/raft/apply.rs):
    - Fences on `stream.epoch == Epoch(0)` and `Epoch(0)` `Advance` transition `Pending` (`new_extent_id.is_none()`). If `stream.epoch > Epoch(0)`, returns `AlreadyAllocated(stream.epoch)` without mutating.
    - Marks `(stream_id, Epoch(0), Advance)` `ActivationState::Superseded` (`reason = "initial_extent_allocated"`).
    - Sets `stream.epoch = Epoch(1)`, `next_extent_id = 1`, inserts `ExtentId(1)` (`Mutable`, `start_offset = 0`), snapshots node `incarnation_id`s into `stream_replica` for `Epoch(1)`, and inserts `(stream_id, Epoch(1), Advance)` (`new_extent_id = Some(ExtentId(1))`, `Pending`, `Phase2State::NotApplicable`).
- **Protect `SealedOnly` and `DeleteStream` queries on unplaced / pending streams**:
  - Filter `s.epoch > 0` in `get_streams_without_mutable_extent` in [components/stream-manager/src/metadata/mysql/streams.rs](../../components/stream-manager/src/metadata/mysql/streams.rs) and [components/stream-manager/src/metadata/raft/queries.rs](../../components/stream-manager/src/metadata/raft/queries.rs) so `StreamController` never treats an unplaced `Epoch(0)` stream as `SealedOnly`.
  - Add `MetadataStore::get_stream_cleanup_targets(stream_id)` returning all flushed `s3_key`s across `extent` and all live (`Alive`/`Draining`, matching incarnation) `node_addr`s across `stream_replica` regardless of `Ready` state, so `DeleteStream` reclaims arenas on partially-registered `Pending` epochs and cleanly deletes `Epoch(0)` streams.

## 3. StreamManager Handlers and `StreamController` Transition Loop

- **Declarative `handle_create_stream`** in [components/stream-manager/src/store/node_and_stream_handlers.rs](../../components/stream-manager/src/store/node_and_stream_handlers.rs):
  - Validate `replication_factor >= 1` and extent capacity bounds.
  - Commit `self.store.create_stream(...)`.
  - Wake `StreamController`'s dedicated leadership-fenced transition loop via `self.transition_wake.notify_one()` (no per-RPC detached task).
  - Return `CreateStreamResp { request_id, stream_id }` without awaiting ExtentNode RPCs.
- **Unified `Epoch(0)` placement and suspect replacement in `StreamController` / reconciler** ([components/stream-manager/src/controller/stream_controller.rs](../../components/stream-manager/src/controller/stream_controller.rs), [components/stream-manager/src/store/epoch_reconciler.rs](../../components/stream-manager/src/store/epoch_reconciler.rs), & [components/stream-manager/src/store/startup_and_register.rs](../../components/stream-manager/src/store/startup_and_register.rs)):
  - Remove `recorded_failure` from `DriveOutcome::Failed`.
  - `StreamController::spawn_transition_loop` (started and aborted by `ControllerManager` strictly under leadership) runs `reconcile_sweep(16)` on `transition_wake` or `controller_interval_ms`, isolating `CreateStream` placement from slow blackhole failovers or drains in `NodeController` / `reconcile_failures`.
  - In `drive_activation_locked`: when `row.epoch == Epoch(0) && row.new_extent_id.is_none()`:
    1. Load `stream_row`; run `self.allocator.pick_nodes(rf, rf).await`. On error, call `record_activation_failure(row, ..., "placement_failed", actor)` and return `DriveOutcome::Failed`.
    2. Call `self.store.allocate_initial_extent(stream_id, &replicas).await?` (defensively superseding `Epoch(0)` on `AlreadyAllocated`) and immediately drive `Epoch(1)` registration (`register_epoch_replicas` + `mark_ready_if_current`) under the same `StreamPermit`.
  - In `reconcile_sweep`:
    - Measure stuck-transition age from `created_age_ms` (not `updated_age_secs`) so retry failures never reset the stuck gauge; propagate list errors via `?`.
    - Re-notify `transition_wake` when a full page (`rows.len() >= limit`) made progress (`repaired > 0`) so burst creations drain immediately without busy-spinning.
    - Skip the replica-liveness pre-check when `fresh.epoch == Epoch(0)` (`drive_activation_locked` handles initial placement).
    - For `fresh.epoch.0 >= 1`: in addition to `Draining` and `Dead` replicas, trigger `try_replace_unready_epoch_excluding_locked` (passing suspect replica addresses as `exclude_addrs`) when a replica is `Suspect` **and** `pick_nodes_excluding` yields a distinct non-suspect replica set, avoiding epoch churn when no healthy alternative exists.
  - In `seal_and_advance_epoch_locked` ([components/stream-manager/src/store/seal_advance.rs](../../components/stream-manager/src/store/seal_advance.rs)): if `current_epoch == Epoch(0) && ctx.active_extent.is_none()`, delegate directly to `ensure_epoch_ready_locked(permit, stream_id, Epoch(0))` and report `already_advanced: false`.
- **Event-driven wakeups and discovery semantics**:
  - In `handle_connect` ([components/stream-manager/src/store/node_and_stream_handlers.rs](../../components/stream-manager/src/store/node_and_stream_handlers.rs)) and `handle_unisolate_node` ([components/stream-manager/src/isolate.rs](../../components/stream-manager/src/isolate.rs)), wake both `controller_wake` and `transition_wake` so streams waiting at `Epoch(0)`/`Pending` schedule immediately when ExtentNodes join or return to `Alive`.
  - In `handle_describe_stream`: when `extents.is_empty()` on a `stream_id` lookup, check `self.store.get_stream(stream_id)` and return `ErrorCode::UnknownStream` if `None` (zero extra lookup when `!extents.is_empty()`). Thus `DescribeStreamResp { extents: [] }` unambiguously indicates an existing `Pending` stream.
  - In `handle_delete_stream`: replace `describe_stream_extents` with `get_stream_cleanup_targets`.

## 4. Client SDK and Broker Integration

- **`StreamClient`** ([components/client/src/stream_client/data.rs](../../components/client/src/stream_client/data.rs), [components/client/src/stream_client/admin.rs](../../components/client/src/stream_client/admin.rs)):
  - Change `create_stream` and `create_stream_with_timestamp_type` to return `Result<StreamId, StorageError>`.
  - Add `wait_stream_ready(&self, stream_id: StreamId) -> Result<(ExtentId, Epoch, String), StorageError>` (and `wait_stream_ready_with_timeout`) polling `describe_stream(stream_id, 1)` with capped backoff (`2ms -> 50ms`) while `Ok(extents)` is empty, failing immediately on `UnknownStream`.
  - Update `StreamClient::open` to handle `StreamAlreadyExists` races and `Pending` streams via `wait_stream_ready`.
- **`ClusterClient`** ([components/client/src/cluster/mod.rs](../../components/client/src/cluster/mod.rs), [components/client/src/cluster/admin.rs](../../components/client/src/cluster/admin.rs), [components/client/src/cluster/read.rs](../../components/client/src/cluster/read.rs)):
  - Change `create_stream` and `create_stream_with_timestamp_type` to return `Result<StreamId, StorageError>` immediately without blocking on readiness.
  - Add `wait_stream_ready` / `wait_stream_ready_with_timeout`.
  - Split route resolution into `try_refresh_route` (single non-blocking `DescribeStream`, used by `query_primary_offset` before falling back to `sm.query_offset`) and `refresh_route_wait_ready` (polls up to `request_timeout` while `DescribeStream` returns `Ok(empty)`, failing immediately on `UnknownStream`, used by `append*`, `open`, and cold `InvalidOffset` retry on uncached streams in `read_single_extent`).
  - Update `ClusterClient::describe_stream_by_name` to return `Ok(stream_id)` immediately (caching the route opportunistically if `extents` is already ready).
- **Broker Core**:
  - Update partition stream provisioning in [components/broker-core/src/catalog.rs](../../components/broker-core/src/catalog.rs).
  - Simplify `provision_atg_stream` in [components/broker-core/src/atg.rs](../../components/broker-core/src/atg.rs) to `create_stream_with_timestamp_type` falling back on `StreamAlreadyExists` to a single `describe_stream_by_name` call (deleting the 60-line rollback-race polling loop).

## 5. Verification and Test Plan

- Update `create_stream` return signatures across `tests/` and `examples/` (`client-example.rs`, `failover_bench.rs`, `chaos_verify.rs`, `stream_density_bench.rs`), using `wait_stream_ready` where raw `StreamClient` tests immediately target ExtentNodes by `(epoch, primary_addr)`.
- Update [tests/stream_management.rs](../../tests/stream_management.rs) for `UnknownStream` on `describe_stream(StreamId(99_999), 0)` vs `Ok([])` on an unplaced `Pending` stream.
- Replace rollback tests ([components/stream-manager/src/store/tests.rs](../../components/stream-manager/src/store/tests.rs), [tests/cluster_and_atomicity.rs](../../tests/cluster_and_atomicity.rs), [tests/record_extent_flushed.rs](../../tests/record_extent_flushed.rs)) and extend [components/stream-manager/tests/raft_metadata_conformance.rs](../../components/stream-manager/tests/raft_metadata_conformance.rs) to verify:
  - `CreateStream` with `0` Alive ExtentNodes succeeds at `Epoch(0)` (`Pending`, `placement_failed` visible via `DescribeTransitions`) and converges to `Epoch(1)` `Ready` immediately when ExtentNodes `Connect`.
  - `CreateStream` when an ExtentNode is unreachable keeps the stream reserved, marks the failed replica suspect, and reconciles onto healthy peers without rollback.
  - Multi-leader Raft handoff during `Pending` initial creation converges without deleting or duplicating streams.
  - `DeleteStream` on `Epoch(0)` and partially-registered `Pending` `Epoch(1)` streams cleans up ExtentNode arenas and metadata.
- Run `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets`, and the StreamManager, Raft conformance, client, and broker test suites.
