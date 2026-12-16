# StreamManager Per-Stream Sequential Serializer & Epoch Transition Simplification

## Overview

Under LakeStream's unified Single-Leader `StreamManager` (`SmRequestRouter`), only one Leader SM executes `StreamManagerStore` at a time. Today, however, concurrent tasks *inside* that single Leader (`SealStreamManager`, `HealReplica`, `CreateStream`, `DeleteStream`, `UpdateExtentImmutable`, `UpdateExtentFlushed`, `IsolateNode`, `heartbeat_checker`, `reconcile_sweep`, and `reconcile_on_startup`) still race on the same `StreamId`, forcing complex lease/CAS machinery (`ActivationState::Allocated` -> `Registering`, `claim_activation`, `REGISTERING_LEASE_MS`, `activation_version` CAS loops, and `5 ms` `Waiting` polls) and allowing races such as the `mark_extent_primary_ready` CAS miss.

This plan introduces a zero-idle-memory **per-`StreamId` sequential serializer (`StreamGate`)** so at most one mutating lifecycle operation executes per stream `M` at any time (with zero cross-stream Head-of-Line blocking), and then removes the now-redundant intra-SM concurrency machinery while preserving crash/failover durability.

## Architecture

```mermaid
flowchart LR
    RPC["Client / EN RPCs (Seal, HealReplica, Delete, UpdateExtent)"]
    BG["Background Drivers (heartbeat_checker, IsolateNode, reconcile_sweep, startup)"]
    Create["CreateStream"]
    ReadOnly["Read-Only Discovery (Describe, Seek, QueryOffset) & Node RPCs"]

    subgraph leaderSM [Leader StreamManagerStore]
        Gate["StreamGate (64-shard Weak Mutex map keyed by StreamId)"]
        Seq["Sequential Per-Stream Execution (at most 1 mutator per StreamId)"]
        Phase2["Detached Phase 2 SealCommit & DR FlushExtent"]
        Meta["MetadataStore (MySQL or OpenRaft + RocksDB)"]
    end

    RPC -->|"lock(stream_id)"| Gate
    BG -->|"lock(stream_id)"| Gate
    Create -->|"insert Pending then lock(stream_id)"| Gate
    Gate --> Seq
    Seq --> Meta
    Seq -.->|"spawn after Ready"| Phase2
    ReadOnly -->|"direct snapshot read"| Meta
```

## 1. Per-`StreamId` Sequential Serializer (`StreamGate`)

Add a lightweight `StreamGate` module in [components/stream-manager/src/store/stream_gate.rs](../../components/stream-manager/src/store/stream_gate.rs) and embed it on `StreamManagerStore` in [components/stream-manager/src/store.rs](../../components/stream-manager/src/store.rs):

- **Data structure:** Fixed array of 64 `parking_lot::Mutex<HashMap<StreamId, Weak<tokio::sync::Mutex<()>>>>` shards indexed by `stream_id.0 as usize & 63`.
- **Zero idle memory:** `acquire(stream_id) -> StreamPermit` upgrades an existing `Weak` or inserts a new `Arc<tokio::sync::Mutex<()>>`, awaits `lock_owned()`, and returns a `StreamPermit` holding the `OwnedMutexGuard`. When the last waiter drops its `Arc`, the map entry is pruned so 40,000 idle streams consume 0 bytes.
- **Non-blocking `try_acquire(stream_id) -> Option<StreamPermit>`:** Allows background `reconcile_sweep` to skip streams currently being actively driven by `create_stream` / `seal_and_advance_epoch` without blocking the sweep or racing with the creator.
- **No cross-stream HoL blocking:** Stream `M` hitting a `100 ms` `PRIMARY_SEAL_PROBE_TIMEOUT` or `1 s` `RegisterExtent` timeout never blocks any other stream `M' != M`.
- **Compile-time re-entrancy safety:** Only top-level public/handler entry points acquire `StreamGate::acquire(stream_id)`; internal helpers (`seal_and_advance_epoch_locked`, `drive_activation_locked`, `try_replace_unready_epoch_locked`, `ensure_epoch_primary_ready_locked`) take `&StreamPermit` by reference so nested re-locking cannot occur.

### Operation Routing

- **Serialized through `StreamGate::acquire(stream_id)`:**
  - `handle_seal_stream_manager` ([components/stream-manager/src/store/seal_advance.rs](../../components/stream-manager/src/store/seal_advance.rs))
  - `handle_heal_replica` ([components/stream-manager/src/store/heal_replica.rs](../../components/stream-manager/src/store/heal_replica.rs))
  - `handle_create_stream` registration & rollback phase ([components/stream-manager/src/store/node_and_stream_handlers.rs](../../components/stream-manager/src/store/node_and_stream_handlers.rs))
  - `handle_delete_stream` ([components/stream-manager/src/store/node_and_stream_handlers.rs](../../components/stream-manager/src/store/node_and_stream_handlers.rs))
  - `UpdateExtentImmutable` and `UpdateExtentFlushed` ([components/stream-manager/src/store/extent_updates_and_flush.rs](../../components/stream-manager/src/store/extent_updates_and_flush.rs))
  - `isolate_node` per-stream evacuation and `seal_only_for_panic` ([components/stream-manager/src/isolate.rs](../../components/stream-manager/src/isolate.rs))
  - `heartbeat_checker` per-stream proactive failover / drain / re-expand / reopen ([components/stream-manager/src/heartbeat_checker.rs](../../components/stream-manager/src/heartbeat_checker.rs))
  - `reconcile_sweep` per-row repair via `try_acquire` ([components/stream-manager/src/store/epoch_reconciler.rs](../../components/stream-manager/src/store/epoch_reconciler.rs))
  - `reconcile_on_startup_while` per-stream reconciliation ([components/stream-manager/src/store/startup_and_register.rs](../../components/stream-manager/src/store/startup_and_register.rs))
- **Bypass `StreamGate` (non-conflicting / read-only):**
  - Read-only discovery: `DescribeStream`, `DescribeExtent`, `Seek`, `SeekTimestamp`, `QueryOffset`, `DescribeTransitions` (consistent snapshots).
  - Node-level RPCs: `Connect`, `Heartbeat`, `Disconnect`, `DescribeNode`, `UnisolateNode`.
  - Cross-stream observability/GC: `UpdateExtentProgressBatch` (monotonic `GREATEST` offset update) and `prune_expired_metadata` (old `Flushed` prefix GC).
  - Detached Phase 2 `SealCommit` retries and DR `FlushExtent` sends (idempotent on already-sealed `prev_epoch`; only touch the `phase2` axis).

## 2. Simplify `epoch_transition` State Machine

With `StreamGate` guaranteeing single-writer per stream on the Leader SM, `epoch_transition` only needs to persist **crash/leadership-handoff recovery state**, not intra-SM locks or leases.

### Simplified `ActivationState`

In [components/stream-manager/src/metadata/types.rs](../../components/stream-manager/src/metadata/types.rs):

- Collapse `Allocated`, `Registering`, and `RegisterFailed` into a single non-terminal **`ActivationState::Pending`**:
  - `NotApplicable = 0` (`SealOnly` transitions)
  - `Pending = 1` (allocated, awaiting `RegisterExtent` ACKs from all replicas; `register_attempts` and `last_error` track retry count and last failure)
  - `Ready = 2` (terminal: all replicas ACKed `RegisterExtent`; epoch is visible to clients)
  - `Superseded = 3` (terminal: replaced by a newer epoch before becoming `Ready`)
- Legal activation transitions:
  - `Pending -> Ready` (after all replicas ACK `RegisterExtent`)
  - `Pending -> Superseded` (when replaced by a newer epoch on dead/draining replicas)
  - `Pending -> Pending` (record registration error & increment `register_attempts` on failure)
- Remove:
  - `ActivationState::Allocated`, `ActivationState::Registering`, `ActivationState::RegisterFailed`
  - `REGISTERING_LEASE_MS` (`1200 ms` lease expiry & grace-window polling)
  - `claim_activation` across `MetadataStore`, `MySqlMetadataBackend`, `RaftMetadataBackend`, `apply.rs`, and `sm_raft.fbs` (`CmdClaimActivation`)
  - `DriveOutcome::Waiting` and the `5 ms` busy-wait poll loop in `drive_activation`
  - Duplicate `*_claimed` vs. unclaimed method pairs on `MetadataStore` / MySQL / Raft — collapse back into a single `create_stream_with_initial_extent`, `bump_epoch_and_seal_allocate`, and `bump_epoch_if_unready` taking `initial_activation: InitialActivation` (`Pending` for production, `Ready` for pre-seeded test fixtures) and returning the created transition + `EpochBootstrap` atomically
  - `mark_extent_primary_ready` and `mark_extent_primary_ready_if_current` compatibility wrappers (zero production callers)
- Preserve:
  - `epoch = expected_epoch` atomic fence inside `bump_epoch_and_seal_allocate` and `bump_epoch_if_unready` (safety across SM crashes / MySQL lease handoffs)
  - `Phase2State` (`NotApplicable`, `Pending`, `Done`) and `complete_phase2` / `note_phase2_failure` (detached Phase 2 delivery)
  - `mark_ready_if_current` (guards `stream.epoch == row.epoch` inside the atomic TX/Raft apply for cross-crash safety) and `record_activation_failure` (replaces `fail_activation` to persist `last_error` and increment `register_attempts`)

### Simplification in `epoch_reconciler.rs`, `seal_advance.rs`, and `metrics.rs`

- In [components/stream-manager/src/store/epoch_reconciler.rs](../../components/stream-manager/src/store/epoch_reconciler.rs):
  - `drive_activation_locked(&self, _permit: &StreamPermit, row, reg_inputs: Option<RegInputs>, actor)`:
    1. If `row.activation == Ready | NotApplicable`: return `Activated(row)`.
    2. If `row.activation == Superseded`: return `Superseded(latest)`.
    3. Otherwise (`Pending`): run `RegisterExtent` (using in-memory `reg_inputs` if supplied, else loading from `MetadataStore`).
    4. On `Ok(())`: call `mark_ready_if_current(&row)` -> spawn Phase 2 -> return `Activated(ready_row)`.
    5. On `Err(e)`: call `record_activation_failure(&row, &e.to_string(), actor)` -> return `Failed(e)`.
  - `reconcile_sweep` uses `StreamGate::try_acquire(row.stream_id)` per row so it never interferes with or stalls behind an in-flight `create_stream` / `seal_and_advance_epoch`, and immediately repairs any `Pending` row whose creator crashed.
- In [components/stream-manager/src/store/seal_advance.rs](../../components/stream-manager/src/store/seal_advance.rs):
  - Remove the `within_grace` / `REGISTERING_LEASE_MS` branch: holding `StreamPermit` guarantees no in-flight registration is running on this Leader, so any `Pending` transition can be driven or replaced directly.
- In [components/stream-manager/src/metrics.rs](../../components/stream-manager/src/metrics.rs):
  - Collapse `epoch_transition_stuck_allocated`, `epoch_transition_stuck_registering`, and `epoch_transition_stuck_register_failed` into `epoch_transition_stuck_pending` (retaining `epoch_transition_stuck_phase2_pending`).

## 3. Eliminate Test-Side DB Races Structurally

Update all test callers that previously did two-step `create_stream_with_initial_extent(...)` + `mark_extent_primary_ready(...)` (which raced with live `reconcile_sweep` while the row was visible as unready):

- [tests/failover_and_readiness/proactive_failover_and_restart.rs](../../tests/failover_and_readiness/proactive_failover_and_restart.rs)
- [tests/failover_and_readiness/fallback_seal_and_slow_primary.rs](../../tests/failover_and_readiness/fallback_seal_and_slow_primary.rs)
- [tests/failover_and_readiness/read_consistency_and_commit.rs](../../tests/failover_and_readiness/read_consistency_and_commit.rs)
- [tests/failover_and_readiness/readiness_and_registration.rs](../../tests/failover_and_readiness/readiness_and_registration.rs)
- [tests/node_isolation/seal_pruning_and_drain_safety.rs](../../tests/node_isolation/seal_pruning_and_drain_safety.rs)
- [tests/node_isolation/sigterm_and_shutdown_durability.rs](../../tests/node_isolation/sigterm_and_shutdown_durability.rs)
- [tests/record_extent_flushed.rs](../../tests/record_extent_flushed.rs)
- [components/stream-manager/tests/raft_metadata_conformance.rs](../../components/stream-manager/tests/raft_metadata_conformance.rs)

Tests seeding a ready stream pass `InitialActivation::Ready` atomically, so `reconcile_sweep` never observes a half-initialized row. Tests specifically exercising sweep recovery seed `InitialActivation::Pending`.

## 4. Verification Plan

- Unit tests for `StreamGate`: mutual exclusion per `StreamId`, parallelism across distinct `StreamId`s, `try_acquire` skipping busy streams, and zero retained entries after permits drop.
- Full test suites:
  - `cargo test -p stream-manager` (including `raft_metadata_conformance`)
  - `cargo test --test failover_and_readiness -- --test-threads=1` (plus 10x loop on `proactive_failover_and_restart`)
  - `cargo test --test node_isolation -- --test-threads=1`
  - `cargo test --test multi_sm_failover` and `cargo test --test raft_multi_sm_failover`
  - `cargo test --test record_extent_flushed`
  - `cargo fmt --check` and `cargo clippy --workspace --all-targets -- -D warnings`
- Release rebuild + SLA verification on `tx.dev`/`tx2.dev`/`tx3.dev` (`A1`–`A4` on both MySQL and Raft) confirming no latency regression from `StreamGate`.
