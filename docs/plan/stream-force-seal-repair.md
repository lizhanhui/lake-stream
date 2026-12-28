# Stream Force-Seal & All-UnknownStream Recovery Plan

## Goals

- Keep normal failure recovery fail-closed whenever replicas are unreachable or partitioned so transient faults never silently truncate acknowledged data.
- Automatically recover `StorageClass::Memory` and `StorageClass::S3` streams when **every** replica of the epoch affirmatively returns `UnknownStream` (proving RAM was wiped across the entire replica set after full reboot, never a network partition). Keep `StorageClass::JournalS3` strictly fail-closed on automatic paths.
- Provide an operator `lsctl repair stream` command (single stream and `--all`, across `Memory`, `S3`, and `JournalS3`) that recovers stuck streams onto surviving ExtentNodes: zero-loss if quorum exists, best-effort from any surviving Secondary if below quorum, or truncated to the durable metadata floor when zero replicas survive.

## Recovery Decision Flow

```mermaid
flowchart TD
    Trigger["Seal Trigger"] --> Kind{"Path Type"}
    Kind -->|"Normal / StreamController"| Phase1["Phase 1: Primary + Secondary Quorum"]
    Kind -->|"lsctl repair --dry-run"| DryRun["Read-Only Metadata Inspection (no fencing)"]
    Kind -->|"lsctl repair --accept-data-loss"| RepairPhase1["Phase 1: Primary + Secondary Quorum"]

    Phase1 -->|"Quorum OK or JournalS3 Recovery"| ZeroLoss["Normal Zero-Loss Epoch Bump"]
    Phase1 -->|"No Quorum"| AllUnk{"Memory/S3 AND All Replicas UnknownStream?"}
    AllUnk -->|"Yes"| AutoFloor["Resolve Durable Metadata Floor (data_loss=true)"]
    AllUnk -->|"No"| FailClosed["Fail Closed (Insufficient Seal Quorum)"]

    RepairPhase1 -->|"Quorum OK"| RepZero["RepairedZeroLoss"]
    RepairPhase1 -->|"No Quorum"| AnySurv{">= 1 Surviving Secondary?"}
    AnySurv -->|"Yes"| BestSurv["Seal at Max Surviving Secondary + DR S3 Flush (RepairedFromSurvivor)"]
    AnySurv -->|"No"| ManualFloor["Resolve Durable Metadata Floor (RepairedFromMetadataFloor)"]

    AutoFloor --> Bump["Atomic Epoch Bump, Prune Lost Extents, Truncate producer_state"]
    BestSurv --> Bump
    ManualFloor --> Bump
```

## Detailed Changes

### 1. Durable Metadata Floor & Producer-State Safety
- Files: [components/stream-manager/src/metadata.rs](../../components/stream-manager/src/metadata.rs), [components/stream-manager/src/metadata/mysql/discovery.rs](../../components/stream-manager/src/metadata/mysql/discovery.rs), [components/stream-manager/src/metadata/raft/queries.rs](../../components/stream-manager/src/metadata/raft/queries.rs), [components/stream-manager/src/metadata/raft/mod.rs](../../components/stream-manager/src/metadata/raft/mod.rs)
- Add `get_epoch_durable_floor(stream_id, expected_epoch)` to both MySQL and Raft metadata backends:
  - Inspect all extents of `expected_epoch` plus `prior_epoch_floor`, `stream.trim_offset`, and `stream.producer_state`.
  - If `expected_epoch` has any non-empty `Flushed` extent (`end_offset > start_offset`), select the highest `(end_offset, extent_id)` `Flushed` extent as `(sealed_extent_id, sealed_start_offset, end_offset, first_ts, max_ts)`. Passing this `sealed_extent_id` into existing `bump_epoch_and_seal_allocate` causes `seal_epoch_extents_tx` ([components/stream-manager/src/metadata/mysql/extent_lifecycle.rs](../../components/stream-manager/src/metadata/mysql/extent_lifecycle.rs)) and Raft `seal_epoch_extents` ([components/stream-manager/src/metadata/raft/apply.rs](../../components/stream-manager/src/metadata/raft/apply.rs)) Step 3a to delete all higher-ID unflushed `Immutable`/`Mutable` extents (preventing offset holes and permanent S3 backpressure) and allocate the successor at `flushed_end`.
  - Otherwise (no non-empty `Flushed` extent in `expected_epoch`), select the lowest-`extent_id` extent in `expected_epoch` with `end_offset = start_offset.max(prior_epoch_floor).max(trim_offset)` and timestamps `(0, 0)`; Step 3a prunes higher-ID lost extents, Step 3b/3d collapses the lowest extent to an empty `Flushed` marker (`s3_key = NULL`), and Step 4 allocates the successor cleanly at the floor offset.
  - Truncate existing `stream.producer_state` via `truncate_producer_state_blob(blob, floor_offset)` and emit `ProducerStateUpdate::Replace(truncated)` so no idempotent-producer sequence entries remain above the truncated offset.
- Add a lightweight stuck-stream discovery helper (reusing `get_streams_with_mutable_extents_and_rf`, `get_streams_without_mutable_extent`, and `get_replicas_with_liveness`) for `RepairStream` bulk (`--all`) mode.

### 2. Automatic All-`UnknownStream` Recovery & Force-Seal Resolution
- Files: [components/stream-manager/src/store.rs](../../components/stream-manager/src/store.rs), [components/stream-manager/src/store/seal_resolution.rs](../../components/stream-manager/src/store/seal_resolution.rs), [components/stream-manager/src/store/seal_advance.rs](../../components/stream-manager/src/store/seal_advance.rs)
- Extend `SealResolution` with `data_loss: bool` and `resolution_source: SealResolutionSource` (`NormalQuorum`, `AutoAllUnknownStream`, `ManualSurvivor`, `ManualMetadataFloor`) and extend `SealMode` with `ForceRepair`.
- In `resolve_committed_offset_with_replicas` (pass `storage_class` and `allow_data_loss: bool`):
  - Track `primary_unknown_stream: bool` separately from transport/timeout failures, and treat `all_secondaries_unknown_stream` as vacuously `true` when `rf == 1` (`secondary_replicas.is_empty()`).
  - Do **not** include live nodes that affirmatively returned `UnknownStream` in `failed_addrs` when falling back on all-`UnknownStream`, so `N == RF` full-cluster reboots do not mark all healthy restarted nodes suspect or exclude them from replacement allocation.
  - **Auto path (`!allow_data_loss`)**: when quorum fails AND `!storage_class.uses_journal()` (`Memory` or `S3`) AND `primary_unknown_stream && all_secondaries_unknown_stream`, resolve via `get_epoch_durable_floor`, log a structured `warn!`, and proceed with epoch bump (`data_loss = true`). `StreamController` and client `sm.seal` inherit this automatically.
  - **Force-repair path (`allow_data_loss`)**: always try normal Phase 1 + Secondary quorum first (returning `RepairedZeroLoss` if quorum succeeds). Only when quorum fails:
    - If `>= 1` Secondary replied `Ok(reply)`, pick the highest `(extent_id, end_offset)` survivor with its reconciled predecessors and truncated `producer_state`, set `primary_lost_state = true` (triggering immediate DR S3 flush on `S3`/`JournalS3`), and mark `data_loss = true`.
    - If 0 replicas replied `Ok`, resolve via `get_epoch_durable_floor` (`primary_lost_state = false`, `data_loss = true`).
  - Record an explicit actor string (`"auto_seal_all_unknown_stream"` / `"repair_stream_force_seal"`) on the `epoch_transition` row so `lsctl describe transitions <stream>` preserves audit history.

### 3. Wire Protocol, SM Handler & Leader Forwarding
- Files: [components/common/src/types.rs](../../components/common/src/types.rs), [components/rpc/flatbuffers/protocol.fbs](../../components/rpc/flatbuffers/protocol.fbs), [components/rpc/src/frame/header.rs](../../components/rpc/src/frame/header.rs), [components/rpc/src/frame/encode/discovery_and_admin.rs](../../components/rpc/src/frame/encode/discovery_and_admin.rs), [components/rpc/src/frame/decode/cluster_and_admin.rs](../../components/rpc/src/frame/decode/cluster_and_admin.rs), [components/rpc/src/frame/error_constructors.rs](../../components/rpc/src/frame/error_constructors.rs), [components/stream-manager/src/router.rs](../../components/stream-manager/src/router.rs)
- Add `Opcode::RepairStream = 0x42` and FlatBuffers request/response tables:
  - Request: `request_id`, `stream_id`, optional `stream_name`, `all_stuck: bool`, `dry_run: bool`, `accept_data_loss: bool`.
  - Response: `request_id`, `results: [RepairStreamItem]` containing `stream_id`, `stream_name`, `storage_class`, `old_epoch`, `new_epoch`, `sealed_end_offset`, `new_primary_addr`, `outcome`, `data_loss`, and `detail`.
- Implement `handle_repair_stream` on `StreamManagerStore`:
  - Resolve target(s): single stream (by ID or name) or all stuck streams (`all_stuck = true`, skipping healthy streams with live Primary and quorum).
  - For `dry_run = true`: perform read-only metadata inspection (live replica counts, quorum requirement, durable floor offset, alive cluster node capacity) without calling `SealExtentNodePrepare` or mutating state.
  - For `dry_run = false`: require `accept_data_loss == true` before invoking `SealMode::ForceRepair` (if `accept_data_loss == false`, refuse data-loss fallback with a clear error).
  - For bulk `all_stuck`, bound concurrency (e.g., chunks of `MAX_CONCURRENT_FAILOVERS`) and give `Opcode::RepairStream` a 30s minimum forwarding timeout in [components/stream-manager/src/router.rs](../../components/stream-manager/src/router.rs).

### 4. Client, `lsctl` Subcommand & Metrics
- Files: [components/client/src/stream_client/admin.rs](../../components/client/src/stream_client/admin.rs), [src/bin/lsctl/commands.rs](../../src/bin/lsctl/commands.rs), [components/stream-manager/src/metrics.rs](../../components/stream-manager/src/metrics.rs)
- Add `StreamClient::repair_stream(...)` returning `Vec<RepairStreamItem>`.
- Add `lsctl repair stream`:
  - `lsctl repair stream <stream_id_or_name> [--dry-run] [--accept-data-loss]`
  - `lsctl repair stream --all [--dry-run] [--accept-data-loss]`
  - CLI safety guard: require either `--dry-run` or `--accept-data-loss`, print table or JSON (`-o json`) showing `stream_id`, `storage_class`, `epoch`, `end_offset`, `new_primary`, `outcome`, `data_loss`, and `detail`, and exit non-zero if any targeted stream fails.
- Add `data_loss_seals_auto_total` and `data_loss_seals_manual_total` atomic counters to `StreamManagerMetrics` and export them alongside existing seal counters.

### 5. Verification & Docs
- Files: [components/rpc/src/frame/tests/discovery_and_admin.rs](../../components/rpc/src/frame/tests/discovery_and_admin.rs), [components/stream-manager/src/store/tests.rs](../../components/stream-manager/src/store/tests.rs), new integration test file under `tests/`, [docs/design.md](../../docs/design.md), [docs/testing/sla.md](../../docs/testing/sla.md)
- RPC round-trip unit tests for `RepairStream` frames.
- Integration tests covering:
  - Automatic all-`UnknownStream` recovery on `Memory` and `S3` (`RF = 1`, `RF = 2`, `RF = 3`), including pruning unflushed `Immutable` extents above a `Flushed` extent, truncating `producer_state`, and verifying `JournalS3` stays fail-closed.
  - Fail-closed behavior when replicas are dead/unreachable (not restarted) even when spare nodes are running.
  - `lsctl repair stream` / `StreamClient::repair_stream` covering `--dry-run`, missing `--accept-data-loss` refusal, 0-survivor floor recovery onto surviving nodes, `RF = 3` 1-survivor Secondary recovery with DR S3 flush, `JournalS3` permanent-disk-loss recovery, and `--all` bulk recovery.
- Document the automatic all-`UnknownStream` guarantee and `lsctl repair stream` procedure in [docs/design.md](../../docs/design.md) and [docs/testing/sla.md](../../docs/testing/sla.md).

## Implementation Checklist

- [ ] Add `get_epoch_durable_floor` and stuck-stream discovery queries to both MySQL and Raft `MetadataStore` backends
- [ ] Implement auto all-`UnknownStream` recovery (`Memory`/`S3`) and `SealMode::ForceRepair` (best-effort survivor + metadata floor + `producer_state` truncation) in StreamManager seal path
- [ ] Add `Opcode::RepairStream` wire protocol, FlatBuffers schema, encode/decode, SM handler, leader-forwarding timeout, and data-loss seal metrics
- [ ] Add `StreamClient::repair_stream` and `lsctl repair stream` (`<stream>` / `--all`, `--dry-run`, `--accept-data-loss`, table/json output)
- [ ] Add RPC unit tests, end-to-end integration tests for auto/manual recovery edge cases, and update design/SLA docs
