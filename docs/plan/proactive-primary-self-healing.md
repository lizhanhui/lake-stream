# Proactive Primary Self-Healing for Quarantined / Stalled Minority Secondaries

## Overview

On `RF >= 3` streams, write quorum (`Primary + RF/2 Secondaries`) hides a minority Secondary that becomes quarantined (due to a transient TCP drop, `DownstreamSender` backpressure drop, or CRC mismatch — Lake Stream has no within-epoch replay) or stalls while continuing to heartbeat `Alive` to Stream Manager. Under Model 1's 0-bump Secondary drain policy, if the other healthy Secondary later drains or fails, writes stall for `replication_timeout_ms` (`500 ms`) before client retry bumps the epoch.

This design adds zero-hot-path-overhead watermark stall detection on `AckQueue`, rate-limited Primary-to-SM reporting via a new `HealReplica` RPC (`0x1D`), and SM-side cluster-aware healing that clears quarantine in 1 RTT on `N == RF`, replaces stalled peers on `N > RF`, and preserves Model 1's 0-bump rolling restarts when a Secondary is intentionally `Dead`/`Draining` with no spare node.

## Architecture & Flow

```mermaid
flowchart TD
    Sweep["EN 1s Heal Sweeper (off hot path)"] --> Detect["AckQueue::detect_stalled_secondaries"]
    Detect -->|"RF >= 3 and acked[idx] frozen < quorum >= grace"| Backoff["Per-stream backoff & cap (<=4/tick)"]
    Backoff --> RPC["StreamManagerClient::heal_replica (0x1D)"]
    RPC --> SM["StreamManagerStore::handle_heal_replica"]
    SM --> CheckSpare{"Non-stalled Alive >= RF (N > RF)?"}
    CheckSpare -->|"Yes"| Replace["seal_and_advance_epoch_with_mode(Planned, exclude=stalled_addrs)"]
    CheckSpare -->|"No (N == RF)"| CheckAlive{"Any stalled peer Alive + TCP reachable?"}
    CheckAlive -->|"Yes (quarantined)"| BumpSame["seal_and_advance_epoch_with_mode(Planned, exclude=[]) -> RegisterExtent clears quarantine"]
    CheckAlive -->|"No (Dead/Draining/unreachable)"| Skip["Return SkippedNoSpare (preserves 0-bump restart; mark suspect if Alive+unreachable)"]
```

## Implementation Details

### 1. Wire Protocol (`Opcode::HealReplica = 0x1D`)
- `components/common/src/types.rs`:
  - Add `Opcode::HealReplica = 0x1D` in the Lifecycle range (`0x10-0x1F`) and `HealReplicaAction` enum (`Healed = 0`, `SkippedNoSpare = 1`, `SkippedStaleEpoch = 2`).
- `components/rpc/flatbuffers/protocol.fbs`:
  - Add `enum HealReplicaAction : ubyte`, `table HealReplica { request_id: uint32; stream_id: uint32; epoch: uint32; stalled_addrs: [string]; }`, `table HealReplicaResp { request_id: uint32; stream_id: uint32; new_epoch: uint32; action: HealReplicaAction; }`, and `table HealReplicaRespError { request_id: uint32; stream_id: uint32; error_code: ErrorCode; message: string; }`.
- Wire frame encode/decode/headers through `components/rpc/src/frame/{header,mod,encode,decode,error_constructors}.rs`.
- `components/client/src/lib.rs`: add `StreamClient::heal_replica(stream_id, epoch, stalled_addrs)`.

### 2. Zero-Hot-Path-Overhead Stall Detection on ExtentNode
- `components/extent-node/src/ack_queue.rs`:
  - Add `stall_observed_at: [Option<(u64, Instant)>; MAX_SECONDARIES]` to `AckQueueInner`, reset in `activate` and `fail_all_pending` (untouched on `enqueue`, `update_watermark`, and `drain_quorum` — 0 ns hot-path cost).
  - Add `AckQueueInner::drain_quorum_with_max_expired()` and `AckQueueInner::lagging_secondaries(num_secondaries, min_offset)` so `ExtentNodeStore::expire_pending_acks` emits typed `ErrorCode::ReplicationTimeout (10)` and triggers immediate `UrgentHealEvent::QuorumTimeout` for **any** replicated stream (`RF >= 2`, including `RF >= 3` when multiple secondaries quarantine simultaneously and freeze write quorum).
  - Add `AckQueue::detect_stalled_secondaries(&self, epoch: Epoch, num_secondaries: usize, grace: Duration) -> SmallVec<[u8; 4]>`:
    - Return empty immediately if `!self.is_active_at(epoch)` or `num_secondaries <= inner.required_acks as usize` (`RF < 3`).
    - Read `let Some(q) = inner.quorum_offset() else { return empty };`.
    - For each `idx in 0..num_secondaries.min(MAX_SECONDARIES)`:
      - If `acked[idx] != u64::MAX && acked[idx] >= q`: reset `stall_observed_at[idx] = None`.
      - Else if `stall_observed_at[idx]` matches `Some((prev_acked, since))` with `prev_acked == acked[idx]`: report `idx` once `now.saturating_duration_since(since) >= grace`.
      - Else (first lag observation or `acked[idx]` strictly advanced since the previous sweep — avoiding false positives on higher-RTT healthy secondaries and idle-to-active transitions): record `stall_observed_at[idx] = Some((acked[idx], now))`.
- `components/extent-node/src/store/mod.rs`:
  - Add `ExtentNodeStore::detect_stalled_secondary_streams(&self, grace: Duration) -> Vec<(StreamId, Epoch, Vec<String>)>` resolving stalled secondary ordinals to `ReplicaInfo::replica_addrs`.
- `components/common/src/config.rs`:
  - Add `secondary_heal_grace_secs: u64` to `ExtentNodeConfig` (default `5`, `0` disables proactive healing).
- `components/extent-node/src/stream_manager_client.rs`:
  - Add `StreamManagerClient::heal_replica(stream_id, epoch, stalled_addrs, timeout)` using `connect_framed_only` with multi-SM failover (same non-intrusive socket pattern as `isolate_self`, never touching heartbeat/update sessions).
- `components/extent-node/src/lib.rs`:
  - In the background tick task, add a `1s` `heal_sweeper` gated on `secondary_heal_grace_secs > 0`:
    - Maintain per-stream exponential backoff `HashMap<StreamId, (Epoch, Instant, Duration)>` (`5s -> 10s -> 20s -> 40s -> 60s`, reset on epoch change or recovery) and prune absent streams.
    - Cap dispatches to `MAX_HEALS_PER_TICK = 4` to prevent seal storms during transient cluster blips.
- `components/extent-node/src/metrics.rs`:
  - Export `en_secondary_heals_triggered_total` and `en_secondary_heals_ok_total` in Prometheus and OTLP.

### 3. Cluster-Aware Healing Handler on StreamManager
- `components/stream-manager/src/store.rs`:
  - Extend `seal_and_advance_epoch_with_mode` with `extra_exclude_addrs: &[String]` (merged with Phase 1 `failed_addrs` before calling `allocator.pick_nodes_excluding`, keeping `seal_and_advance_epoch` and `seal_and_advance_epoch_planned` passing `&[]`).
  - Dispatch `Opcode::HealReplica` to `handle_heal_replica`:
    - Check `current_epoch`: return `SkippedStaleEpoch` if `epoch < current_epoch`, `ErrorCode::EpochStale` if `epoch > current_epoch`.
    - Load `stream_row` (`configured_rf >= 3` required; otherwise return `SkippedNoSpare`), `alive_nodes`, and `replicas = get_replicas_with_node_state(stream_id, epoch)`.
    - Filter `stalled_addrs` to addresses actually belonging to Secondary replicas (`role >= 1`) of `(stream_id, epoch)`.
    - **Case 1 (`N > RF` / spare node exists):** Count strictly-`Alive`, non-suspect nodes not in `stalled_addrs`. If `>= configured_rf`, call `seal_and_advance_epoch_with_mode(stream_id, epoch, SealMode::PlannedEvacuation, &valid_stalled)` so Allocator replaces the stalled Secondary cleanly (healing asymmetric partitions and pre-HB-expiry dead peers immediately).
    - **Case 2 (`N == RF` / no spare node):** Check whether at least one stalled Secondary is strictly `NodeState::Alive` with matching incarnation AND passes a `150 ms` TCP reachability probe (`is_alive_peer_reachable_cached`).
      - If reachable (quarantined Secondary): call `seal_and_advance_epoch_with_mode(stream_id, epoch, SealMode::PlannedEvacuation, &[])` to bump `Epoch(E) -> Epoch(E+1)` and clear quarantine via `RegisterExtent` in 1 RTT.
      - Else if write quorum is actively lost (`replicas.len() - valid_stalled.len() < quorum`) and `>= quorum` reachable non-stalled `Alive` nodes exist: allow `HealPlan::Replace` (excluding `valid_stalled`) so wedged `RF >= 3` streams recover immediately.
      - Else (minority `Dead` / `Draining` / unreachable peer where quorum remains intact, e.g., Model 1 rolling restart): mark unreachable `Alive` nodes suspect and return `HealReplicaAction::SkippedNoSpare` without sealing — preserving 0-bump rolling restarts of arbitrary length.
- `components/stream-manager/src/metrics.rs`:
  - Export `sm_replica_heals_ok_total`, `sm_replica_heals_skipped_total`, and `sm_replica_heals_err_total` in Prometheus and OTLP.

### 4. Documentation & Testing
- Docs: update `docs/design.md`, `docs/frame-format.md`, and `docs/todo.md`.
- Unit tests:
  - `components/extent-node/src/ack_queue.rs`: active lagging-but-advancing secondary never triggers; idle stream receiving first write never triggers; frozen/missing watermark triggers after grace; `RF = 2` never triggers; `activate` resets tracker.
  - `components/rpc/src/frame/tests.rs`: `HealReplica`, `HealReplicaResp`, and `HealReplicaRespError` round-trip tests.
- Integration tests in `tests/node_isolation_integration.rs`:
  - **Quarantined Secondary self-healing (`N = 3, RF = 3`):** trigger a replication gap on Secondary `en-2` (quarantining `Epoch(1)`), continue appending via `en-0 + en-1`, assert Primary automatically heals `Epoch(1) -> Epoch(2)` with 3/3 live replicas, subsequent writes replicate to `en-2`, and draining `en-1` afterward causes zero timeout stalls.
  - **Model 1 0-bump preservation (`N = 3, RF = 3`):** stop Secondary `en-2` (`SIGTERM`), keep appending beyond `secondary_heal_grace_secs`, assert SM returns `SkippedNoSpare` and `Epoch(1)` stays intact until `en-2` restarts and `ReexpandDegraded` heals it.
  - **Spare-node replacement (`N = 4, RF = 3`):** quarantine `en-2` on a 4-node cluster and assert SM excludes `en-2` and heals onto `[en-0, en-1, en-3]`.
