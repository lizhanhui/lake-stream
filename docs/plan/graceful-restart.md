# Graceful ExtentNode Decommissioning, Isolation API & `lsctl` CLI

## Motivation

Operational scenarios frequently require taking an `ExtentNode` out of service quickly and safely in a scheduled manner:

1. **Rolling software upgrades / restarts**: Restarting an `ExtentNode` process without write errors, offset gaps, or loss of single-copy in-memory S3 data.
2. **Cloud Spot / Preemptible VM reclamation**: Receiving a cloud instance termination notice (typically 30s–120s window) and rapidly evacuating all active streams and flushing sealed extents to S3 before the VM is terminated.
3. **Proactive node maintenance / troubleshooting**: Isolating a degraded or suspect node on demand, inspecting cluster state (`extent-node`, `stream`, `extent`), and optionally returning it to service without restarting.

Lake Stream's **seal-and-new** (`seal_and_advance_epoch`) mechanism and asynchronous `s3_flusher` provide the core primitives needed for zero-disruption scheduled failover. Today, however, `NodeState` only has `Alive (1)` and `Dead (2)`, and `ExtentNode::stop()` (`SIGTERM`) closes TCP ingress *first* and sends `Disconnect` (marking the node `Dead`), forcing StreamManager onto the 100ms Primary probe timeout + Secondary fallback path instead of the fast 1-RTT live-Primary seal path. In addition, there is no control-plane API or admin CLI (`lsctl`) for inspecting nodes or triggering scheduled isolation.

---

## Core Design Decisions

| Decision | Choice | Rationale |
|---|---|---|
| **Isolation state** | Add `NodeState::Draining = 3` (`TINYINT`, no SQL migration needed) | Marking a node `Dead` immediately fails because `update_heartbeat` revives `Dead -> Alive` and `!is_alive` skips Phase 2 `SealExtentNodeCommit`, reads of unflushed `Sealed` extents, and `ForwardFlushed`. `Draining` excludes the node from `Allocator` placement while keeping it reachable for 1-RTT sealing, reads, and S3 flushing. |
| **Restart & un-isolate semantics** | Auto-rejoin to `Alive` on new `incarnation_id` + explicit `UnisolateNode` API | Same-process reconnects (identical `incarnation_id`) preserve `Draining`, while a fresh restarted process (new `incarnation_id`, e.g., upgraded pod/VM) automatically rejoins as `Alive`. `UnisolateNode` lets operators cancel isolation without restarting. Note: `Draining` is intentionally designed for rolling upgrades / Spot drains and is **not** a sticky hardware-quarantine flag across crash-loop restarts. |
| **Failover execution & redundancy policy** | Bounded `IsolateNode` pass (`ISOLATE_CONCURRENT_FAILOVERS = 16`, 5s pass budget) + `SealMode::PlannedEvacuation` + `heartbeat_checker` sweep & auto-re-expansion | `SealMode::PlannedEvacuation` pre-checks configured `RF/2 + 1` Alive peers **before** Phase 1 `SealExtentNodePrepare` so live streams are never fenced without a viable successor. For `RF = 1/2`, `quorum == RF` preserves full redundancy over availability; for `N >= 3` (`RF >= 3`), planned drains allow degraded quorum (`streams_degraded`), and `heartbeat_checker` gently auto-re-expands degraded epochs (`MAX_REEXPANSIONS_PER_TICK = 4`) once `alive_nodes >= RF` and no node is draining. |
| **`SIGTERM` integration** | `ExtentNode::stop()` loops `IsolateNode` while TCP ingress is open + 3-layer RF=1 Phase 2 safety net | Kubernetes rolling updates and Spot termination `SIGTERM`s automatically get fast 1-RTT seal-and-new failover for both `RF = 1` and `RF >= 2` streams. Before closing ingress, the EN rejects late `SealExtentNodePrepare`s, unconditionally awaits pending Phase 2 commits, and promotes any remaining standalone `RF = 1` `FLAG_SEAL_FLUSH_PENDING` extents directly to `FLAG_FLUSH_AUTHORIZED` so ACKed S3 data is never lost even if Phase 2 misses the window or SM is unreachable (`CARBON-004`). |
| **Wire protocol** | Native FlatBuffers RPCs (`DescribeNode`, `IsolateNode`, `UnisolateNode`) on SM's TCP port | Reuses `StreamClient`, `protocol.fbs`, and `FrameCodec` with zero extra server ports or HTTP dependencies, works even when `health_port == 0`, and allows both `lsctl` and `ExtentNode` to invoke `IsolateNode` over the same protocol. |
| **Admin CLI (`lsctl`)** | New binary `src/bin/lsctl/` using `clap` + `serde_json` | Supports `describe extent-node/stream/extent`, `isolate [--wait]`, and `unisolate` with both human-readable `table` and script-friendly `json` output; bundled into `/app/lsctl` in `deploy/Dockerfile`. |

---

## Target Architecture & Sequence

```mermaid
sequenceDiagram
    participant Op as Operator_or_SIGTERM
    participant SM as StreamManager
    participant EN as Target_ExtentNode
    participant Peer as Healthy_Alive_ENs
    participant Client as ClusterClient

    Op->>SM: IsolateNode(node_id)
    SM->>SM: Mark node state = Draining (excluded from Allocator)
    loop Active_streams_on_Target_EN_in_batches_of_16
        SM->>EN: Phase1 SealExtentNodePrepare (fast 1-RTT path)
        EN-->>SM: SealExtentNodeResp (exact committed offset)
        SM->>SM: Atomic MySQL bump_epoch_and_seal_allocate (Alive nodes only)
        SM->>EN: Phase2 SealExtentNodeCommit (fences ack_queue + starts S3 flush)
        SM->>Peer: RegisterExtent (new epoch) -> primary_ready = 1
    end
    Client->>EN: In-flight Append -> EpochSealed or NotPrimary
    Client->>SM: Seal / DescribeStream -> new epoch + new Primary
    Client->>Peer: Retry Append -> AppendAck (zero write errors)
    EN->>SM: UpdateExtentFlushed (sealed S3 extents durable)
    Op->>SM: Poll DescribeNode until active == 0 and drain_safe
    EN->>SM: Disconnect -> Dead (safe to stop / upgrade / reclaim)
```

---

## Node Lifecycle State Machine & Metadata Invariants

### State Transitions (`NodeState`)

- `Unspecified = 0`
- `Alive = 1` — eligible for placement (`Allocator`), heartbeating, serving reads/writes.
- `Dead = 2` — unreachable/disconnected, excluded from placement and liveness.
- `Draining = 3` — isolated for decommissioning; excluded from placement, still heartbeating and serving Phase 1/2 seals, unflushed reads, and S3 flushes.

Transition rules in [components/stream-manager/src/metadata.rs](components/stream-manager/src/metadata.rs):

| Event | From `Alive` | From `Draining` | From `Dead` |
|---|---|---|---|
| `IsolateNode` | `-> Draining` | `Draining` (idempotent) | Rejected (clear error) |
| `UnisolateNode` | `Alive` (idempotent) | `-> Alive` (if no peer holds `addr`) | Rejected (clear error) |
| `Heartbeat` (`update_heartbeat`) | `Alive` (refresh `last_heartbeat`) | **`Draining` preserved** (refresh `last_heartbeat`) | `-> Alive` (only if no `Alive`/`Draining` peer holds `addr`) |
| `Connect` (same `node_id`, same `incarnation_id != 0`) | `Alive` | **`Draining` preserved** | `-> Alive` |
| `Connect` (same `node_id`, **new** `incarnation_id`) | `Alive` | **`-> Alive` (auto-rejoin after restart)** | `-> Alive` |
| Heartbeat expiry (`get_expired_nodes`) | `-> Dead` | **`-> Dead`** (crash / forced Spot reclaim mid-drain) | `Dead` |
| `Disconnect` | `-> Dead` | `-> Dead` | `Dead` |

### Critical SQL & Liveness Invariants

1. **Placement exclusion (`get_alive_nodes`)**: Remains strictly `WHERE state = Alive`. `Allocator::pick_nodes` and `pick_nodes_excluding` never place new streams or failover epochs on `Draining` nodes.
2. **MySQL `ON DUPLICATE KEY UPDATE` column order (`register_node_with_incarnation`)**: Update `state` *before* `incarnation_id` so the conditional check evaluates the previously persisted `incarnation_id`:
   ```sql
   state = IF(state = ? AND incarnation_id != 0 AND incarnation_id = VALUES(incarnation_id), state, ?),
   incarnation_id = VALUES(incarnation_id)
   ```
   Also mark any *other* `node_id` sharing the same `addr` in `state IN (Alive, Draining)` as `Dead`.
3. **Replica liveness (`get_replicas_with_liveness`, `describe_stream_extents`)**: Join `n.state IN (Alive, Draining)` with matching `incarnation_id` so `ReplicaDetail.is_alive` stays `true` while a `Draining` process is running. This preserves:
   - Phase 2 `SealExtentNodeCommit` delivery to the draining Primary (which triggers its S3 upload).
   - `FlushExtent` and `ForwardFlushed` delivery.
   - Reads of unflushed `Sealed` extents hosted on the draining node until S3 flush completes.
4. **Stateless S3 cold-read routing (`seek_extent`, `seek_timestamp`)**: For `Flushed` extents carrying `s3_key`, check whether any historical replica is strictly `Alive` (not merely `Draining`); if none are `Alive`, append `get_alive_nodes()` so cold reads route away from draining nodes.
5. **Drain-safety check (`get_cluster_drain_safety`)**:
   - `at_risk_sealed_s3_extents`: count matching-incarnation replicas with `n.state IN (Alive, Draining)` (unless excluded by `exclude_node_id`), accurately reflecting live RAM copies still flushing to S3.
   - `under_replicated_active_s3_extents`: keep `n.state = Alive` only, so an active S3 extent still residing on a `Draining` node is treated as degraded until migrated (preventing unsafe concurrent multi-node drains).
6. **New `MetadataStore` queries**:
   - `resolve_node(target)` — matches by `node_id` first, then unambiguous `Alive`/`Draining` `addr`.
   - `mark_node_draining(node_id)` and `mark_node_alive_from_draining(node_id)`.
   - `describe_nodes(target: Option<&str>)` — joins `node` + `node_metrics`, computes `last_heartbeat_age_ms` via `TIMESTAMPDIFF(MICROSECOND, last_heartbeat, NOW(3))`, counts active current-epoch Primary (`role = 0`) and Secondary (`role >= 1`) extents, counts non-empty unflushed `Sealed` S3 extents hosted on the node, and evaluates per-node `at_risk_sealed_s3_count` + `drain_safe`.
   - `get_active_streams_on_node(node_addr)` — distinct `(StreamId, Epoch)` for active extents with a matching-incarnation replica on `node_addr`.
   - `get_active_streams_on_draining_nodes()` — used by `heartbeat_checker` as the background sweep.
   - `get_unflushed_sealed_s3_extents_on_node(node_addr)` — used by `IsolateNode` to report exact unflushed counts and proactively delegate DR `FlushExtent` where needed.
7. **Observability (`components/stream-manager/src/metrics.rs`)**:
   - Extend `ClusterInventorySnapshot` with `nodes_draining: u64` and export `sm_nodes_count{state="draining"}` in Prometheus `/metrics` and `sm.nodes.draining` in OTLP push.
   - `describe_nodes` computes per-node active/sealed/at-risk/drain-safety status via constant-count bulk grouped SQL queries (no per-node N+1 scans).

---

## Wire Protocol & Client API

### Opcodes (`components/common/src/types.rs`)

- `DescribeNode = 0x38` (Management: list all extent-nodes or describe one by `node_id` / `addr`)
- `IsolateNode = 0x3A` (Management: transition `Alive -> Draining` and evacuate active streams)
- `UnisolateNode = 0x3C` (Management: transition `Draining -> Alive`)

### FlatBuffers Schema (`components/rpc/flatbuffers/protocol.fbs`)

Add `enum NodeState : ubyte { Unspecified = 0, Alive = 1, Dead = 2, Draining = 3 }`, `table NodeDetail`, and request/response/error tables:
- `DescribeNode { request_id: uint32; target: string; }` -> `DescribeNodeResp { request_id: uint32; nodes: [NodeDetail]; }` / `DescribeNodeRespError`
- `IsolateNode { request_id: uint32; target: string; }` -> `IsolateNodeResp { request_id: uint32; node_id: string; addr: string; state: NodeState; streams_sealed: uint32; streams_failed: uint32; remaining_active_extents: uint32; unflushed_sealed_s3_extents: uint32; at_risk_sealed_s3_extents: uint64; drain_safe: bool; streams_skipped: uint32; streams_degraded: uint32; }` / `IsolateNodeRespError`
- `UnisolateNode { request_id: uint32; target: string; }` -> `UnisolateNodeResp { request_id: uint32; node: NodeDetail; }` / `UnisolateNodeRespError`

Wire all variants through [components/rpc/src/frame/header.rs](components/rpc/src/frame/header.rs), [components/rpc/src/frame/mod.rs](components/rpc/src/frame/mod.rs), [components/rpc/src/frame/encode.rs](components/rpc/src/frame/encode.rs), [components/rpc/src/frame/decode.rs](components/rpc/src/frame/decode.rs), and [components/rpc/src/frame/error_constructors.rs](components/rpc/src/frame/error_constructors.rs), and expose `StreamClient::describe_node`, `StreamClient::isolate_node`, and `StreamClient::unisolate_node` in [components/client/src/lib.rs](components/client/src/lib.rs).

---

## StreamManager Isolation Logic & Self-Healing Sweep

### `StreamManagerStore::handle_isolate_node` ([components/stream-manager/src/store.rs](components/stream-manager/src/store.rs))

1. Resolve target via `store.resolve_node(target)` (`node_id` or `addr`).
2. Transition `Alive -> Draining` via `store.mark_node_draining(&node.node_id)` (idempotent on `Draining`, returns clear error on `Dead`).
3. Query `store.get_active_streams_on_node(&node.addr)` (both Primary and Secondary replicas).
4. Seal and migrate affected streams in bounded-concurrency batches (`ISOLATE_CONCURRENT_FAILOVERS = 16`) up to `ISOLATE_PASS_BUDGET = 5s`, re-checking `is_node_draining` between batches (stopping early if unisolated mid-evacuation) and calling `self.seal_and_advance_epoch_planned(stream_id, epoch)`:
   - `SealMode::PlannedEvacuation` checks `available_alive >= configured_rf / 2 + 1` **before** sending Phase 1 `SealExtentNodePrepare`, so a healthy Primary is never fenced when insufficient `Alive` peers exist (counted separately in `streams_skipped`).
   - For streams where the target node is **Primary**: Phase 1 `SealExtentNodePrepare` hits the live target node in 1 RTT (<1ms, zero data loss), MySQL commits the new epoch on `Alive` peers only, and Phase 2 `SealExtentNodeCommit` instructs the target node to deactivate its `ack_queue` and upload the sealed extent to S3.
   - For streams where the target node is **Secondary**: Phase 1 seals the healthy Primary in 1 RTT, allocates a new replica set on `Alive` peers only, and removes the target node from the active epoch.
   - When placed at degraded redundancy (`new_replicas < configured_rf`, e.g. `RF = 3` on 2 remaining `Alive` nodes), increments `streams_degraded`.
5. Inspect `store.get_unflushed_sealed_s3_extents_on_node(&node.addr)`: for any sealed S3 extent whose Primary is dead/missing, immediately dispatch `FlushExtent` to alive replicas so S3 durability completes without waiting for `flush_staleness_threshold_ms`.
6. Compute and return `IsolateNodeResp` with final counts (`streams_sealed`, `streams_degraded`, `streams_skipped`, `streams_failed`, `remaining_active_extents`, `unflushed_sealed_s3_extents`, `at_risk_sealed_s3_extents`, `drain_safe`).

### Background Safety Net & Auto-Re-expansion ([components/stream-manager/src/heartbeat_checker.rs](components/stream-manager/src/heartbeat_checker.rs))

- In `check_expired_and_recover_with_lease`, healthy streams hosting a replica on a `Draining` node are evacuated via `seal_and_advance_epoch_planned` only when `cluster_alive_nodes >= configured_rf / 2 + 1` (never using a degraded epoch's replica count as the quorum threshold).
- When no node is currently `Draining` (`!has_any_draining_node`), healthy degraded epochs (`replicas.len() < configured_rf`) are gently auto-re-expanded back to full `RF` once `cluster_alive_nodes >= configured_rf` (`MAX_REEXPANSIONS_PER_TICK = 4`).
- In `StreamManagerStore::repair_unready_extents`, also reallocate an unready (`primary_ready = 0`) epoch if any replica resides on a `Draining` node.

---

## ExtentNode `SIGTERM` Self-Isolation & `ClusterClient` Smoothing

### `ExtentNode::stop()` ([components/extent-node/src/lib.rs](components/extent-node/src/lib.rs), [components/extent-node/src/stream_manager_client.rs](components/extent-node/src/stream_manager_client.rs))

Add `shutdown_isolate_timeout_secs: u64` (default `10`; plumbed in Helm as `extentNode.shutdownIsolateTimeoutSecs: 15`) to `ExtentNodeConfig` in [components/common/src/config.rs](components/common/src/config.rs). Update `ExtentNode::stop()` to:

1. **Self-isolate while TCP ingress is still running**: Loop `self.stream_manager_client.isolate_self(remaining)` (failing over across all configured `stream_manager_addrs` including on `IsolateNodeRespError`) until `remaining_active_extents == 0`, `streams_sealed == 0`, or `shutdown_isolate_timeout_secs` expires.
2. **Gate late Phase 1 & drain Phase 2 commits**: Call `self.store.reject_new_seal_prepares()` so no late `SealExtentNodePrepare` can fence an epoch whose Phase 2 commit can no longer arrive, then unconditionally wait for `self.store.has_seal_flush_pending()` to drain (bounded to `0.5s–2s`).
3. **Stop ingress & tick task**: Broadcast `self.shutdown_tx.send(())` and await server/tick/metrics handles.
4. **RF=1 & unreachable-SM safety nets (`CARBON-004` + C1)**: Run both `seal_standalone_s3_active_extents_for_shutdown()` and `promote_standalone_pending_seal_flushes_for_shutdown()` (promoting any standalone `RF = 1` S3 Primary extent still `FLAG_SEAL_FLUSH_PENDING` directly to `FLAG_FLUSH_AUTHORIZED` + emitting `UpdateExtentImmutable`), followed by `reconcile_unflushed_extents()` and `flush_pending_updates(2s)`.
5. **Disconnect & drain S3**: Call `disconnect_heartbeat()` (`Disconnect -> Dead`), drain `s3_flusher` within `shutdown_flush_timeout_secs`, drain `UpdateExtentFlushed` ACKs (`stop_updates()`), and shut down downstream connections.

### `ClusterClient` Failover Continuity ([components/client/src/lib.rs](components/client/src/lib.rs))

- **Writes (`append` / `append_batch`)**:
  - When receiving `NotPrimary` or `EpochStale`, if `refresh_route(stream_id)` still returns the *same* `(epoch, primary_addr)` (which can occur in the ~1ms window when Phase 2 `SealExtentNodeCommit` reaches the old Primary before `RegisterExtent` flips `primary_ready = 1` on the new Primary), immediately call `sm.seal(stream_id, route.epoch)` so SM runs `ensure_epoch_primary_ready` and returns the new Primary directly.
  - Increase `MAX_ATTEMPTS` from `3` to `5` with a tiny `5ms` backoff on retries beyond the first attempt so concurrent scheduled drains never surface transient errors to writers.
- **Reads (`read_single_extent`)**:
  - When reading a `Sealed` extent fails across all `live_replicas` due to network/disconnect errors (e.g., a draining node finished flushing to S3 and stopped right after `sm.seek()`), re-`seek` once from SM (reconnecting SM on network error) to pick up the newly committed `Flushed` `s3_key` and stateless `Alive` cold-read nodes.

---

## `lsctl` Admin CLI Binary

- **Dependencies & build**: Add `clap` (`derive`, `env`) and `serde_json` to root [Cargo.toml](../../Cargo.toml). Implement [src/bin/lsctl/main.rs](../../src/bin/lsctl/main.rs) and add `--bin lsctl` to [deploy/Dockerfile](../../deploy/Dockerfile) (installed at `/app/lsctl`).
- **Global flags**:
  - `--sm-addr <HOST:PORT[,...]>` / `-s` (env `LS_SM_ADDR`, default `127.0.0.1:9800`; supports comma-separated multi-SM failover addresses).
  - `--timeout-ms <MS>` (default `10000`).
  - `--output <table|json>` / `-o` (default `table`).
- **Subcommands**:
  - `lsctl describe extent-node [NODE_ID_OR_ADDR]` (aliases `node`, `en`): lists all extent-nodes in a summary table or inspects a single node in detail (state, AZ/PG, incarnation, heartbeat age, memory/throughput metrics, active Primary/Secondary counts, unflushed/at-risk sealed S3 counts, `drain_safe`).
  - `lsctl describe stream <STREAM_ID_OR_NAME> [--count N]`: accepts numeric `stream_id` or `stream_name` via `DescribeStream`, displaying stream summary and extent table (extent ID, epoch, state, offset range, timestamp range, replicas with role & liveness, S3 key).
  - `lsctl describe extent <STREAM_ID_OR_NAME> <EXTENT_ID>`: queries `DescribeExtent` (resolving stream name to ID when non-numeric) and prints detailed extent & replica status.
  - `lsctl isolate [extent-node|node] <NODE_ID_OR_ADDR> [--wait] [--timeout <SECS>] [--poll-interval-ms <MS>]`: invokes `IsolateNode`, prints failover summary (`streams_sealed`, `streams_degraded`, `streams_skipped`, `streams_failed`), and when `--wait` is enabled, polls `DescribeNode` until `state == Draining && active_primary_count == 0 && active_secondary_count == 0 && unflushed_sealed_s3_count == 0 && drain_safe` (exit code `0` when safe to stop/upgrade/reclaim; non-zero on timeout or if the node transitions to `Dead` / `Alive` before draining completes).
  - `lsctl unisolate [extent-node|node] <NODE_ID_OR_ADDR>`: invokes `UnisolateNode` to restore a `Draining` node to `Alive`.

---

## Documentation Updates

- **[docs/design.md](docs/design.md)**:
  - Document `NodeState::Draining`, the node lifecycle state machine (`Alive <-> Draining -> Dead`, auto-rejoin on new `incarnation_id`), and scheduled decommissioning via `IsolateNode` / `SIGTERM` self-isolation under **Seal-and-New**, **Failure Handling**, and **Stream Manager Metadata**.
  - Document the new Management RPC opcodes (`DescribeNode`, `IsolateNode`, `UnisolateNode`) under **Custom TCP Wire Protocol** and `lsctl` under **Rust Crate Structure**.
- **[README.md](README.md)**:
  - Add `src/bin/lsctl/` to **Project Structure**.
  - Add a concise **Cluster Operations (`lsctl`) & Graceful Decommissioning** usage section under **Getting Started** covering `describe extent-node/stream/extent`, `isolate --wait`, and `unisolate` (including Spot reclaim / rolling upgrade workflow).

---

## Verification & Testing Plan

1. **RPC unit tests** in [components/rpc/src/frame/tests.rs](components/rpc/src/frame/tests.rs): round-trip encode/decode tests for `DescribeNode`, `IsolateNode`, `UnisolateNode`, and error frames.
2. **Integration tests** in [tests/node_isolation_integration.rs](tests/node_isolation_integration.rs):
   - **Live concurrent writes during isolation (`RF = 3` and `RF = 1`)**: isolate Primary and Secondary while `ClusterClient` is actively appending; assert zero append errors, zero data loss, monotonic offsets/timestamps, zero active extents remaining on isolated node, and sealed S3 extents flushed.
   - **State durability, auto-rejoin, un-isolate & crash mid-drain**: verify heartbeats and same-incarnation reconnects preserve `Draining`, restart with new `incarnation_id` restores `Alive`, `UnisolateNode` restores `Alive`, and crashing a `Draining` node mid-drain expires it to `Dead` and triggers DR `FlushExtent`.
   - **`ExtentNode::stop()` (`SIGTERM`) self-isolation**: verify graceful shutdown triggers 1-RTT seal-and-new failover under live writes and reads without heartbeat-expiry delay.
   - **`lsctl` CLI end-to-end**: run the compiled `lsctl` binary against a live test cluster exercising `describe extent-node`, `describe stream`, `describe extent`, `isolate --wait`, and `unisolate` in both `table` and `json` modes.
