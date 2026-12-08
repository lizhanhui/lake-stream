# Structural Simplification Without Hot-Path Regression

## Architectural Overview & Target Invariants

Based on [docs/design.md](../design.md) and [docs/arch-comparison.md](../arch-comparison.md), Lake Stream's economic and performance advantages come from **volatile RAM + S3** and **broadcast majority quorum**, while roughly half of all historical P0/P1 recovery defects came from three cold-path shortcuts. This report specifies the elimination of all three shortcuts while keeping within-epoch arena rollovers local (~20 µs) and leaving the hot data plane completely untouched.

### Target Invariants

- **Invariant 1 — Quorum-Durable Autonomous Seal & Flush**: An autonomously sealed extent (`ExtentFull`, `TimeBasedFlush`, `IdleShrink`) never emits `UpdateExtentImmutable` or enters `s3_flusher` until `AckQueue` confirms write quorum (`Primary + RF/2 Secondaries`) for `[start_offset, end_offset)`. Meanwhile, the successor extent opens immediately in memory so appends never stall. Every extent recorded as `Sealed` or `Flushed` in MySQL is therefore guaranteed by quorum intersection to exist on surviving Secondaries.
- **Invariant 2 — Eager Epoch Membership**: Stream Manager registers Primary (`role = 0`) and all Secondaries (`role = 1..rf-1`) in parallel (`join_all`, 1 cold-path RTT) during `CreateStream` and `seal_and_advance_epoch` before setting `primary_ready = 1`. `ForwardInitExtent` is restricted strictly to within-epoch successor rollovers (`extent_id + 1`) on already-registered Secondaries. Consequently, an absent stream/epoch on any ExtentNode unambiguously proves volatile restart/data loss and returns an error on `SealExtentNodePrepare` instead of fabricating `Ok(start_offset)`.
- **Invariant 3 — Causal Request-Response Lifecycle Pipeline**: Extent lifecycle control frames (`UpdateExtentImmutable`, `UpdateExtentProgress`, `UpdateExtentFlushed`, `ForwardFlushed`) become acknowledged request-response RPCs. `FlushRequest` is enqueued only after `UpdateExtentAck` confirms the extent is `Sealed` in MySQL (or after SM commits an epoch seal), making out-of-order `Active -> Flushed` and missing-row flushes impossible by construction.

```mermaid
flowchart TD
    subgraph hotPath [Hot Append Path - Untouched]
        clientAppend["Client Append / AppendBatch"] --> leaderElect["Stream in_flight Leader Election"]
        leaderElect --> arenaWrite["Lock-Free Arena + mmap Index Write"]
        arenaWrite --> enqueueAck["AckQueue.enqueue via crossbeam (no Mutex)"]
        enqueueAck --> fwdBatch["Zero-Copy ForwardBatch via writev"]
        arenaWrite -->|"ExtentFull (~20us local)"| localRollover["Seal E_k locally + Open E_k+1 immediately"]
        localRollover --> arenaWrite
    end

    subgraph coldLifecycle [Cold Extent Lifecycle Pipeline - Off Hot Path]
        localRollover -->|"Register PendingSealBarrier"| watermarkCheck["AckQueueInner Watermark Drain"]
        fwdBatch --> secWatermark["Secondary Watermark ACK"]
        secWatermark --> watermarkCheck
        watermarkCheck -->|"Quorum covers E_k"| rpcSealed["UpdateExtentImmutable RPC -> SM"]
        rpcSealed -->|"UpdateExtentAck"| s3Upload["s3_flusher Upload E_k"]
        s3Upload --> rpcFlushed["UpdateExtentFlushed RPC -> SM"]
        rpcFlushed -->|"SM commits Sealed -> Flushed"| fwdFlushed["ForwardFlushed RPC -> Replicas"]
        fwdFlushed -->|"ForwardFlushedAck"| evictArena["Evict / Pool Arena"]
    end
```

### Hot-Path Preservation Guarantee

- **Zero changes to producer locks or atomics**: `components/extent-node/src/store/append.rs` (`handle_append`, `handle_append_batch_inner`), `components/extent-node/src/extent.rs` (`append_inner`, `append_raw_batch`), and `AckQueue::enqueue` keep the exact same lock-free `PendingAck` layout and `crossbeam` channel send.
- **One predicted-false branch on watermark reader**: `AckQueueInner::update_watermark` already holds `AckQueue.inner` once per coalesced watermark batch; checking `pending_seals.is_empty()` adds a single branch that is empty 99.999% of the time.
- **Fewer frames on first write of every epoch**: Eager `RegisterExtent` pre-creates the initial extent of each epoch on Secondaries, clearing `FLAG_INIT_FORWARD` on the Primary so the first append batch skips sending `ForwardInitExtent`.

---

## Pillar 1: Quorum-Drain Gate Before Autonomous Seal Notification & S3 Flush

### 1. Extent Lifecycle Bitflags
- In `components/extent-node/src/extent.rs`, add two bitflags to the existing `flags: AtomicU8` (zero extra memory per extent; reset in `Extent::reset`):
  - `FLAG_QUORUM_SEALED: u8 = 0x20` — set when a sealed extent's range `[start_offset, end_offset)` has reached write quorum (immediately for `RF == 1` or SM-committed seals; upon `AckQueue` quorum drain for `RF >= 2` autonomous seals).
  - `FLAG_SM_SEAL_ACKED: u8 = 0x40` — set once SM acknowledges `UpdateExtentImmutable` (or immediately when `update_tx` is `None` in standalone unit tests, or on SM-directed `SealExtentNodeCommit` / `FlushExtent`).
- Update `Stream::unflushed_sealed_extents` in `components/extent-node/src/stream.rs` to filter `e.is_quorum_sealed() && e.is_sm_seal_acked()`, preventing the 5s background reconciler from bypassing either gate.

### 2. Seal Barrier Tracking in `AckQueue`
- In `components/extent-node/src/ack_queue.rs`, add `PendingSealBarrier` to `AckQueueInner` (`pending_seals: VecDeque<PendingSealBarrier>`), keeping `tx: Sender<PendingAck>` untouched:
```rust
pub struct PendingSealBarrier {
    pub stream_id: StreamId,
    pub epoch: Epoch,
    pub sealed_extent_id: ExtentId,
    pub start_offset: u64,
    pub end_offset: u64,
    pub new_extent_id: Option<ExtentId>,
    pub new_extent_capacity: u32,
}
```
- Compute quorum satisfaction using Lake Stream's inclusive `Watermark.offset` (`last_offset`) vs. exclusive `end_offset`:
  - `end_offset == 0`: satisfied immediately (0 records exist in stream).
  - `end_offset > 0`: satisfied when `quorum_offset() >= Some(end_offset - 1)` (covers both non-empty extents `[start, end)` and empty idle-shrunk extents where prior extents reached `start - 1`).
- Add `AckQueue::register_or_satisfy_seal_barrier(&self, barrier: PendingSealBarrier) -> Option<PendingSealBarrier>`:
  - Called **only on cold extent rollover** (once per 8–256 MiB or 30–300s timer, after `in_flight` has already been decremented).
  - Locks `self.inner`, calls `receive_pending()`, and checks whether `quorum_offset()` already satisfies `barrier` (handles `TimeBasedFlush` / `IdleShrink` where watermarks arrived seconds earlier, or fast Secondary ACKs during ~20 µs rollover). If satisfied, returns `Some(barrier)` immediately; otherwise pushes to `pending_seals` and returns `None`.
  - Clear `pending_seals` in `AckQueue::activate` (epoch change) and `AckQueue::deactivate` so superseded epochs never emit stale autonomous notifications.
- In `AckQueue::update_watermark` and `components/extent-node/src/downstream.rs` (`downstream_reader_inline`), drain satisfied `PendingSealBarrier` items under the existing `inner` lock, drop the lock, and call `store.complete_quorum_seal(barrier)`.

### 3. Rollover & Backpressure Dispatch
- In `components/extent-node/src/store/append.rs` (`dispatch_seal_outcome`):
  - Keep `send_forward_checksum` inline immediately on local seal so `ForwardChecksum` preserves strict FIFO order behind the extent's `ForwardBatch` frames.
  - Route both `SealOutcome::RolledOver` and `SealOutcome::SealedOnly` through `gate_seal_on_quorum`:
    - For `RF == 1` (`replica.is_standalone()`), call `complete_quorum_seal` immediately.
    - For `RF >= 2`, call `aq.register_or_satisfy_seal_barrier(...)` and invoke `complete_quorum_seal` if already satisfied.

---

## Pillar 2: Parallel Eager Replica Registration on CreateStream & Epoch Bump

### 1. Enable Secondary `RegisterExtent` on ExtentNode
- In `components/extent-node/src/store/register.rs` (`handle_register_extent`):
  - Remove the `role != ROLE_PRIMARY` rejection.
  - For both Primary (`role == 0`) and Secondary (`role >= 1`): validate epoch fences, call `try_create_stream`, register `extent_id` via `try_register_extent_if_absent(extent_id, start_offset, epoch, policy.min_capacity)`, clear older `forward_quarantine`, and publish `ReplicaInfo`.
  - When `role == ROLE_PRIMARY`: initialize `AckQueue`, cache `downstream_txs`, and clear `FLAG_INIT_FORWARD` on `extent_id` when `replication_factor >= 2` (since Secondaries already created `extent_id` via `RegisterExtent`).
  - When `role != ROLE_PRIMARY`: deactivate `AckQueue` and clear `downstream_txs`.

### 2. Restrict `ForwardInitExtent` Strictly to Within-Epoch Rollovers
- In `components/extent-node/src/store/forward.rs` (`handle_forward_init_extent`):
  - Require an existing Secondary `ReplicaInfo` at the **exact same `epoch`** and an existing `Stream` whose `max_offset() == start_offset` and `extent_id == replica.extent_id + 1` (or idempotent duplicate `extent_id == replica.extent_id`).
  - Delete `try_create_stream` from `handle_forward_init_extent`: `ForwardInitExtent` can never materialize an unknown stream or initialize a new epoch on a restarted node.

### 3. Parallel `register_epoch_replicas` in Stream Manager
- In `components/stream-manager/src/store.rs`:
  - Replace `register_primary` with `register_epoch_replicas(config, extent_id, start_offset, replicas: &[(String, u8)])`, dispatching `RegisterExtent` to Primary (`role = 0`, carrying `secondary_addrs`) and all Secondaries (`role = 1..`, empty `replica_addrs`) concurrently via `future::join_all` within the 1s timeout.
  - Require all replicas in `replicas` to ACK before flipping `mark_extent_primary_ready(stream_id, extent_id)` in `handle_create_stream`, `seal_and_advance_epoch`, and `ensure_epoch_primary_ready` (ensuring 100% of rows in `stream_replica` hold live RAM state so `RF=3` `fallback_seal_quorum` always has full replica participation).

### 4. Simplify `SealExtentNodePrepare` & Delete `has_primary_state`
- Remove `has_primary_state` from `SealExtentNodeResp` in `components/rpc/flatbuffers/protocol.fbs` and `components/rpc/src/frame/`.
- In `components/extent-node/src/store/seal.rs` (`handle_seal`):
  - Fence `(stream_id, epoch)` via `mark_epoch_sealed`.
  - If `streams.get(&stream_id)` is `None` or `replicas.get(&stream_id)` has no assignment covering `epoch`, return `Frame::seal_extent_node_resp_error(..., ErrorCode::UnknownStream, "replica state missing for epoch")` instead of fabricating `Ok(start_offset)`.
  - Only defer flush (`mark_seal_flush_pending`) when `self.primary_replica_at(stream_id, epoch).is_some()`.
- In `components/stream-manager/src/store.rs` (`resolve_committed_offset`):
  - Remove `PrimaryProbeFailure::RepliedWithoutState`: an in-place restarted Primary or Secondary now returns `SealExtentNodeRespError`, naturally triggering Secondary fallback or failing closed if quorum was lost.

---

## Pillar 3: Ordered Request-Response Lifecycle RPCs & Metadata Simplification

### 1. Wire Protocol Updates (`protocol.fbs` & `components/rpc`)
- Update `components/rpc/flatbuffers/protocol.fbs` and encode/decode/header modules under `components/rpc/src/frame/`:
  - Add `request_id: uint32` and `start_offset: uint64` to `UpdateExtentImmutable` (allow `new_extent_id = 0` for `SealedOnly` backpressure seals; reuse `UpdateExtentImmutable` idempotently once backpressure clears to register `new_extent_id`).
  - Add `request_id: uint32` to `UpdateExtentProgress` and `UpdateExtentFlushed`.
  - Add `UpdateExtentAck { request_id: uint32, stream_id: uint32, extent_id: uint32, epoch_active: bool }` and `UpdateExtentError { request_id: uint32, stream_id: uint32, error_code: ErrorCode }` to `Message`.
  - Add `request_id: uint32` to `ForwardFlushed` and add `ForwardFlushedAck { request_id: uint32, stream_id: uint32, extent_id: uint32 }` to `Message`.

### 2. Causal `Sealed -> Ack -> Flush -> Ack` in `StreamManagerClient` & `ExtentNode`
- In `components/extent-node/src/stream_manager_client.rs`:
  - Make `send_extent_update` send request frames with monotonic `request_id` and await `UpdateExtentAck` within `rpc_request_timeout`. An item leaves `pending_retry` **only after `UpdateExtentAck` is received**, eliminating silent kernel-socket loss on SM crash.
  - When `UpdateExtentAck` arrives for `ExtentUpdate::Sealed`:
    - If `epoch_active == true`, mark `FLAG_SM_SEAL_ACKED` on `sealed_extent_id` and call `store.enqueue_acked_flush(stream_id, sealed_extent_id, start_offset, end_offset, epoch)`.
    - If `epoch_active == false` (SM already sealed the epoch), mark `FLAG_SM_SEAL_ACKED` without autonomous flush (SM's `SealExtentNodeCommit` / DR `FlushExtent` owns flushing sealed epochs).
  - Remove the synthetic `Heartbeat(request_id = 0)` shutdown barrier hack in `update_session` — real `UpdateExtentAck` responses directly confirm DB durability.
- In `components/extent-node/src/lib.rs` (`ExtentNode::stop`):
  - Order shutdown deterministically: (1) stop accept loop & tick task, (2) reconcile quorum-sealed extents and flush pending `UpdateExtentImmutable` RPCs via `StreamManagerClient` so all `FlushRequest`s are enqueued, (3) signal `flusher_shutdown_tx` and await `flusher_handle`, (4) stop `StreamManagerClient` (draining `UpdateExtentFlushed` ACKs + `Disconnect`), (5) shut down `downstream`.
- In `components/stream-manager/src/store.rs` (`broadcast_forward_flushed`) and `components/extent-node/src/store/forward.rs` (`handle_forward_flushed`):
  - Return `ForwardFlushedAck` from `handle_forward_flushed` and deliver `ForwardFlushed` via `en_pool.send_request` with bounded retries (3 attempts, matching `SealExtentNodeCommit`) instead of fire-and-forget `send_no_response`.

### 3. Stream Manager Metadata & Flusher Simplification
- In `components/extent-node/src/s3_flusher.rs`:
  - Remove `sm_directed: bool` from `FlushRequest` and delete the pre-upload and post-upload `is_epoch_sealed` suppression checks: every extent in `s3_flusher` now has an immutable range proven either by full write-quorum rollover + SM seal ACK, or by SM `SealExtentNodeCommit` / `FlushExtent`.
- In `components/stream-manager/src/metadata.rs`:
  - Simplify `record_extent_sealed`: use the explicit `start_offset` from `UpdateExtentImmutable` (delete predecessor `end_offset` inference and `start_offset = 0` placeholder fixups); handle `new_extent_id == 0` (`SealedOnly`) cleanly and insert `new_extent_id > 0` when created/resumed.
  - Simplify `record_extent_flushed`: delete the missing-row `None => INSERT ... Flushed` branch and out-of-order `ExtentState::Mutable => Flushed` branch; enforce the strict `Immutable -> Flushed` (and idempotent `Flushed -> Flushed`) state transition at exact `(epoch, start_offset, end_offset)`.
  - Simplify `bump_epoch_and_seal_allocate`: delete `flushed_floor` upward clamping and `DELETE FROM extent` unreplicated-rollover pruning (impossible once autonomous seals/flushes are quorum-gated), keeping clean atomic predecessor upsert, target `Active`/`Sealed` seal with `commit_pending = 1`, 0-record `Flushed` shortcut, and successor allocation (`primary_ready = 0`).

---

## Dead-Code & Workaround Pruning Summary

- **Wire protocol**: Remove `SealExtentNodeResp.has_primary_state`; upgrade `UpdateExtent*` and `ForwardFlushed` from fire-and-forget to request-response.
- **ExtentNode**: Remove `FlushRequest.sm_directed` and mid-flush epoch suppression in `components/extent-node/src/s3_flusher.rs`; remove absent-stream `Ok(start_offset)` fabrication in `components/extent-node/src/store/seal.rs`; remove stream creation in `handle_forward_init_extent` in `components/extent-node/src/store/forward.rs`; remove fake `Heartbeat` barrier in `components/extent-node/src/stream_manager_client.rs`.
- **Stream Manager**: Remove `PrimaryProbeFailure::RepliedWithoutState` in `components/stream-manager/src/store.rs`; remove `flushed_floor` clamping, unreplicated extent `DELETE` pruning, predecessor `start_offset` guessing, `start_offset = 0` backfills, missing-row flush inserts, and `Active -> Flushed` out-of-order transitions in `components/stream-manager/src/metadata.rs`.
- **Documentation**: Update `docs/design.md` and `docs/frame-format.md` to reflect eager replica registration, quorum-gated rollover seal/flush, and ACKed lifecycle RPCs.

---

## Verification & Benchmark Plan

- **Protocol & Store Unit Tests**:
  - Update frame round-trip tests in `components/rpc/src/frame/tests.rs` for `UpdateExtentAck`, `ForwardFlushedAck`, explicit `start_offset` on `UpdateExtentImmutable`, and removal of `has_primary_state`.
  - Add unit tests in `components/extent-node/src/ack_queue.rs` and `components/extent-node/src/store/tests.rs` verifying: (a) `ExtentFull` rollover accepts writes on `E2` immediately while `E1`'s `UpdateExtentImmutable` + `FlushRequest` stay gated until Secondary `Watermark` reaches `end_offset - 1`, (b) `TimeBasedFlush` / `IdleShrink` with already-acked watermarks satisfy immediately, (c) epoch seal clears unquorumed barriers, and (d) `handle_seal` on an absent/restarted node returns `UnknownStream` error.
- **Live MySQL/S3 Integration Tests**:
  - Update and run `tests/failover_and_readiness_integration.rs`, `tests/record_extent_flushed_integration.rs`, `tests/s3_flush_integration.rs`, `tests/replication_integration.rs`, and `tests/en_outage_recovery_integration.rs` to validate parallel eager `RegisterExtent`, in-place restart recovery without `has_primary_state`, strict `Sealed -> Flushed` causal ordering, and graceful shutdown flush draining.
- **Hot-Path Latency & Throughput Verification**:
  - Run `components/extent-node/benches/store_append.rs`, `benches/pipeline_append.rs`, and `benches/concurrent_multi_stream.rs` across `RF=1`, `RF=2`, and `RF=3` (including small extents forcing frequent `ExtentFull` rollovers) to verify zero throughput or p99 latency regression.
