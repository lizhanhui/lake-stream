# Architectural Comparison: Lake Stream vs. WAS, Pangu, and Tectonic

This document analyzes why Lake Stream encountered a concentrated set of distributed-systems corner cases during production-readiness hardening, comparing its architectural choices against three well-known production storage systems: **Windows Azure Storage (WAS)**, **Alibaba Pangu**, and **Facebook Tectonic**.

---

## Executive Summary

The corner cases discovered across the five production-readiness review rounds were not random implementation mistakes—they stemmed directly from **five specific architectural departures** from WAS, Pangu, and Tectonic.

Those three systems aggressively trade a small amount of cold-path latency or storage hardware cost to preserve **simple, ironclad invariants** (single-source-of-truth metadata, explicit master-managed chunk sealing, disk-durable storage nodes). Lake Stream initially combined **volatile RAM + S3** and **Primary-driven broadcast majority quorum** with three **cold-path shortcuts** (autonomous unquorumed rollover/flush, lazy Secondary initialization, and fire-and-forget lifecycle control messages).

While the first two choices deliver Lake Stream's core economic and latency advantages, the three cold-path shortcuts broke classical Master/ChunkServer invariants and pushed substantial complexity into failure recovery. **All three cold-path shortcuts have now been eliminated** ([docs/plan/structural-simplication.md](plan/structural-simplication.md), commits `ae64d4b`..`3c0e20a`), restoring clean invariants with **zero hot-path latency or throughput regression**.

---

## 1. Design Comparison Matrix

| Dimension | WAS / Pangu / Tectonic | Lake Stream (Current — Post-Simplification) | Historical Corner Cases & Resolution |
|---|---|---|---|
| **1. Extent creation & rollover** | **Master allocates every extent/block.** A chunk is sealed and its exact committed length is persisted in the Master *before* the next chunk opens. | **Local rollover (~10 µs) + quorum-gated seal/flush (`PendingSealBarrier`).** The successor extent opens immediately in RAM so appends never stall, while `UpdateExtentSealed` and `s3_flusher` wait off-path until `AckQueue` confirms write quorum (`Primary + RF/2 Secondaries`) for `[start_offset, end_offset)`. | Previously, unquorumed rollover/flush caused reconciliation gaps (`ISSUE3-002`), overlapping ranges (`#6`, `ISSUE4-001`), wider S3 uploads (`ISSUE5-001`), and un-lowered `Sealed` extents (`ISSUE5-002`). Quorum-gating guarantees every `Sealed`/`Flushed` row in MySQL exists on surviving Secondaries, allowing deletion of `flushed_floor` clamping, unreplicated-rollover `DELETE` pruning, and `FlushRequest.sm_directed` suppression. |
| **2. Replica initialization** | **Eager initialization.** All replicas (or chain nodes) explicitly open the extent/block before any write is accepted. | **Parallel eager `RegisterExtent` (`join_all`, 1 cold-path RTT)** to Primary (`role = 0`) + all Secondaries (`role >= 1`) on `CreateStream` and epoch failover before setting `primary_ready = 1`. `ForwardInitExtent` is restricted strictly to within-epoch successor rollovers (`extent_id + 1`) on already-registered Secondaries. | Previously, lazy Secondary creation made a crashed/restarted node indistinguishable from an uninitialized Secondary (`ISSUE-001`, `ISSUE3-001`, `#13`). Now an absent stream/epoch unambiguously proves volatile state loss and returns `UnknownStream` on `SealExtentNodePrepare`, eliminating `SealExtentNodeResp.has_primary_state` and `PrimaryProbeFailure::RepliedWithoutState`. |
| **3. Storage node durability** | **Local disk/SSD-backed nodes.** A process restart on the same host/IP preserves all chunks and committed lengths on local disk. | **Pure volatile RAM** (no local WAL or disk). An in-place container restart wipes memory while preserving the same `node_id` and pod IP. | Handled cleanly via per-process `incarnation_id` + `stream_replica.node_incarnation` (plus `EnClientPool` incarnation-change socket eviction), fail-closed `UnknownStream` on absent-stream `SealPrepare`, hard atomic `ArenaBudget` / `ArenaReservation` (`ISSUE-004`, `OPEN-001`), `Extent::reset()` bounds (`#4`), ACKed `ForwardFlushed` eviction gating (`#5`), and S3 flush backpressure. |
| **4. Replication & failure model** | **Split across systems:** **WAS** uses fail-stop chain replication (all replicas commit sequentially; any timeout/error seals the extent). **Tectonic** uses client-driven parallel replication / RS erasure coding with chunk sealing on failure. **Alibaba Pangu 2.0** ([FAST '23](fast23-li-qiang_more.pdf), §3.3) uses **heavyweight client-driven majority-quorum "Chasing"** (`MinCopy = 2` of `MaxCopy = 3`, `2 × MinCopy > MaxCopy`), **Non-stop write** (seal failed chunk & immediately switch to a speculatively prefetched chunk), **Backup (hedged) reads**, and deterministic/probabilistic **Blacklisting**—buffering the chasing tail in client memory for window `t` and sealing/re-replicating only the lagging chunkserver if lag exceeds `k`. | **Primary-driven broadcast majority quorum** (`RF=3` ACKs on `Primary + 1 of 2 Secondaries`, allowing the 3rd replica to lag or quarantine while writes continue) + **hedged multi-replica reads** (`ClusterClient::read`). Thin client sends 1× payload to Primary instead of 3× client fan-out. | Shares Pangu's majority-quorum tail-latency benefits without heavyweight client 3× uplink amplification; unlike Pangu's client-buffered per-chunk chasing/re-replication, Primary-driven replication manages divergent frontiers server-side via strict intersecting `fallback_seal_quorum`, Phase-1 failed-node exclusion (`pick_nodes_excluding`), downward `correct_seal_offset`, partial vs. canonical S3 keys, byte-bounded `DownstreamSender` (32 MiB cap), and automatic recovery on epoch transition (`#15`). |
| **5. Durability tiering & control plane** | **Synchronous local disk durability** (background erasure coding runs only on already-immutable, disk-durable chunks) + **single-owner Paxos/Raft Master state machine**. | **Causal ACKed `Sealed → UpdateExtentAck → s3_flusher → Flushed → ForwardFlushedAck` pipeline** over stateless multi-SM + MySQL. | Previously, fire-and-forget `UpdateExtent*` / `ForwardFlushed` required out-of-order `Active → Flushed` transitions, missing-row flush inserts, predecessor `start_offset` guessing, and a synthetic `Heartbeat` shutdown barrier. Now `record_extent_flushed` enforces strict `Sealed → Flushed` at exact `(epoch, start_offset, end_offset)`, `UpdateExtentSealed` carries explicit `start_offset`, and `ForwardFlushed` uses bounded ACKed retries. |

---

## 2. ROI Assessment: Core Value vs. Accidental Complexity

Not all five departures carry the same engineering return on investment.

### 2.1 High-ROI Choices (Worth the Complexity)

1. **Volatile RAM + S3 without local block storage**
   - This is the core economic premise of Lake Stream: replacing expensive replicated NVMe/EBS volumes with stateless RAM for hot data and cheap object storage (S3) for cold durability.
   - The inherent protocol costs—`incarnation_id` restart detection, hard atomic `ArenaBudget`, per-chunk CRC32 cold reads, and a durable `Sealed → Flushed` DR pipeline—are necessary, bounded, and now implemented and verified.

2. **Primary-driven broadcast majority quorum (`RF=3`) + hedged reads**
   - Unlike WAS chain replication (whose write latency is the sum/worst of all replicas in the chain), broadcast majority quorum ACKs on `Primary + fastest 1 of 2 Secondaries`—achieving the same `2/3` tail-latency hedging as Pangu 2.0's client-side **Chasing** ([FAST '23](fast23-li-qiang_more.pdf), §3.3), while keeping clients thin (1× client→Primary payload instead of 3× client fan-out).
   - On the 3-node cross-machine testbed, this delivers **2.2× higher single-stream throughput** and **-55% lower average latency** at `RF=3` compared to `RF=2` (`143k` vs. `65.5k ops/s`, `435 µs` vs. `962 µs` at 1 KiB).

### 2.2 Low-ROI Choices (Now Eliminated)

Roughly **half** of all historical P0/P1 defects across the review rounds (`ISSUE-001`, `ISSUE3-001`, `ISSUE3-002`, `blocking.md #6`, `blocking.md #13`, `ISSUE4-001`, `ISSUE5-001`, `ISSUE5-002`) stemmed from **three cold-path shortcuts** that yielded negligible hot-path benefit. All three have been replaced by clean invariants:

1. **Autonomously sealing and flushing extents before Secondary quorum caught up — *Eliminated (Pillar 1)***
   - Previously, Primary notified SM (`UpdateExtentSealed`) and started S3 upload *before* the sealed extent's `AckQueue` reached quorum, letting MySQL and S3 observe unacknowledged tails missing from surviving Secondaries.
   - **Now:** Local rollover opens the successor extent immediately (~10 µs, zero append stall), while a `PendingSealBarrier` in `AckQueueInner` gates `UpdateExtentSealed` and S3 flush off-path until write quorum covers `[start_offset, end_offset)`.

2. **Lazy Secondary creation (`ForwardInitExtent`) — *Eliminated (Pillar 2)***
   - Previously, omitting Secondary `RegisterExtent` saved zero wall-clock RTTs compared to parallel `join_all` registration, while creating fundamental ambiguity between *"lazily uninitialized Secondary"* and *"crashed & restarted Primary/Secondary"*.
   - **Now:** SM eagerly registers Primary (`role = 0`) and all Secondaries (`role >= 1`) in parallel (`register_epoch_replicas`) before flipping `primary_ready = 1`, clears `FLAG_INIT_FORWARD` on the initial epoch extent (saving a frame on the first write of every epoch), restricts `ForwardInitExtent` strictly to within-epoch rollovers on already-registered Secondaries, and returns `ErrorCode::UnknownStream` on `SealExtentNodePrepare` when stream/epoch state is absent.

3. **Fire-and-forget lifecycle notifications (`UpdateExtentSealed`, `UpdateExtentFlushed`, `ForwardFlushed`) — *Eliminated (Pillar 3)***
   - Previously, unordered fire-and-forget notifications caused `flushed_then_sealed` races, missing `sealed_at`, resurrected rows, and dropped `ForwardFlushed` evictions.
   - **Now:** All extent lifecycle RPCs are ordered request-response (`UpdateExtentAck` / `UpdateExtentError`, `ForwardFlushedAck`), enforcing strict causal `Quorum Drain → UpdateExtentSealed → UpdateExtentAck → s3_flusher → UpdateExtentFlushed → UpdateExtentAck → ForwardFlushed → ForwardFlushedAck`.

---

## 3. Implemented Structural Simplifications & Verification (`ae64d4b`..`3c0e20a`)

All three pillars from [docs/plan/structural-simplication.md](plan/structural-simplication.md) have been implemented, dead workarounds pruned, and verified against unit, live MySQL/S3 integration, 3-node cross-machine performance, and ChaosBlade fault-injection suites:

### Summary of Pruned Accidental Complexity
- **Wire protocol (`components/rpc`)**: Removed `SealExtentNodeResp.has_primary_state`; added `request_id` + explicit `start_offset` to `UpdateExtentSealed`; added `UpdateExtentAck`, `UpdateExtentError`, and `ForwardFlushedAck`.
- **ExtentNode (`components/extent-node`)**: Removed `FlushRequest.sm_directed` and mid-flush epoch suppression in `s3_flusher.rs`; removed absent-stream `Ok(start_offset)` fabrication in `store/seal.rs`; removed stream creation in `handle_forward_init_extent` (`store/forward.rs`); removed the synthetic `Heartbeat` shutdown barrier in `stream_manager_client.rs`.
- **Stream Manager (`components/stream-manager`)**: Removed `PrimaryProbeFailure::RepliedWithoutState` and `EnClientPool::send_no_response` in `store.rs`; removed `flushed_floor` upward clamping, unreplicated-rollover `DELETE` pruning, predecessor `start_offset` guessing, zero-placeholder backfills, missing-row flush inserts, and out-of-order `Active → Flushed` transitions in `metadata.rs`; added `get_latest_extent_at_epoch` (for `SealedOnly` backpressure failover) and `Allocator::pick_nodes_excluding` (to exclude Phase-1 unresponsive nodes before heartbeat expiry).

### Verification Summary
- **Correctness tests:** All workspace unit tests pass (`227` tests across `common`, `rpc`, `server`, `client`, `stream-manager`, `extent-node`) and all `8` live MySQL/S3 integration suites pass.
- **3-node cross-machine performance ([docs/testing/profiling-kafka-throughput.md](testing/profiling-kafka-throughput.md)):** Zero hot-path regression across all 5 benchmark cells (`9-Stream RF=2 @ 1 KiB`: **`385.3k ops/s`**, `+4.5%` vs `e1f0f2e`; `9-Stream RF=3 @ 1 KiB`: **`296.7k ops/s`**, `+0.5%`; `9-Stream RF=2 @ 4 KiB`: **`475.1 MB/s`**, `+2.7%` with `0` errors; steady local rollovers **`9–15 µs`**; **`1,133 / 1,133` (`100%`)** extents flushed with valid `s3_key`).
- **3-node ChaosBlade verification (`12 / 12 PASS`):** Verified `D1`–`D4`, `P1`–`P3`, `F1`, `C3`, `K3`, `S1`, and `R1` (Primary `SIGKILL` + in-place restart + concurrent live reader) against shared Silo S3 on `tx1` — **`> 8.0M` ACKed records + `908k` live-read records verified with `0` missing, `0` corrupted, and `0` metadata offset gaps**. Note that under Pillar 3, during an extended SM/MySQL outage (`K3`/`S1`), the data plane continues writing autonomously up to `cache_extents × extent_capacity` and then cleanly backpressures until SM/MySQL recovers rather than flushing un-ACKed extents.
