# Architectural Comparison: Lake Stream vs. WAS, Pangu, and Tectonic

This document analyzes why Lake Stream encountered a concentrated set of distributed-systems corner cases during production-readiness hardening, comparing its architectural choices against three well-known production storage systems: **Windows Azure Storage (WAS)**, **Alibaba Pangu**, and **Facebook Tectonic**.

---

## Executive Summary

The corner cases discovered across the five production-readiness review rounds were not random implementation mistakes—they stemmed directly from **five specific architectural departures** from WAS, Pangu, and Tectonic.

Those three systems aggressively trade a small amount of cold-path latency or storage hardware cost to preserve **simple, ironclad invariants** (single-source-of-truth metadata, fail-stop sealing, disk-durable storage nodes). Lake Stream instead combined **volatile RAM + S3** with **broadcast majority quorum** and several **cold-path optimizations** (autonomous unquorumed rollover, lazy Secondary initialization, and fire-and-forget control messages). While the first two choices deliver Lake Stream's core economic and latency advantages, the cold-path optimizations broke classical Master/ChunkServer invariants and pushed substantial complexity into failure recovery.

---

## 1. Design Comparison Matrix

| Dimension | WAS / Pangu / Tectonic | Lake Stream | Corner Cases Directly Caused |
|---|---|---|---|
| **1. Extent creation & rollover** | **Master allocates every extent/block.** A chunk is sealed and its exact committed length is persisted in the Master *before* the next chunk opens. | **Primary autonomously rolls over** (`E1 → E2 → E3`) on `ExtentFull`, sends fire-and-forget `UpdateExtentSealed`, and begins flushing `E1` to S3 **before Secondary quorum catches up**. | Reconciliation metadata gaps (`ISSUE3-002`); overlapping extent ranges when fallback seal lowers `E1` below autonomous `UpdateExtentSealed` (`blocking.md #6`, `ISSUE4-001`); wider autonomous S3 flushes (`0_10.dat`) & resurrected pruned extents (`ISSUE5-001`); out-of-order concurrent S3 flush (`E2` flushed before `E1`) leaving `E1` un-lowered and pinning Secondary memory (`ISSUE5-002`). |
| **2. Replica initialization** | **Eager initialization.** All replicas (or chain nodes) explicitly open the extent/block before any write is accepted. | **Lazy Secondary creation** (`ForwardInitExtent` on the first `Forward` frame), avoiding parallel registration RPCs on creation/failover. | Absent Secondaries had to return `Ok(start_offset)` on `SealPrepare`, allowing delayed `ForwardInitExtent` to still ACK an old epoch (`ISSUE-001`); an in-place restarted Primary looked identical to a lazily uninitialized Secondary and truncated acknowledged writes (`ISSUE3-001`); 0-record extents never materialized on Secondaries and looped in the DR flush scanner (`blocking.md #13`). |
| **3. Storage node durability** | **Local disk/SSD-backed nodes.** A process restart on the same host/IP preserves all chunks and committed lengths on local disk. | **Pure volatile RAM** (no local WAL or disk). An in-place container restart wipes memory while preserving the same `node_id` and pod IP. | Required per-process `incarnation_id` + `stream_replica.node_incarnation` + `SealExtentNodeResp.has_primary_state` (`ISSUE3-001`, `ISSUE5-003`); hard atomic `ArenaBudget` / `ArenaReservation` (`ISSUE-004`, `OPEN-001`); `Extent::reset()` recycled-index bounds (`blocking.md #4`); coordinated `ForwardFlushed` eviction gating (`blocking.md #5`); and S3 flush backpressure. |
| **4. Replication & failure model** | **Fail-stop all-replica commit** (WAS chain replication; Pangu/Tectonic seal immediately on *any* replica timeout/error). Every live replica of an active chunk holds identical committed data. | **Broadcast majority quorum** (`RF=3` ACKs on `Primary + 1 of 2 Secondaries`, allowing the 3rd replica to lag or quarantine while writes continue). | Divergent replica frontiers requiring strict intersecting fallback quorum (`fallback_seal_quorum`), downward `correct_seal_offset`, partial vs. canonical S3 object keys, byte-bounded `DownstreamSender` to prevent slow-secondary slab pinning, and self-healing for quarantined Secondaries under `RF >= 3` (`blocking.md #15`). |
| **5. Durability tiering & control plane** | **Synchronous local disk durability** (background erasure coding runs only on already-immutable, disk-durable chunks) + **single-owner Paxos/Raft Master state machine** (atomic in-memory transitions). | **Async `Sealed → Flushed` S3 tier** + **stateless multi-SM over MySQL** executing multi-step DB + RPC workflows without a single in-memory state machine. | Successor metadata committed before Primary `RegisterExtent` ACK requiring `extent.primary_ready` (`ISSUE-003`) and atomic `(Epoch, String)` readiness return (`OPEN-004`); retryable lease-backed failover (`ISSUE-007`, `ISSUE3-003`, `ISSUE4-004`); durable `extent.commit_pending` Phase 2 Commit retries (`ISSUE5-001`); stale-sealed DR flush coordination (`ISSUE-008`); multipart abort cleanup (`ISSUE-009`); and graceful shutdown flush drain. |

---

## 2. ROI Assessment: Core Value vs. Accidental Complexity

Not all five departures carry the same engineering return on investment.

### 2.1 High-ROI Choices (Worth the Complexity)

1. **Volatile RAM + S3 without local block storage**
   - This is the core economic premise of Lake Stream: replacing expensive replicated NVMe/EBS volumes with stateless RAM for hot data and cheap object storage (S3) for cold durability.
   - The inherent protocol costs—`incarnation_id` restart detection, hard atomic `ArenaBudget`, per-chunk CRC32 cold reads, and a durable `Sealed → Flushed` DR pipeline—are necessary, bounded, and now implemented and verified.

2. **Broadcast majority quorum (`RF=3`)**
   - Unlike WAS chain replication (whose write latency is the sum/worst of all replicas in the chain), broadcast majority quorum ACKs on `Primary + fastest 1 of 2 Secondaries`.
   - On the 3-node cross-machine testbed, this delivers **2.2× higher single-stream throughput** and **-55% lower average latency** at `RF=3` compared to `RF=2` (`143k` vs. `65.5k ops/s`, `435 µs` vs. `962 µs` at 1 KiB).

### 2.2 Low-ROI Choices (Disproportionate Source of P0/P1 Defects)

Roughly **half** of all P0/P1 defects across the review rounds (`ISSUE-001`, `ISSUE3-001`, `ISSUE3-002`, `blocking.md #6`, `blocking.md #13`, `ISSUE4-001`, `ISSUE5-001`, `ISSUE5-002`) stemmed from **three cold-path optimizations** that yield negligible hot-path benefit:

1. **Autonomously sealing and flushing extents before Secondary quorum catches up**
   - A 64–256 MiB extent rolls over roughly once every **1–10 seconds** per stream.
   - Because Lake Stream seals locally on `ExtentFull`, notifies SM (`UpdateExtentSealed`), and starts S3 upload *before* the sealed extent's `AckQueue` reaches quorum, MySQL and S3 can observe unacknowledged tails that surviving Secondaries do not hold—leading to overlapping extent ranges, wider S3 uploads, and lowered-range mismatches on fallback seals.
   - Waiting for the sealed extent's `AckQueue` quorum to drain (typically `< 1 ms`) before notifying SM or enqueuing `s3_flusher` would cost **~0% steady-state throughput** while making unacknowledged-tail metadata divergence impossible by construction.

2. **Lazy Secondary creation (`ForwardInitExtent`)**
   - Omitting Secondary registration during `CreateStream` / epoch failover saves zero wall-clock RTTs compared to registering all replicas in parallel (`join_all`) during cold stream creation or failover.
   - In exchange, it created fundamental ambiguity between *"lazily uninitialized Secondary"* and *"crashed & restarted Primary/Secondary"*, directly driving `ISSUE-001`, `ISSUE3-001`, and `blocking.md #13`.

3. **Fire-and-forget lifecycle notifications (`UpdateExtentSealed`, `UpdateExtentFlushed`, `ForwardFlushed`)**
   - WAS, Pangu, and Tectonic execute extent lifecycle transitions as ordered request-response RPCs against the Master.
   - Fire-and-forget async notifications introduce reordering and loss (`flushed_then_sealed`, missing `sealed_at`, resurrected rows, and dropped `ForwardFlushed` evictions), requiring defensive upsert logic and periodic reconciliation scans.

---

## 3. Recommended Structural Simplifications (Future Roadmap)

All identified corner cases have been closed within the current protocol (as of `83f130b`, verified by 223 workspace unit tests, 25 live MySQL/S3 integration tests, and zero hot-path performance regression). If future work aims to **structurally shrink the protocol state space** so new features cannot re-introduce recovery interactions, the two highest-leverage simplifications—neither of which penalizes hot-path append throughput—are:

1. **Quorum-drain before autonomous seal notification & S3 flush:**
   - On autonomous `ExtentFull` / `TimeBasedFlush` rollover, continue accepting appends on the new successor extent immediately (zero hot-path stall), but defer `UpdateExtentSealed` and `s3_flusher` enqueue for the sealed extent until its `AckQueue` quorum watermark reaches `sealed_end_offset`.
   - **Invariant gained:** Every extent recorded as `Sealed` in MySQL or uploaded to S3 is guaranteed to exist on a write quorum of replicas, eliminating the entire class of fallback-below-recorded-offset bugs (`#6`, `ISSUE4-001`, `ISSUE5-001`, `ISSUE5-002`).

2. **Parallel eager replica registration on `CreateStream` and epoch bump:**
   - Send `RegisterExtent` concurrently to Primary and all Secondaries during stream creation and failover (1 parallel RTT on cold paths only), keeping `ForwardInitExtent` only for within-epoch autonomous rollovers (or replacing it with SM-coordinated rollovers).
   - **Invariant gained:** An absent stream/extent on any ExtentNode unambiguously proves process restart/data loss, simplifying seal fencing and eliminating lazy-empty-replica edge cases (`ISSUE-001`, `ISSUE3-001`, `#13`).
