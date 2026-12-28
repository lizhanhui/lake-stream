# Raft + RocksDB Metadata Seal Latency Optimization Plan

## 1. Problem Statement & Empirical Baseline

During the `v0.24.0` (`develop @ ea0381f`) dual-backend SLA benchmark across `tx.dev` (`9.134.132.135`), `tx2.dev` (`9.134.135.80`), and `tx3.dev` (`21.6.29.178`), both metadata backends passed all 12 failover scenarios (`A1`–`A8`, `B1`–`B4`) with **0** lost acknowledged records (`missing_acked = 0`, `gaps = 0`, `corrupted = 0`), but the **Raft + RocksDB** backend exhibited **~35–45 ms** longer seal/re-expand latency than **MySQL**:

- Sustained active Write RTO: **51–98 ms** (Raft) vs **31–48 ms** (MySQL)
- Fast crash-restart Write RTO (`A3`/`A4`): **82–112 ms** (Raft) vs **32–58 ms** (MySQL)
- `RF = 3` rejoin re-expand gap (`A2`/`A6`/`B2`): **59–111 ms** (Raft) vs **27–54 ms** (MySQL)

### 1.1 Millisecond Decomposition (`sm_A1-tx2.log`, Primary Crash on `s2` / `s5`)

| Seal Stage (SM Leader Timestamps) | MySQL (`s2`/`s5`) | Raft (`s2`/`s5`) | Delta | Operations Inside Stage |
|---|---:|---:|---:|---|
| 1. Pre-checks + Phase 1 EN probe | `2.7–3.0 ms` | `3.1 ms` | `+0.2 ms` | 6 metadata reads + EN `Connection refused` / Secondary seal (`~0.5 ms`) |
| 2. Allocator + `bump_epoch_and_seal_allocate` | `12.2–12.9 ms` | `12.5 ms` *(20.8 ms queued)* | `+0–8 ms` | 3 allocator reads + **Raft commit #1** |
| 3. Transition claim + reads + `RegisterExtent` | `8.3–9.4 ms` | **`42.2 ms`** | **`+33 ms`** | 2 transition reads + **Raft commit #2** (`claim_activation`) + 4 reads + EN `RegisterExtent` (`~0.5 ms`) |
| 4. `mark_ready_if_current` | `4.2–7.7 ms` | **`14.3 ms`** | **`+8 ms`** | **Raft commit #3** + 2 trailing `get_transition` reads + synchronous `list_pending_phase2_up_to_epoch` |
| **Total SM seal → `Ready`** | **`29.5–30.9 ms`** | **`72.0 ms`** | **`+41.5 ms`** | Matches client Write RTO (`36–37 ms` vs `79 ms`) |

Measured 4 KiB `fdatasync` latency on `/data/sla-run` (inter-host ping RTT is `0.18–0.32 ms`):
- `tx.dev`: `p50 = 2.03 ms`, `p90 = 2.92 ms`
- `tx2.dev`: `p50 = 1.96 ms`, `p90 = 2.26 ms`
- `tx3.dev`: `p50 = 3.91 ms`, `p90 = 5.45 ms`

---

## 2. Root Causes

1. **Three sequential `fdatasync`s per Raft commit (Item 1):**
   - `RocksLogStore::append()` calls `db.write_opt(batch, sync=true)` (`~2.0–2.9 ms`, overlapped with follower `AppendEntries` + `tx2` sync).
   - `RocksLogStore::save_committed()` calls `put_cf_opt(..., sync=true)` (`+2.0–2.9 ms`) **synchronously inside OpenRaft's `RaftCore::run_save_committed_and_apply` loop**, stalling all incoming `client_write` proposals and `ReadIndex` heartbeats while waiting on disk.
   - `RocksStateMachine::apply()` calls `db.flush_wal(true)` (`+2.0–2.9 ms`) at the end of every batch, even though the committed log entries are already durably synced in `CF_RAFT_LOGS` on the **same RocksDB WAL**.
2. **Three serialized Raft commits per seal (Item 2):**
   - `bump_epoch_and_seal_allocate` inserts the `epoch_transition` row in `ActivationState::Allocated`.
   - `drive_activation` immediately proposes a second commit (`claim_activation`: `Allocated → Registering`).
   - After `RegisterExtent` (`~0.5 ms`), `drive_activation` proposes a third commit (`mark_ready_if_current`: `Registering → Ready`).
3. **Sixteen serialized `ReadIndex` quorum round-trips per seal (Items 3 & 4):**
   - Every `MetadataStore` read in `RaftMetadataBackend` calls `raft.ensure_linearizable(ReadPolicy::ReadIndex)`, forcing a quorum heartbeat RTT + `RaftCore` queue round-trip.
   - One seal executes 6 pre-Phase-1 reads (including duplicate `get_replicas`), 3 allocator reads, 6 post-bump reads before `RegisterExtent` (re-reading `stream_row`, `replicas`, `extent`, and transition rows that the caller already holds in memory), and 3 post-Ready reads (`get_transition` × 2 + `list_pending_phase2_up_to_epoch`).
4. **JSON + Base64 encoding in `CF_RAFT_LOGS` (Item 5):**
   - `RocksLogStore` serializes every `Entry<SmRaftTypeConfig>` with `serde_json::to_vec`, which base64-encodes the FlatBuffers `StampedCommand` payload inside a JSON object (`+33%` size inflation plus JSON/base64 encode & decode CPU on every append, replication read, and replay).

---

## 3. Optimization Design (Items 1–5)

### Item 1 — Remove Redundant WAL `fsync`s in `save_committed()` and `apply()`
- **Files:** `components/stream-manager/src/metadata/raft/log_store.rs`, `components/stream-manager/src/metadata/raft/state_machine.rs`
- **Changes:**
  - `RocksLogStore::save_committed`: write/delete `KEY_RAFT_COMMITTED` with `set_sync(false)` instead of `set_sync(true)`.
  - `RocksStateMachine::apply`: remove the trailing `db.flush_wal(true)`.
  - Keep `set_sync(true)` on `append()`, `save_vote()`, `truncate_after()`, and `purge()`.
- **Crash-safety invariant:**
  - Every Raft log entry in `CF_RAFT_LOGS` and every `vote` in `CF_RAFT_METADATA` is still `fsync`ed before acknowledging `append`/`vote`.
  - Each applied entry updates its domain CFs and `KEY_SM_LAST_APPLIED` atomically in a single `WriteBatch` on the **same RocksDB WAL**.
  - On sudden crash, any unsynced WAL suffix of `apply()` rolls back both domain mutations and `KEY_SM_LAST_APPLIED` together; on reboot, OpenRaft sees `last_applied < committed` (or `< last_log_id` after the leader commits its new-term blank entry) and deterministically replays the unapplied entries from synced `CF_RAFT_LOGS`.
  - `purge()` writes to the same WAL with `set_sync(true)`, guaranteeing all prior `apply()` writes are durable on disk before any purged log entries disappear.

### Item 2 — Pre-Claim `Registering` Atomically Inside `bump_epoch_and_seal_allocate`, `bump_epoch_if_unready`, and `create_stream_with_initial_extent`
- **Files:**
  - `components/stream-manager/flatbuffers/sm_raft.fbs`
  - `components/stream-manager/src/metadata/types.rs`
  - `components/stream-manager/src/metadata.rs`
  - `components/stream-manager/src/metadata/mysql/{epoch_transition.rs,epoch_seal.rs,streams.rs}`
  - `components/stream-manager/src/metadata/raft/{types.rs,apply.rs,mod.rs}`
  - `components/stream-manager/src/store/{seal_advance.rs,epoch_reconciler.rs,startup_and_register.rs,node_and_stream_handlers.rs}`
- **Changes:**
  - Add additive optional `claim_owner: string` field to `CmdCreateStream` and `CmdBumpEpochAndSealAllocate` in `sm_raft.fbs`.
  - Preserve existing public `create_stream_with_initial_extent`, `bump_epoch_and_seal_allocate`, and `bump_epoch_if_unready` signatures (passing `claim_owner = None` → inserts `ActivationState::Allocated`, keeping 100% compatibility with existing tests).
  - Add `_claimed` variants returning both the pre-claimed `EpochTransitionRow` (inserted directly in `ActivationState::Registering`, `owner = Some(actor)`, `register_attempts = 1`, `activation_version = 1`, `version = 1`, `lease_updated_at = now`) and, for epoch bumps, the stream's `EpochBootstrap` (`timestamp_floor_ms`, `trim_offset`, `producer_state`) computed atomically inside the same TX / `apply()` call.
  - Add `StreamManagerStore::drive_preclaimed_transition_until(...)`: skips `get_advance_transition`, `get_transition`, `claim_activation`, and all 4 `register_transition_replicas` reads — directly dispatches parallel `RegisterExtent` RPCs using the caller's in-memory `(stream_row, new_replicas, new_extent_id, bootstrap)`, then calls `mark_ready_if_current(&claimed)`.
  - On `RegisterExtent` failure, falls back cleanly to `fail_activation(&claimed, ...)`; on Leader SM crash before `RegisterExtent`, the existing `1200 ms` `REGISTERING_LEASE_MS` reclaimer recovers identically.
  - Eliminate trailing redundant `get_transition()` reads after `mark_ready_if_current` succeeds, and run best-effort `spawn_ready_predecessor_phase2` asynchronously so it does not block returning `(new_epoch, new_primary)` to the client.

### Item 3 — Bundle Pre-Seal & Allocator Reads and Eliminate Duplicate Lookups
- **Files:**
  - `components/stream-manager/src/metadata/types.rs`
  - `components/stream-manager/src/metadata.rs`
  - `components/stream-manager/src/metadata/raft/{queries.rs,mod.rs}`
  - `components/stream-manager/src/metadata/mysql/{discovery.rs,node_metrics_and_lease.rs}`
  - `components/stream-manager/src/allocator.rs`
  - `components/stream-manager/src/store/{seal_advance.rs,seal_resolution.rs}`
- **Changes:**
  - Add `SealContext` and `MetadataStore::get_seal_context(stream_id, expected_epoch)`:
    - On Raft: executes **1** `read_linearizable` `SnapReader` snapshot fetching `stream_row`, `mutable_extent` (or `latest_extent_at_epoch`), `is_epoch_ready`, `replicas`, and `has_unflushed_immutable_extents_at_epoch`.
    - On MySQL: fetches `stream_row` and runs the companion lookups concurrently via `tokio::try_join!` (eliminating redundant `get_stream_epoch` + `get_stream` round-trips).
  - Pass `&old_replicas` directly into `resolve_committed_offset_with_replicas(...)` so `seal_resolution.rs` does not issue a duplicate `get_replicas` query.
  - Add `AllocationSnapshot` and `MetadataStore::get_allocation_snapshot()`:
    - On Raft: **1** `read_linearizable` `SnapReader` snapshot fetching `alive_nodes`, `all_node_metrics`, and `primary_counts`.
    - On MySQL: runs all 3 queries concurrently via `tokio::try_join!`.

### Item 4 — OpenRaft Caller-Side Local Lease Reads with Bounded Quorum Fallback
- **Files:** `components/stream-manager/src/metadata/raft/mod.rs`
- **Changes:**
  - Enable `enable_local_lease_read: Some(true)` in `OpenRaftConfig`.
  - Add `ensure_linearizable_lease()` using `self.raft.get_local_read_linearizer(LinearizerOption::new(None, true).with_wait_timeout(leader_lease.min(request_timeout))).await?` followed by bounded `linearizer.try_await_ready(&self.raft, Some(remaining)).await` and use it in `RaftMetadataBackend::read_linearizable()`. This keeps the zero-RTT caller-side cached lease path while letting `RaftCore` broadcast an on-demand heartbeat and wait up to `min(leader_lease, request_timeout)` when the cached lease is missing or stale (e.g., immediately after leader election).
  - Keep strict `ReadPolicy::ReadIndex` (`ensure_linearizable()`, also bounded by `request_timeout` on both quorum wait and `try_await_ready`) on `ping_local()`, `try_acquire_leadership()` / `renew_leadership()`, `get_cluster_drain_safety_local()`, and `router.rs` self-hint leadership verification so `/readyz` and lease-loss fencing actively verify live quorum connectivity.
- **Safety:** OpenRaft maintains a leader lease bounded by `election_timeout_max` and guarantees followers do not vote or campaign while the leader lease is active (including after restart). If the leader loses quorum, the lease expires and `get_local_read_linearizer` falls back to RaftCore and fails closed within `min(leader_lease, request_timeout)`.

### Item 5 — Compact Binary Encoding for `CF_RAFT_LOGS`
- **Files:** `components/stream-manager/src/metadata/raft/log_store.rs`
- **Changes:**
  - Encode `Entry<SmRaftTypeConfig>` with a 26-byte fixed binary header + raw FlatBuffers payload bytes:
    `[version: u8 = 0x01][term: u64 LE][node_id: u64 LE][index: u64 LE][kind: u8][payload...]`
    where `kind = 0` (`Blank`), `1` (`Normal`, raw FlatBuffers bytes without JSON/base64), `2` (`Membership`, JSON bytes).
  - Keep backward-compatible decoding (`bytes[0] == b'{'` falls back to `serde_json::from_slice`) so existing RocksDB directories upgrade seamlessly.

---

## 4. Expected Impact & Verification Plan

| Metric | Pre-Opt Raft | Target Post-Opt Raft | Pre-Opt MySQL | Target Post-Opt MySQL |
|---|---:|---:|---:|---:|
| Raft commits per seal | 3 | **2** (`bump+claim`, `mark_ready`) | 3 TXs | **2 TXs** |
| Leader `fdatasync`s per Raft commit | 3 | **1** (`append` only) | 1 | 1 |
| `ReadIndex` quorum RTTs per seal | 16 | **0** *(2 local `LeaseRead`s)* | — | — |
| `A1`/`B1` Write RTO (Primary / Secondary) | `79–89 ms` | **`~20–35 ms`** | `36–48 ms` | **`~22–35 ms`** |
| `A2`/`A6`/`B2` `RF=3` Rejoin Re-expand Gap | `59–111 ms` | **`<= 45 ms`** | `27–54 ms` | **`<= 40 ms`** |

### Verification Steps
1. Unit & conformance tests:
   - `cargo test -p stream-manager` (including `RocksLogStore` binary codec + OpenRaft log suite, `RocksStateMachine`, `raft_metadata_conformance`)
   - `cargo test --test raft_multi_sm_failover`
   - `cargo test --test failover_and_readiness` (if MySQL is reachable)
2. Release build and full live 3-host SLA re-run (`A1`–`A8`, `B1`–`B4` for both MySQL and Raft + RocksDB, plus 3-node Raft election) on `tx.dev`, `tx2.dev`, and `tx3.dev` using `/data/sla-cluster/run_sla_meta.sh`.
3. Re-run seal stage timestamp decomposition on `sm_A1-tx2.log` / `sm_A2-tx2.log` / `sm_B1-tx2.log` and record verified results in `docs/testing/sla.md`.
