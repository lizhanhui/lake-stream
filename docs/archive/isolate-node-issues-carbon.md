# Code Review: Graceful Restart & Panic Decommissioning (`503d5d2..821aa56`)

- **Reviewed range:** `503d5d218691bdb5375d57719fd56f9a8e2bb55b..821aa562620379fb21bfe08ec8e5fd95a77fba36` (10 commits on `feat/graceful-restart`: `be54a37` through `821aa56`)
- **Checked against:** `docs/design.md` (Scheduled Decommissioning & Graceful Node Isolation, Seal-and-New, S3 Flush, Stream Manager HA), `docs/plan/graceful-restart.md`, and `docs/lsctl.md`
- **Line numbers:** refer to `HEAD` (`821aa56`)

## Verdict

**Request changes before production rollout.**

The core `NodeState::Draining` lifecycle, incarnation-aware auto-rejoin, atomic `SealExtentNodePrepare` admission guard, and cold-read steering away from draining nodes are well-designed. However, interactions across local `SIGTERM` fallbacks, `seal_only_for_panic` / `seal_epoch_only`, `SealedOnly` client reads, concurrent multi-node `drain_safe` accounting, and the `30b1404` / `821aa56` patches introduce **silent S3 data loss, permanent stream bricking after graceful restarts, `InvalidOffset` read failures on `SealedOnly` streams, and permanent loss of `RF >= 3` redundancy**.

| Severity | Open |
|----------|------|
| P1 (blocker) | 6 |
| P2 | 3 |
| P3 | 1 |

---

## P1 Blockers (Data Loss, Stream Wedge, or Read Breakage)

### P1-1 [P1] Local `SIGTERM` durability fallbacks drop S3 data whenever Stream Manager is unreachable (or rejects stale-epoch `UpdateExtentSealed`)

**Where:**
- `components/extent-node/src/store/shutdown.rs:116-181` (`seal_standalone_s3_active_extents_for_shutdown_updates`, specifically `163-169`)
- `components/extent-node/src/store/shutdown.rs:205-339` (`seal_replicated_s3_primary_extents_for_shutdown`, specifically `299-303`)
- `components/extent-node/src/lib.rs:395-450` (`ExtentNode::stop`, Steps 4–6)
- `components/extent-node/src/stream_manager_client.rs:1137-1156` (`send_extent_update`)

**Failure scenario:**
1. `docs/design.md` (line 536) and `ExtentNode::stop()` (`components/extent-node/src/lib.rs:324-329`) rely on Step 4 specifically when SM is unreachable during `SIGTERM` (e.g., concurrent SM rollout, transient partition during Spot reclaim, or cluster-wide shutdown).
2. In production, `self.update_tx` is **always `Some(...)`** (`self.update_tx.is_none()` is only true in isolated store unit tests). Unlike `promote_pending_seal_flushes_for_shutdown` (`components/extent-node/src/stream.rs:2059-2060`), neither `seal_standalone_s3_active_extents_for_shutdown_updates` nor `seal_replicated_s3_primary_extents_for_shutdown` sets `FLAG_FLUSH_AUTHORIZED` (`mark_extent_flush_authorized`).
3. When SM is unreachable (or slow beyond the 2–5s `flush_pending_updates` wait), `update_loop` cannot receive `UpdateExtentAck { epoch_active: true }`, so `enqueue_acked_flush` never runs and `FLAG_FLUSH_AUTHORIZED` remains `false`.
4. Step 6 (`enqueue_all_authorized_flushes_for_shutdown`, `components/extent-node/src/lib.rs:442-450`) scans `stream.flush_authorized_extents()`, finds **0 extents**, immediately signals `flusher_shutdown_tx`, and shuts down `s3_flusher` with **zero S3 uploads** — losing 100% of acknowledged records in RAM even when S3 is healthy.
5. **Transient ~5s SM blip makes it even worse:** If SM recovers during Step 7 (`stop_updates()`), `update_loop` replays `UpdateExtentSealed` from `pending_retry`, transitioning the MySQL row to `Sealed` *after* `s3_flusher` has already exited — leaving a permanently `UNRECOVERABLE_SEALED_EXTENT` in MySQL whose sole copy exited without uploading.
6. Similarly, if `stream.epoch` concurrently advanced on SM before `UpdateExtentSealed` arrived, SM replies `UpdateExtentAck { epoch_active: false }` (`stream_manager_client.rs:1147`), skipping `enqueue_acked_flush`.

**Fix direction:**
- Mark `FLAG_FLUSH_AUTHORIZED` directly when sealing standalone `RF = 1` extents and quorum-bounded `RF >= 2` extents in Step 4 (without falsely setting `FLAG_SM_SEAL_ACKED` locally).
- Because `update_loop` is strictly FIFO, `UpdateExtentSealed` is still delivered ahead of `UpdateExtentFlushed` whenever SM is reachable or reconnects during the S3 upload drain, while guaranteeing the S3 object itself is always uploaded before exit.

**Test to add:** Start an `RF = 1` S3 stream and an `N = 2, RF = 2` S3 stream, append records, stop SM (or block SM port) while keeping S3 reachable, call `primary_en.stop().await`, and assert the canonical `.dat` objects exist in S3 (and if SM restarts mid-drain, MySQL reaches `Flushed`).

---

### P1-2 [P1] `seal_only_for_panic` (`30b1404`) fences the Primary EN before aborting on empty extents — permanently bricking idle/empty/`Memory` streams across `N=2, RF=2` restarts and breaking `lsctl isolate --mode panic --wait`

**Where:**
- `components/stream-manager/src/isolate.rs:145-178` (`seal_only_for_panic`)
- `components/extent-node/src/store/seal.rs:124, 234-250` (`handle_seal`)
- `components/extent-node/src/store/shutdown.rs:261-263, 286` (`seal_replicated_s3_primary_extents_for_shutdown`)
- `components/stream-manager/src/store.rs:2428-2460, 2646` (`seal_and_advance_epoch_with_mode`)
- `src/bin/lsctl.rs:570-576` (`is_node_fully_drained`)

**Failure scenarios:**
1. **MySQL-vs-EN split state & leaked `FLAG_SEAL_FLUSH_PENDING`:**
   - `resolve_committed_offset` (`isolate.rs:164`) sends `SealExtentNodePrepare` **before** line `176` checks `if end_offset <= sealed_start_offset && reconciled_extents.is_empty()`.
   - On the Primary EN (`seal.rs:124, 234, 246`), `expected_epoch` is now **permanently fenced** (`mark_epoch_sealed`), the active extent is sealed at `limit = 0`, and `FLAG_SEAL_FLUSH_PENDING` is set.
   - Returning `Ok(false)` skips `seal_epoch_only` and `spawn_seal_phase2_commits`: MySQL still advertises the extent as `Active`, `FLAG_SEAL_FLUSH_PENDING` is leaked forever on the Primary EN, and if the Secondary is later `unisolate`d without restarting, `heartbeat_checker` sees all replicas `Alive` at matching incarnations and never heals the fenced stream.
2. **Permanent stream bricking across full `N = 2, RF = 2` graceful restarts for every idle (>60s), empty, or `Memory` stream:**
   - Every S3 stream idle for `>= flush_interval_secs` (`60s` default) undergoes `TimeBasedFlush`, flushing `ExtentId(k)` `[0, N)` to S3 and opening an empty `Active` successor `ExtentId(k+1)` `[N, N)` in MySQL.
   - When both nodes on an `N = 2, RF = 2` cluster are stopped gracefully (`SIGTERM`) and restarted with new `incarnation_id`s:
     - Both `seal_only_for_panic` (`isolate.rs:176`) and `seal_replicated_s3_primary_extents_for_shutdown` (`shutdown.rs:261-263, 286`) skip `[N, N)` because `end == start`.
     - `ExtentId(k+1)` remains **`Active`** in MySQL.
     - When the two restarted nodes come online, `has_active_extent == true` bypasses the `Flushed` reopen fast-path (`store.rs:2646`), `resolve_committed_offset` receives `UnknownStream` from both fresh nodes, and `resolve_secondary_seal_quorum` fails every 3s forever — **permanently bricking every idle (>60s), newly created `[0, 0)`, or `Memory` stream in the cluster**.
3. **`lsctl isolate --mode panic --wait` hangs and exits non-zero whenever any empty S3 or `Memory` stream exists on the node:**
   - `is_node_fully_drained` (`src/bin/lsctl.rs:570-576`) requires `active_primary_count == 0 && active_secondary_count == 0 && drain_safe`.
   - Because `seal_only_for_panic` skips `Memory` streams (`isolate.rs:151`) and empty `Active` S3 extents (`isolate.rs:176`), those streams stay `Active` on the draining node (`active_*_count > 0`, `drain_safe = false`), causing Spot-reclaim scripts running `lsctl isolate --mode panic --wait` to time out and exit `1`.

**Fix direction:**
- Never abort `seal_only_for_panic` after Phase 1 `SealExtentNodePrepare` has already fenced the EN.
- Seal empty tail extents (and `Memory` extents during `Panic` when under quorum) cleanly into `SealedOnly` so `active_*_count` drops to `0`, and fix `seek_extent` / `ClusterClient::read` on `SealedOnly` streams directly (see **P1-4**).
- Also allow `seal_replicated_s3_primary_extents_for_shutdown` (and/or SM's all-restarted reopen check) to seal/reopen 0-record tail extents `[N, N)` at `start_offset = N` when all prior extents in the epoch are `Flushed` (or `StorageClass::Memory`).

**Test to add:** On an `N = 2, RF = 2` cluster, create (a) an empty `[0, 0)` S3 stream, (b) an S3 stream that wrote 10 records and underwent `TimeBasedFlush` to `[10, 10)` `Active`, and (c) a `Memory` stream; run `lsctl isolate --mode panic --wait` (assert exit `0`), then stop both ENs and start two fresh ENs, asserting all three streams reopen cleanly and accept new appends.

---

### P1-3 [P1] `seal_epoch_only` omits `CARBON-001` superseded-extent pruning and `flushed_floor` extent-ID advancement, corrupting ranges and poisoning the `Flushed` reopen fast-path

**Where:**
- `components/stream-manager/src/metadata.rs:3385-3519` (`seal_epoch_only`)
- `components/stream-manager/src/metadata.rs:897-1123` (`bump_epoch_and_seal_allocate_inner`, for comparison)
- `components/stream-manager/src/store.rs:2446, 2646-2660` (`seal_and_advance_epoch_with_mode` `Flushed` fast-path)

**Failure scenarios:**
1. **Premature `Flushed` tail extent hides unflushed `Sealed` predecessors from reopen (`store.rs:2646`) and creates permanent offset gaps:**
   - Suppose Primary autonomously rolled over `ExtentId(1)` `[0, 100)` (`Sealed`, **not yet uploaded to S3**) -> `ExtentId(2)` `[100, 100)` (`Active` in MySQL), or Secondary fallback resolves `ExtentId(1)` at `end_offset = 80` while MySQL already had `ExtentId(2)` `Active` at `start_offset = 100`.
   - `seal_epoch_only` omits `bump_epoch_and_seal_allocate_inner`'s Step 3a (`DELETE FROM extent WHERE ... state != Flushed AND (extent_id > ? OR start_offset > ? OR (extent_id != ? AND start_offset = ?))`).
   - Instead, `ExtentId(2)` is clamped to `[100, 100)` (`metadata.rs:3484-3497`) and immediately marked **`Flushed` (`s3_key = NULL`, `max_timestamp = 0`)** (`metadata.rs:3500-3511`), while `ExtentId(1)` is still **`Sealed` (unflushed in RAM)**.
   - When `seal_and_advance_epoch` later reopens the stream:
     - `get_latest_extent_at_epoch` (`ORDER BY extent_id DESC LIMIT 1`) returns `ExtentId(2)` (`state == Flushed`).
     - `if !has_active_extent && active.state == ExtentState::Flushed` (`store.rs:2646`) **falsely fires** even though `ExtentId(1)` is still unflushed `Sealed`:
       - Skips Phase 1 probing and skips `primary_lost_state` DR `FlushExtent` delegation for `ExtentId(1)`.
       - Passes `max_timestamp_ms = 0` (`timestamp_floor_ms = 0`) to `Epoch(E+1)`, losing cross-epoch timestamp monotonicity.
       - If `ExtentId(1)` had sealed at `80`, opens `Epoch(E+1)` at `100`, leaving offsets `[80, 100)` permanently missing (`InvalidOffset`).
2. **Overlapping extent corruption when `flushed_floor > end_offset`:**
   - If `ExtentId(2)` `[100, 200)` was already `Flushed` in `expected_epoch` and a fallback seal returns `sealed_extent_id = ExtentId(1), end_offset = 100`, `seal_epoch_only` (`metadata.rs:3435, 3456-3468`) sets `effective_end_offset = 200` **without advancing `sealed_extent_id` to `ExtentId(2)`** (unlike `metadata.rs:955`), overwriting `ExtentId(1).end_offset` from `100` to `200` (overlapping `[100, 200)` and causing `record_extent_flushed` to reject `ExtentId(1)`'s `[0, 100)` upload).

**Fix direction:**
- Share the exact floor computation (`prior_epoch_floor` + `flushed_floor` advancing `effective_sealed_eid`), `reconciled_extents` clamping, and Step 3a superseded-extent `DELETE` between `bump_epoch_and_seal_allocate_inner` and `seal_epoch_only`.
- Guard `store.rs:2646` so the `Flushed` metadata fast-path only triggers when **zero `Sealed` (unflushed) extents remain in `expected_epoch`**, and query `MAX(max_timestamp)` across `expected_epoch` when the tail row is empty.

**Test to add:** Roll over `ExtentId(1)` `[0, 100)` -> `ExtentId(2)` `[100, 120)` (`progress`-updated), simulate Secondary fallback at `ExtentId(1)` `end_offset = 100` (or `80`) inside `seal_epoch_only`, and assert `ExtentId(2)` is pruned, no extent ranges overlap, `ExtentId(1)` stays `Sealed` until uploaded, and reopening `Epoch(E+1)` starts at the exact sealed `end_offset` with non-zero `timestamp_floor_ms`.

---

### P1-4 [P1] `ClusterClient::read` throws `InvalidOffset` on `SealedOnly` streams (and during failover `primary_ready = 0` windows) whenever `count > end_offset - offset` or polling at tail EOF

**Where:**
- `components/client/src/lib.rs:1821-1834` (`ClusterClient::read`)
- `components/client/src/lib.rs:1850-1922` (`read_single_extent` / `read_single_extent_from_info`)
- `components/stream-manager/src/metadata.rs:1888-1945` (`MetadataStore::seek_extent`)
- `components/stream-manager/src/store.rs:1649-1672` (`StreamManagerStore::handle_seek`)

**Failure scenario:**
1. Stream `sid` has 15 records `[0, 15)` sealed as `SealedOnly` (`Panic` isolation, `N = 2, RF = 2` `SIGTERM`, or S3 backpressure `SealedOnly`, so **no `Active` extent exists**).
2. A normal consumer (which never knows `end_offset` in advance) calls `cluster.read(sid, Offset(0), 100)` — or a tailing consumer calls `cluster.read(sid, Offset(15), 100)`.
3. Iteration 1 reads all 15 records from `ExtentId(1)` (`Flushed` `[0, 15)`), returns `stop_after_batch = false` (because `state != ExtentState::Active`), and advances `next_offset = Offset(15)`.
4. Iteration 2 calls `sm.seek(sid, Offset(15))`:
   - `seek_extent` Query 1 checks `start_offset <= 15 AND 15 < end_offset (15)` -> `false`.
   - `seek_extent` Query 2 checks `state = Active AND primary_ready = 1` -> **none exists**.
   - `handle_seek` returns `ErrorCode::InvalidOffset`.
5. `ClusterClient::read` aborts with `Err(StorageError::InvalidOffset)`, **discarding the 15 valid records already read in Iteration 1**. (`n2_rf2_sigterm_seals_and_flushes_to_s3_and_reopens_cleanly_on_restart` at `tests/node_isolation_integration.rs:1724` passed only because it requested `count = 15`, never entering Iteration 2.)
6. The exact same failure also hits readers crossing a sealed extent boundary during the ~1ms `primary_ready = 0` window of *any* epoch bump.

**Fix direction:**
- In `MetadataStore::seek_extent`, when no `primary_ready = 1` `Active` extent exists and `offset == latest_extent.end_offset` (`offset >= trim_offset`), return that latest `Sealed`/`Flushed` extent so `read_single_extent_from_info` hits `if offset.0 >= extent_info.end_offset` (`client/src/lib.rs:1912`) and cleanly returns empty EOF (`(Vec::new(), true)`).
- In `ClusterClient::read`, if `!results.is_empty()` and a subsequent extent `read_single_extent` returns `StorageError::InvalidOffset`, break and return `Ok(results)` instead of discarding already-read messages.

**Test to add:** In `n2_rf2_sigterm_seals_and_flushes_to_s3_and_reopens_cleanly_on_restart` (while the stream is `SealedOnly` at `[0, 15)`), call `cluster.read(sid, Offset(0), 100)` (assert `15` records) and `cluster.read(sid, Offset(15), 10)` (assert `0` records, `Ok(vec![])`).

---

### P1-5 [P1] `at_risk_sealed_s3_extents` counts `Draining` nodes as surviving backup copies, allowing concurrent multi-node drains to both report `drain_safe = true` and lose unflushed S3 data

**Where:**
- `components/stream-manager/src/metadata.rs:277-317` (`get_cluster_drain_safety`)
- `components/stream-manager/src/metadata.rs:2861-2909, 2960-2970` (`describe_nodes`)

**Failure scenario:**
1. `en-1` and `en-2` hold the only two RAM copies of an unflushed `Sealed` S3 extent `E1`.
2. `en-1` enters `Draining` (e.g., Spot termination notice or rolling upgrade while S3 upload is still in flight or stalled).
3. An external orchestrator queries `GET /cluster/drain-safe` (`exclude_node_id = None`, `sealed_threshold = 1`): because `en-1` (`Draining`) is counted in `n.state IN (Alive, Draining)`, `alive_copies == 2 > 1`, so **`/cluster/drain-safe` falsely reports `safe: true`**.
4. Worse, `DescribeNode("en-2")` and `IsolateNode("en-2")` (`exclude_node_id = Some("en-2")`) count `Draining` `en-1` as a surviving copy (`alive_copies = 1`), so **both `en-1` and `en-2` simultaneously report `at_risk_sealed_s3_count = 0` and `drain_safe = true`**. Concurrent drainers checking `drain_safe` can stop both nodes and destroy `E1`.

**Fix direction:**
- Restrict `alive_copies` in `at_risk_sealed_s3_extents` (in both `get_cluster_drain_safety` and `describe_nodes`) to strictly `n.state = NodeState::Alive` — matching `under_replicated_active_s3_extents` (`metadata.rs:322, 2919`).
- When `en-1` is `Draining` and `en-2` is `Alive`: `exclude = "en-1"` still sees `Alive` `en-2` (`alive_copies = 1`, `en-1` `at_risk = 0`), whereas `exclude = "en-2"` and `GET /cluster/drain-safe` see `at_risk = 1, safe = false` until `E1` finishes flushing to S3.

**Test to add:** `RF = 2` S3 stream with an unflushed `Sealed` extent on `(en-1, en-2)`; isolate `en-1`; assert `en-2.at_risk_sealed_s3_count == 1`, `en-2.drain_safe == false`, and `GET /cluster/drain-safe` returns unsafe until `E1` reaches `Flushed`.

---

### P1-6 [P1] `821aa56` Secondary evacuation skip + `ReexpandDegraded` checking `replicas.len()` permanently strands `RF >= 3` streams at degraded redundancy after a rolling restart

**Where:**
- `components/stream-manager/src/isolate.rs:342-368` (`evacuate_active_streams_pass`)
- `components/stream-manager/src/heartbeat_checker.rs:341-377` (`check_expired_and_recover_with_lease`)

**Failure scenario:**
1. On an `N = 3, RF = 3` cluster (`en-1, en-2, en-3`), Stream `S` is at `Epoch(1)` with `[P: en-2, S1: en-1, S2: en-3]`.
2. `en-1` (Secondary) receives `SIGTERM` for a rolling upgrade -> `ExtentNode::stop()` calls `IsolateNode(Panic)`.
3. Commit `821aa56` (`isolate.rs:342-368`) skips `S` (`!target_is_primary && remaining_alive (2) >= quorum (2)`). `en-1` exits and restarts on the same `addr` with a **new `incarnation_id`**, rejoining as `Alive` with empty RAM.
4. `Epoch(1)` was never registered on the restarted `en-1`, so `en-1` rejects all `ForwardBatch` frames for `Epoch(1)` (even across autonomous extent rollovers, per `docs/design.md` line 40). `S` now runs degraded with only **2 live replicas (`alive_count = 2`, zero remaining fault tolerance)**.
5. `heartbeat_checker` **never heals `S` back to 3 replicas**, due to **two bugs**:
   - `heartbeat_checker.rs:343`: checks `replicas.len() < configured_rf` (`stream_replica` row count is still `3`, so `3 < 3` is **`false`**) instead of `alive_count < configured_rf`. (This also leaves any `RF >= 3` stream where a Secondary crashed/restarted via `SIGKILL` permanently at `2/3` replicas.)
   - `heartbeat_checker.rs:348`: `if replicas.iter().any(|r| r.node_addr == node.addr) { continue; }` omits `r.is_alive &&`, so when `en-1` restarts in-place on the same `node.addr` (`r.is_alive == false`), it is skipped when computing `reachable_for_reexpand`, keeping `reachable_for_reexpand == 2 < 3` forever.
6. In addition, if an operator runs `lsctl isolate en-1 --mode panic --wait` on `N = 3, RF = 3`, `isolate_node(Panic)` skips all Secondary streams (leaving `active_secondary_count > 0`), only for `heartbeat_checker`'s `DrainEvacuation` sweep (`heartbeat_checker.rs:320`, which lacks the skip) to seal and bump them up to 3s later anyway.

**Fix direction:**
- In `heartbeat_checker.rs:343`, check `alive_count < configured_rf` instead of `replicas.len() < configured_rf`.
- In `heartbeat_checker.rs:348`, skip only **live** current replicas: `if replicas.iter().any(|r| r.is_alive && r.node_addr == node.addr) { continue; }`.
- Restrict the zero-bump Secondary skip to when the node is already shutting down (`SIGTERM`) or ensure `lsctl isolate --mode panic --wait` does not stall waiting on `heartbeat_checker`.

**Test to add:** Extend `sla_rf3_reexpand_skips_dead_unexpired_node_and_secondary_stop_zero_bumps`: after `stopped_en` (Secondary of `sid_sec_test`) restarts on the **same** `addr` with a new incarnation and rejoins `Alive`, assert `heartbeat_checker` re-expands `sid_sec_test` so all **3** replicas report `is_alive == true` and hold replicated writes.

---

## P2 Issues (Availability Stalls, Multi-SM State Skew, Timeout Budgets, S3 Amplification)

### P2-1 [P2] `suspect_addrs` (`821aa56`) is ignored by `Allocator` (re-introducing the 1s `RegisterExtent` stall on `N >= 4` clusters) and breaks multi-SM statelessness

**Where:**
- `components/stream-manager/src/store.rs:376-445, 829-833, 869-874, 2675`
- `components/stream-manager/src/allocator.rs:165-225` (`pick_nodes_excluding`)
- `components/stream-manager/src/heartbeat_checker.rs:351-368`

**Failure scenarios:**
1. **`Allocator` ignores `suspect_addrs`:** On an `N = 4, RF = 3` cluster where `en-3` just crashed (marked in `suspect_addrs`, pre-HB-expiry) and `en-4` is healthy, `heartbeat_checker` sees `en-1, en-2, en-4` reachable (`reachable_for_reexpand == 3`) and triggers `ReexpandDegraded`. Inside `seal_and_advance_epoch_planned`, `failed_addrs` only covers old-epoch replicas `[en-1, en-2]`, so `allocator.pick_nodes_excluding(3, 2, &failed_addrs)` considers dead `en-3` eligible, picks it due to low load/primary count, stalls `RegisterExtent` for `1s`, and leaves the stream unready (`primary_ready = 0`). `CreateStream` and `try_replace_unready_epoch` have the same gap.
2. **Process-local `suspect_addrs` / `node_id_to_addr` breaks multi-SM HA:** `StreamManager` is designed to be stateless across multiple active instances (`docs/design.md` lines 158, 627). If a restarted EN sends `Connect` / `Heartbeat` to `SM-2` (or `SM-1` acquired leadership after `Connect` so `SM-1.node_id_to_addr` lacks `node_id`), leader `SM-1` never clears `suspect_addrs` until the full `60s` `SUSPECT_ADDR_TTL` expires.

**Fix direction:**
- Exclude suspect addresses inside `Allocator` (merging suspect addresses with `exclude_addrs` in `pick_nodes` / `pick_nodes_excluding`).
- Record `(Instant, old_incarnation_id, old_last_heartbeat)` with each suspect entry (or persist suspect state / check `NodeRow.incarnation_id` in MySQL) so any new incarnation or fresh heartbeat observed in MySQL clears suspect status across all SMs without relying on process-local `node_id_to_addr`.

---

### P2-2 [P2] Pass-budget cancellation & timeout mismatches across `isolate_node`, `ExtentNode::stop()`, `s3_flusher`, and `lsctl --wait`

**Where:**
- `components/stream-manager/src/isolate.rs:21-22, 267-274, 430-452`
- `components/extent-node/src/lib.rs:342-361, 440-450`
- `components/extent-node/src/s3_flusher.rs:167-174, 204-211`
- `src/bin/lsctl.rs:675-755`

**Failure scenarios:**
1. **Mid-batch cancellation drops seals between Phase 1 and MySQL/Phase 2 (`isolate.rs:430`):** Cancelling `future::join_all(futs)` via `timeout_at(batch_deadline, ...)` aborts up to 16 in-flight `seal_and_advance_epoch_planned` / `seal_only_for_panic` futures at arbitrary `.await` points — including right after `resolve_committed_offset` fenced the Primary EN (`FLAG_SEAL_FLUSH_PENDING = 1`), leaving the EN fenced without MySQL epoch advancement or Phase 2 commit.
2. **`lsctl isolate --mode panic --wait` only sends one `IsolateNode(Panic)` pass (`src/bin/lsctl.rs:675-755`):** On a dense node (>1 pass of streams), `lsctl` polls `describe_node` without re-sending `isolate_node_with_mode(Panic)` while `active_*_count > 0`. `heartbeat_checker` sweeps remaining streams in `Planned` mode only, so remaining under-quorum streams are never sealed `SealedOnly` and `lsctl --wait` times out.
3. **`ExtentNode::stop()` Pass 2 RPC budget < `ISOLATE_PASS_BUDGET` (`lib.rs:342-352`):** With default `shutdown_isolate_timeout_secs = 10`, Pass 1 taking `~5.1s` leaves `remaining = 4.9s` for Pass 2, shorter than SM's `5.0s` `ISOLATE_PASS_BUDGET`, guaranteeing client timeout on Pass 2 while SM continues mutating streams after EN closes ingress.
4. **Double `shutdown_flush_timeout` (`2 × 120s = 240s > terminationGracePeriodSeconds: 180`):** `enqueue_all_authorized_flushes_for_shutdown` (`lib.rs:442`) waits up to `120s` *before* `flusher_shutdown_tx.send(())`, and `s3_flusher` (`s3_flusher.rs:168`) then starts a **second** fresh `120s` countdown from `Instant::now()`. Under S3 stall/backpressure, total shutdown reaches `~262s`, exceeding Helm's `180s` `terminationGracePeriodSeconds` (`SIGKILL`).

**Fix direction:**
- Check `pass_deadline` *before* starting each batch rather than dropping mid-seal futures via `timeout_at` (using a ~`3s` batch-start cutoff or caller-supplied budget in `IsolateNode`), and have `lsctl isolate --wait` re-issue `isolate_node_with_mode` when `active_primary_count + active_secondary_count > 0` in `Panic` mode.
- Pass a single shared `Instant` `flush_deadline` into both `enqueue_all_authorized_flushes_for_shutdown` and `s3_flusher` (`oneshot::Sender<Instant>`).

---

### P2-3 [P2] `Panic` peer S3 offload races ahead of Phase 2 / tail replication, misses healthy `RF >= 3` peers when `role = 1` lags, and doubles S3 PUTs on normal `SIGTERM`

**Where:**
- `components/stream-manager/src/isolate.rs:495-549` (`offload_sealed_s3_extents_pass`)
- `components/extent-node/src/stream_manager_client.rs:242` (`isolate_self` sending `IsolateMode::Panic`)
- `components/extent-node/src/s3_flusher.rs:440` (`attempt > 1 || !is_canonical` HEAD check)

**Failure scenarios:**
1. **Single-peer selection on `RF >= 3` fails when `role = 1` lagged:** `replicas.into_iter().find(...)` always picks `role = 1`. On `RF = 3` where `[Primary, role = 2]` formed write quorum at `100` while `role = 1` only has `95`, `role = 1` uploads a partial `0_95.dat` (`is_canonical = false`, no `UpdateExtentFlushed`), `role = 2` (which holds canonical `0..100`) is never sent `FlushExtent`, and if the Spot Primary dies mid-upload, the extent still waits the full `300s` `flush_staleness_threshold_ms`.
2. **Race with detached `spawn_seal_phase2_commits` and tail `ForwardBatch`es:** `offload_sealed_s3_extents_pass` runs immediately after `spawn_seal_phase2_commits` (spawned asynchronously), so `FlushExtent` can reach the Secondary before Phase 2 Commit or final in-flight `ForwardBatch`/`ForwardChecksum` frames settle, causing avoidable partial `0_<lag>.dat` uploads.
3. **2× S3 encode/PUT amplification on routine rolling restarts:** Because `ExtentNode::stop()` hardcodes `IsolateMode::Panic` on every `SIGTERM`, normal `kubectl rollout restart`s trigger simultaneous full-extent compression + S3 PUT (`attempt == 1` skips S3 HEAD dedup) on both the draining Primary and its Secondary (and re-sends `FlushExtent` on every `isolate_self` loop pass).

**Fix direction:**
- For true Spot `Panic` offload on `RF >= 3`, fan out `FlushExtent` to all strictly-`Alive` Secondaries (matching DR `FlushExtent` quorum intersection guarantees) *after* Phase 2 commit completes on the target peer, and perform an S3 `exists` HEAD check on Secondary DR `FlushExtent` (`attempt == 1` when replica is not Primary) or distinguish graceful `SIGTERM` (where Primary drains its own `s3_flusher`) from external Spot `Panic` offload.

---

## P3 Issues (Client Error Ergonomics & Documentation Drift)

### P3-1 [P3] Misleading `Network` error from `ClusterClient::append` on `SealedOnly` streams & `docs/design.md` drift

**Where:**
- `components/client/src/lib.rs:1653-1660, 1752-1760` (`ClusterClient::append` / `append_batch`)
- `docs/design.md:158, 529-539, 627`

**Details:**
1. When a stream is `SealedOnly` (`N = 2, RF = 2` `Panic` / `SIGTERM`) with `< quorum` alive nodes, `ClusterClient::append` / `append_batch` runs 5 retries (`15` RPCs in ~20ms, with each `sm.seal` re-probing the EN while the extent is `Sealed` prior to `Flushed`) and returns `StorageError::Network { message: "extent sealed on ..., retrying" }` rather than `StorageError::ExtentSealed` or a clear under-quorum error.
2. `docs/design.md` (lines 529–539) still states that `IsolateMode::Panic` evacuates all quorum-eligible streams identically via 1-RTT seal-and-new and seals all remaining under-quorum streams `SealedOnly` (omitting the `RF >= 3` Secondary skip, `Memory` skip, and empty-extent behavior from `30b1404`/`821aa56`), and lines `158` / `627` state Stream Manager maintains zero in-memory caches (now contradicted by `suspect_addrs` and `node_id_to_addr`).

---

## Recommended Order of Work

1. **P1-4 + P1-2 + P1-3 (`SealedOnly` correctness end-to-end):** Fix `seek_extent` / `ClusterClient::read` at `SealedOnly` tail EOF first (eliminating the reason `30b1404` skipped empty extents), then make `seal_only_for_panic` / `seal_epoch_only` share `bump_epoch_and_seal_allocate_inner`'s `CARBON-001` pruning and floor invariants without ever aborting after Phase 1 fences an EN, and guard the `Flushed` reopen fast-path on zero remaining `Sealed` extents in the epoch.
2. **P1-1 (`SIGTERM` S3 durability when SM is unreachable):** Set `FLAG_FLUSH_AUTHORIZED` in Step 4 shutdown seals so `s3_flusher` always uploads acknowledged records even if SM is down during shutdown.
3. **P1-5 (concurrent multi-node `drain_safe`):** Restrict `at_risk_sealed_s3_extents` `alive_copies` to `NodeState::Alive`.
4. **P1-6 + P2-1 (`RF >= 3` re-expansion & `Allocator` suspect filtering):** Switch `ReexpandDegraded` to `alive_count < configured_rf` with `r.is_alive` filtering, feed suspect nodes into `Allocator::pick_nodes_excluding`, and tie suspect clearing to MySQL incarnation/heartbeat state.
5. **P2-2 + P2-3 + P3-1:** Remove mid-batch `timeout_at` future cancellation, share a single `Instant` `flush_deadline` with `s3_flusher`, loop `Panic` passes in `lsctl --wait`, refine peer S3 offload, and sync `docs/design.md`.
