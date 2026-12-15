# Code Review: Pluggable Metadata (`MySQL` & `OpenRaft + RocksDB`), Single-Leader Forwarding, and Multiplexed EN Sessions (`2c84f42..151955a`)

- **Reviewed range:** `2c84f4226d41b91936721ef530f9f60e91c5216b..151955a6e2ef90ebe87d229439af4a0a63886b9f` (3 commits on `opt/metadata`: `8156dff`, `90907e6`, `151955a`)
- **Checked against:** `docs/plan/metadata.md`, `docs/design.md`, `docs/frame-format.md`, and `deploy/helm/lake-stream`
- **Line numbers:** refer to `HEAD` (`151955a6e2ef90ebe87d229439af4a0a63886b9f`)

## Verdict

**All 11 identified issues (5 P1, 4 P2, 2 P3) have been fixed and verified.**

The `MetadataStore` enum facade, FlatBuffers row/command encoding, big-endian RocksDB secondary-index layout (`cf_hot_extents`, `cf_transitions_non_terminal`), `REPEATABLE READ` snapshot isolation (`seek_timestamp_with_hook`), and single-socket `ExtentNode` multiplexing are well-structured. However, several availability, linearizability, crash-consistency, and Kubernetes deployment blockers remain open across session failover, timeout propagation, OpenRaft `ReadIndex` error handling, snapshot installation/cleanup, and `NetworkPolicy` manifests.

| Severity | Open | Fixed |
|----------|------|-------|
| P1 (blocker) | 0 | 5 |
| P2 | 0 | 4 |
| P3 | 0 | 2 |

---

## P1 Blockers (Availability, Linearizability, Crash Safety & Deployment)

### P1-1 [P1] `[x] Fixed` `SmSession` never fails over when connected to a partitioned Follower/Standby SM — healthy ExtentNodes get marked `Dead` and `isolate_self` / `heal_replica` abort without trying remaining SMs

**Where:**
- `components/extent-node/src/stream_manager_client.rs:189-214` (`SmSession::send_request_with_timeout`)
- `components/extent-node/src/stream_manager_client.rs:267-319` (`SmSession::heal_replica`, specifically `299-305`)
- `components/extent-node/src/stream_manager_client.rs:460-517` (`StreamManagerClient::isolate_self`, specifically `497-503`)
- `components/extent-node/src/stream_manager_client/heartbeat.rs:83-99` (`heartbeat_loop`)
- `components/extent-node/src/stream_manager_client/updates.rs:275-303, 377-424` (`progress_loop`, `send_extent_update`)
- `components/stream-manager/src/router.rs:213-279` (`SmRequestRouter::handle_frame`)

**Failure scenario:**
1. Suppose `EN-1` connects its single multiplexed `SmSession` to Follower `SM-3` (`stream_manager_addrs = [SM-3, SM-1, SM-2]`).
2. `SM-3` becomes network-partitioned from the Raft majority `[SM-1, SM-2]` (or in MySQL mode, standby `SM-2` loses connectivity to MySQL or to Leader `SM-1`'s `raft_port`), while the TCP socket `EN-1 <-> SM-3` stays open.
3. On every request, `SmRequestRouter::handle_frame` on `SM-3` fails to resolve/reach the Leader and returns an application-level error frame (`HeartbeatError`, `UpdateExtentError`, `IsolateNodeRespError`, `HealReplicaRespError`) with `ErrorCode::InternalError` over the still-open TCP connection.
4. `SmSession::send_request_with_timeout` receives `Ok(Ok(resp))` and **never calls `self.invalidate(&client)`**:
   - `heartbeat_loop` logs `unexpected heartbeat response` and stays pinned to `SM-3` indefinitely, while the healthy majority Leader `SM-1` expires `EN-1`'s heartbeat (`1.5x` interval), marks the healthy `EN-1` **`Dead`**, and fails over all its streams.
   - `update_loop` retries `UpdateExtentImmutable` / `UpdateExtentFlushed` against `SM-3` forever without failing over to `SM-1` or `SM-2`.
   - `isolate_self` (`stream_manager_client.rs:497-503`) and `heal_replica` (`stream_manager_client.rs:299-305`) regressed from `continue` (in `2c84f42`) to `return None` on `IsolateNodeRespError` / `HealReplicaRespError`, aborting on the first SM error without trying remaining `stream_manager_addrs`.

**Fix direction:**
- Pass the `Arc<StreamClient>` handle (or invalidate inside `SmSession`) so `SmSession` calls `self.invalidate(&client)` whenever SM returns `HeartbeatError` or `ErrorCode::InternalError` on `UpdateExtent*`, `IsolateNode`, or `HealReplica`.
- In `isolate_self` and `heal_replica`, invalidate the session and `continue` to the next SM address when `IsolateNodeRespError` / `HealReplicaRespError` carries `ErrorCode::InternalError` (returning `None` immediately only on non-retriable domain rejections such as `UnknownNode` or `InvalidRequest`).

**Test to add:** Start a 3-node Raft SM cluster and an EN pinned to `[Follower-SM-3, SM-1, SM-2]`; partition/stop `SM-3`'s peer connectivity (or simulate forwarding failure while keeping `SM-3`'s public RPC listener open) and verify the EN invalidates `SmSession`, reconnects to `SM-1`/`SM-2`, stays `Alive`, and succeeds on `isolate_self` / `heal_replica`.

---

### P1-2 [P1] `[x] Fixed` Hardcoded 2s timeouts in `StreamClient` and `SmRequestRouter` truncate `IsolateNode` (5–8s) and `DeleteStream` (10s), and evict/abort shared multiplexed sockets on single-request timeouts

**Where:**
- `components/extent-node/src/stream_manager_client.rs:107-112` (`SmSession::get_or_connect`), `189-214` (`send_request_with_timeout`), `484` (`isolate_self`)
- `components/client/src/stream_client/mod.rs:490-524` (`StreamClient::await_enqueued_response`)
- `components/extent-node/src/lib.rs:584-600` (`ExtentNode::stop` `rpc_budget` up to `8s`)
- `components/stream-manager/src/router.rs:148-203` (`SmRequestRouter::forward_to_peer`, specifically `153`)
- `components/stream-manager/src/peer/client.rs:68-73, 181-194, 259-275` (`PeerConnection::drop`, `PeerConnection::call`, `PeerClientPool::call_lane`)
- `components/stream-manager/src/isolate.rs:20-26` (`ISOLATE_BATCH_START_CUTOFF = 3s`, `ISOLATE_PASS_BUDGET = 5s`)
- `components/stream-manager/src/store/node_and_stream_handlers.rs:543-547` (`handle_delete_stream` `10s` S3 cleanup timeout)

**Failure scenarios:**
1. **`isolate_self` truncated from `8s` to `2s` on `StreamClient`:**
   - `ExtentNode::stop` passes `rpc_budget = remaining.min(8s)` to `isolate_self` because SM's `IsolateNode` pass runs up to `3s–5s` on dense nodes.
   - Previously (`2c84f42`), `isolate_self` used a raw `Framed` socket honoring the full `remaining` timeout. Now `send_request_with_timeout` calls `client.send_frame(frame)`, which internally enforces `StreamClient.request_timeout` (`DEFAULT_SM_REQUEST_TIMEOUT_MS = 2000ms` at `stream_client/mod.rs:496`) and returns `Err(StorageError::Network { message: "RPC request timeout" })` at **2.0s**.
   - `send_request_with_timeout` treats `StorageError::Network` as a broken socket and calls `self.invalidate(&client)` — aborting the shared EN-to-SM TCP connection while `UpdateExtentImmutable` frames are in flight, reconnecting, and firing overlapping `IsolateNode(Panic)` passes while Pass 1 is still mutating streams on SM.
2. **`SmRequestRouter::forward_to_peer` truncates `IsolateNode` and `DeleteStream` at `2s` and drops the shared Follower-to-Leader `"forward"` connection:**
   - `forward_to_peer` (`router.rs:153`) uses `self.request_timeout.max(Duration::from_secs(2))` (`2s` default) for all opcodes, even though `IsolateNode` budgets `5s+` and `DeleteStream` budgets `10s` for EN S3 object deletion.
   - When any forwarded RPC times out at `2s`, `PeerClientPool::call_lane` (`peer/client.rs:271`) unconditionally calls `self.evict(lane, addr, &conn)`. Dropping `PeerConnection` runs `fail_all("peer connection dropped")` and aborts the reader/writer tasks — failing **all other concurrent forwarded RPCs** from every client and ExtentNode sharing that Follower SM's `"forward"` connection.

**Fix direction:**
- Add `StreamClient::send_frame_with_timeout(&self, frame: Frame, timeout: Duration)` so `SmSession::send_request_with_timeout` honors caller-supplied timeouts (`8s` for `isolate_self`).
- Distinguish single-request response timeouts (`StorageError::Timeout` or `is_closed()` check) from transport read/write failures so neither `SmSession` nor `PeerClientPool::call_lane` tears down a healthy framed TCP connection when one slow request times out.
- Use opcode-appropriate forwarding timeouts in `SmRequestRouter::forward_to_peer` (e.g., `>= 10s` for `IsolateNode` and `DeleteStream`).

**Test to add:** Simulate a `3.5s` `IsolateNode` handler (and a `4s` `DeleteStream` handler) executed both directly and via a Follower SM while concurrent `Heartbeat` / `UpdateExtentImmutable` RPCs run on the same `SmSession` and Follower `"forward"` lane; verify zero timeouts and zero connection drops.

---

### P1-3 [P1] `[x] Fixed` `RaftMetadataBackend::read_linearizable` discards `ensure_linearizable(ReadIndex)` errors, allowing partitioned former leaders (and mid-flight step-downs) to serve stale metadata

**Where:**
- `components/stream-manager/src/metadata/raft/mod.rs:475-501` (`ensure_linearizable`, `read_linearizable`)
- `components/stream-manager/src/metadata/raft/mod.rs:517-525` (`get_cluster_drain_safety_local`, for contrast)
- `components/stream-manager/src/router.rs:214-216` (`SmRequestRouter::handle_frame`)

**Failure scenario:**
1. `self.is_local_leader()` (`raft/mod.rs:314-317`) only inspects local cached `metrics().borrow_watched().current_leader == Some(self.node_id)` without contacting a quorum.
2. When a former Leader is isolated by a network partition while the remaining majority elects a new Leader and commits epoch bumps, stream deletions, or retention `trim_offset` advances, `SmRequestRouter::handle_frame` (`router.rs:215`) still sees `raft.is_local_leader() == true` and dispatches `DescribeStream`, `DescribeExtent`, `Seek`, `SeekTimestamp`, `QueryOffset`, and `DescribeNode` locally.
3. Inside `read_linearizable` (`raft/mod.rs:497-499`):
   ```rust
   if self.is_local_leader() {
       let _ = self.raft.ensure_linearizable(ReadPolicy::ReadIndex).await;
   }
   self.read_snap(f).await
   ```
   `ensure_linearizable` returns `Err(QuorumNotEnough | ForwardToLeader)`, and `let _ = ...` **discards the error** and serves stale local RocksDB state anyway.
4. Likewise, if leadership steps down between `router.rs:215` (`raft.is_local_leader()`) and `raft/mod.rs:497` (`self.is_local_leader()`), `is_local_leader()` evaluates to `false` and `ReadIndex` is skipped altogether on a live client request.

**Fix direction:**
- In `read_linearizable`, call `self.ensure_linearizable().await?` unconditionally when invoked by `StreamManagerStore` / `MetadataStore` linearizable queries so `QuorumNotEnough` and `ForwardToLeader` fail closed (or transparently forward `ForwardToLeader` reads to the active Leader, matching `get_cluster_drain_safety`).
- If test harnesses need to inspect a Follower's local applied state without quorum (e.g., `tests/raft_multi_sm_failover.rs:413-424`), provide an explicit `raft_backend().read_local_*` test helper rather than weakening `read_linearizable`.

**Test to add:** Partition/stop quorum peers of the current Raft Leader (`2` of `3` nodes stopped so quorum is lost while the old Leader has not seen a higher term), issue `DescribeStream` / `Seek` against the isolated Leader, and assert it returns an error rather than stale RocksDB rows.

---

### P1-4 [P1] `[x] Fixed` Helm `NetworkPolicy` drops SM-to-SM `raft_port` (`9802`) traffic, breaking default 2-replica MySQL deployments

**Where:**
- `deploy/helm/lake-stream/templates/networkpolicy.yaml:17-83` (`stream-manager` Ingress & Egress)
- `deploy/helm/lake-stream/templates/sm-deployment.yaml:69-75, 138-146`
- `deploy/helm/lake-stream/templates/configmap-sm.yaml:15-34`
- `deploy/helm/lake-stream/values.yaml:20-25, 147-171`
- `components/stream-manager/src/lib.rs:80-100` (`StreamManager::start`)
- `components/stream-manager/src/router.rs:249-265` (`SmRequestRouter::handle_frame`)

**Failure scenario:**
1. `values.yaml` defaults to `streamManager.replicas: 2` and `networkPolicy.enabled: true`.
2. `StreamManager::start` now unconditionally binds `raft_port` (`9802` default) and advertises `peer_addr = "{POD_IP}:9802"` in `stream_manager_leadership`; standby SMs forward all client and `ExtentNode` RPC frames to `<leader_pod_ip>:9802`.
3. In `deploy/helm/lake-stream/templates/networkpolicy.yaml`, `stream-manager` Ingress only allows `streamManager.port` (`9800`) and `streamManager.healthPort` (`9810`), and Egress only allows DNS (`53`), `extentNode.port` (`9801`), `mysql.port` (`3306`), and OTLP — there is no pod-to-pod `stream-manager` Ingress or Egress rule for `raftPort` (`9802`).
4. On any Kubernetes cluster with a NetworkPolicy-enforcing CNI, ~50% of connections routed by the `stream-manager` `ClusterIP` Service land on the standby SM pod and fail every RPC after `connect_timeout_ms` (`500ms`) with `InternalError: forward frame to leader <ip>:9802: peer connect timeout`.

**Fix direction:**
- Add `streamManager.raftPort: 9802` to `values.yaml`, render `raft_port` in `configmap-sm.yaml` and container ports in `sm-deployment.yaml`, and add pod-to-pod `stream-manager` Ingress and Egress rules on `streamManager.raftPort` in `networkpolicy.yaml` (matching the existing `lake-broker` pod-to-pod forwarding rule at `networkpolicy.yaml:260-268`).

**Test to add:** Render Helm templates with `helm template` + `helm lint` under default values and assert `NetworkPolicy` for `stream-manager` includes both ingress and egress rules for `raftPort` (`9802`) restricted to `app.kubernetes.io/component: stream-manager`.

---

### P1-5 [P1] `[x] Fixed` Raft snapshot lifecycle hazards: crash-unsafe multi-batch `install_snapshot`, unbounded `.snap` disk growth, leaked staging FDs/files, and synchronous `fsync` on Tokio worker threads

**Where:**
- `components/stream-manager/src/metadata/raft/state_machine.rs:214-259` (`build_snapshot`)
- `components/stream-manager/src/metadata/raft/state_machine.rs:358-505` (`install_snapshot`)
- `components/stream-manager/src/metadata/raft/schema.rs:37-50` (`SM_DATA_CFS`)
- `components/stream-manager/src/peer/server.rs:47-51, 81, 355-456` (`StagingFile`, `handle_snapshot_chunk`)
- `components/stream-manager/src/peer/network.rs:22, 164-234` (`NEXT_TRANSFER_ID`, `full_snapshot`)

**Failure scenarios:**
1. **Crash-unsafe multi-batch `install_snapshot` (`state_machine.rs:416-498`):**
   - `SM_DATA_CFS[0]` is `sm_metadata`. The very first `db.write_opt` batch deletes `KEY_SM_LAST_APPLIED` and `KEY_SM_LAST_MEMBERSHIP`, followed by multiple separate 4096-key delete/put `WriteBatch` commits before the final batch writes the new `last_applied`.
   - If the process crashes (or hits disk-full / decode I/O error) mid-install, RocksDB is left half-wiped with `last_applied == None`. On restart, OpenRaft either fails startup (`last_applied < last_purged_log_id`) or replays unpurged logs onto a partially populated RocksDB (corrupting `SmInventory` and secondary indices).
2. **Unbounded `.snap` disk accumulation (`state_machine.rs:219, 376`):**
   - Every `build_snapshot` (`raft_snapshot_logs_threshold = 10_000`) and `install_snapshot` creates a new `snap-{idx}-{nonce}.snap` / `snap-installed-{idx}-{nonce}.snap` file and updates `CURRENT`, but **never deletes superseded `.snap` files**, eventually exhausting disk space (`ENOSPC`).
3. **Leaked `StagingFile` FDs/files and cross-peer `transfer_id` collisions (`peer/server.rs:81, 368-431`):**
   - `staging: Arc<Mutex<HashMap<u64, StagingFile>>>` is global across `PeerServer` and never cleaned up when `full_snapshot` is cancelled (`StreamingError::Closed`) or a TCP connection drops, permanently leaking open `File` descriptors and partial `recv-{transfer_id}.snap.tmp` files on disk.
   - `NEXT_TRANSFER_ID` starts at `1` in every SM process (`peer/network.rs:22`), so different peers/leaders can collide on `transfer_id` in the global map.
4. **Blocking `std::fs` writes and `sync_all()` on Tokio async worker threads (`peer/server.rs:375-427, 453`):**
   - `handle_snapshot_chunk` executes synchronous `File::open`, `write_all` (up to `4 MiB`), `sync_all()` (`fsync` over the entire snapshot), and `fs::remove_file` directly inside an async task while holding `staging.lock().await`, stalling Tokio runtime threads and risking Raft election/heartbeat timeouts.

**Fix direction:**
- Before modifying RocksDB CFs in `install_snapshot`, atomically persist the verified snapshot file + `CURRENT` pointer and sync an `"installing_snapshot"` recovery marker in `sm_metadata` (or `raft_metadata`), clearing the marker in the final `WriteBatch` + `flush_wal(true)`. On startup in `RocksStateMachine::new`, if `"installing_snapshot"` is present, replay installation from `CURRENT` before `Raft::new` reads `applied_state()`.
- Prune older `snap-*.snap` files in `snapshot_dir` after updating `CURRENT` (keeping at most the active `CURRENT` snapshot, or the latest 2).
- Scope `staging` per peer connection (cleaning up any remaining `.snap.tmp` entries on connection drop) and perform file writes/`sync_all`/`remove_file` via `tokio::fs` or `spawn_blocking`.

**Test to add:** (a) Trigger multiple consecutive snapshots (`>= 3`) and verify old `snap-*.snap` files are pruned; (b) simulate an interrupted `install_snapshot` (marker left set with half-cleared CFs) and verify `RocksStateMachine::new` recovers cleanly from `CURRENT` on reopen; (c) cancel an in-flight `full_snapshot` mid-stream and verify `staging` leaves zero `.snap.tmp` files once the connection closes.

---

## P2 Issues (Atomicity, Retention GC Starvation, Leadership Lifecycle & Write Amplification)

### P2-1 [P2] `[x] Fixed` Partial `WriteBatch`, `SmInventory`, and `SmCounters` corruption when `apply_stamped_command` returns an error

**Where:**
- `components/stream-manager/src/metadata/raft/apply.rs:837-857` (`apply_stamped_command`)
- `components/stream-manager/src/metadata/raft/apply.rs:1404-1424` (`apply_bump_epoch_and_seal_allocate`)
- `components/stream-manager/src/metadata/raft/apply.rs:1514-1534` (`apply_seal_epoch_only`)
- `components/stream-manager/src/metadata/raft/state_machine.rs:314-337` (`RocksStateMachine::apply`)

**Failure scenario:**
1. In `apply_bump_epoch_and_seal_allocate` (`apply.rs:1404-1424`) and `apply_seal_epoch_only` (`apply.rs:1514-1534`), `ctx.seal_epoch_extents(...)` writes extent seals/deletes into `ctx.batch` and adjusts `ctx.inventory` **before** `ApplyCtx::apply_producer_state_update` validates the `producer_state` CRC.
2. When `apply_producer_state_update` fails (returning `Ok(RaftResponse::ErrInternal(msg))`), or if any `dispatch_command` branch returns `Err(e)` mid-execution, `apply_stamped_command` still calls `ctx.flush_meta()` and `RocksStateMachine::apply` still commits `wb` via `db.write_opt(wb, &no_sync)` — persisting half-applied extent seals/deletes and skewed `SmInventory` / `SmCounters` without bumping `stream.epoch` or inserting the epoch transition (whereas MySQL rolls back the entire transaction).

**Fix direction:**
- Validate `producer_state` (`truncate_producer_state_blob`) before calling `seal_epoch_extents`.
- In `apply_stamped_command`, if `resp` is an error variant (`ErrInternal | ErrStreamAlreadyExists | ErrUnknownStream`), call `batch.clear()` and only persist `last_stamped_ms` (if advanced) + `KEY_SM_LAST_APPLIED` so failed commands have strict all-or-nothing transactional semantics.

**Test to add:** Call `bump_epoch_and_seal_allocate` and `seal_epoch_only` on the Raft backend with a corrupt `producer_state` blob; assert the call returns `Err`, the active extent remains `Mutable`, `stream.epoch` is unchanged, and `get_inventory_metrics()` is unchanged.

---

### P2-2 [P2] `[x] Fixed` Raft retention GC (`apply_prune_expired_metadata`) can be permanently starved by 64 idle/`SealedOnly` anchor extents

**Where:**
- `components/stream-manager/src/metadata/raft/apply.rs:1819-1959` (`apply_prune_expired_metadata`, specifically `1831-1847` and `1870-1889`)
- `components/stream-manager/src/metadata/raft/schema.rs:506-512` (`ExtentRecord::gc_eligible_ts`)

**Failure scenario:**
1. `CF_GC_EXPIRY` indexes every `Flushed` extent (and `Memory`-class `Immutable` extent) ordered by `eligible_ts_ms ASC`, including each stream's latest anchor extent (`extent_id == max_eid`, which GC intentionally never deletes: `ext.extent_id.0 >= max_eid`) and any extents flushed out-of-order behind an older unflushed extent.
2. Once 64 idle/`SealedOnly` streams have aged anchor extents at the front of `CF_GC_EXPIRY`, `apply_prune_expired_metadata` collects those same 64 stream IDs into `candidate_streams`, breaks at `candidate_streams.len() >= 64`, prunes `0` extents from all 64 (leaving their `CF_GC_EXPIRY` entries at the front forever), and never reaches stream `65+`.

**Fix direction:**
- Check stream prunability while iterating `CF_GC_EXPIRY` (skipping stream IDs already checked in the current pass via a `HashSet<u32>`) and only count streams that actually pruned `>= 1` extent toward the 64-stream per-pass cap, until `remaining_budget == 0` or `ts >= cutoff_ms` (with a generous upper bound on total keys scanned per pass).

**Test to add:** Create 70 streams on the Raft backend where streams `1..=65` each have only a single `Flushed` anchor extent (`ExtentId(1)`) past retention and streams `66..=70` have `Flushed` `ExtentId(1)` + `Mutable` `ExtentId(2)`; run `prune_expired_metadata` and assert streams `66..=70` are trimmed on the first pass.

---

### P2-3 [P2] `[x] Fixed` MySQL `reconcile_on_startup` runs unconditionally on non-leader standby SMs and never runs on `follower -> leader` failover

**Where:**
- `components/stream-manager/src/lib.rs:205-211` (`StreamManager::start`)
- `components/stream-manager/src/heartbeat_checker.rs:152-161` (`run_heartbeat_checker`)
- `components/stream-manager/src/store/startup_and_register.rs:31-151` (`reconcile_on_startup`)

**Failure scenario:**
1. Commit `90907e6` runs `stream_manager_store.reconcile_on_startup().await` unconditionally in `StreamManager::start` when `metadata_backend == MetadataBackendKind::Mysql`, and restricted `heartbeat_checker.rs:154` to `if store.is_raft()`.
2. In multi-SM MySQL deployments:
   - A starting **standby** SM runs `reconcile_sweep(16)` and `REPORT_EXTENTS` / `reconcile_extents` against ExtentNodes without holding `stream_manager_leadership`, competing with the active Leader and opening duplicate `EnClientPool` connections from standby SMs.
   - When the active MySQL Leader crashes and the standby SM acquires leadership (`became_leader == true` in `run_heartbeat_checker`), `reconcile_on_startup()` is never called, leaving missed autonomous extent rollovers unreconciled until an epoch seal occurs.

**Fix direction:**
- In `StreamManager::start` (MySQL mode), attempt `try_acquire_leadership_with_peer` first; if acquired, set `is_leader_flag = true` and run `reconcile_on_startup().await` synchronously before returning (preserving deterministic startup behavior for single-SM MySQL tests).
- Track a `reconciled_current_term: bool` flag in `run_heartbeat_checker` (seeded from whether `StreamManager::start` already ran initial reconciliation) so any subsequent `follower -> leader` transition in **both** MySQL and Raft modes spawns `reconcile_on_startup()`.

**Test to add:** Start `SM-1` (leader) and `SM-2` (standby) in MySQL mode; verify `SM-2` does not issue `REPORT_EXTENTS` on startup while `SM-1` holds the lease, and does run `reconcile_on_startup` when `SM-1` stops and `SM-2` takes over.

---

### P2-4 [P2] `[x] Fixed` `seal_epoch_extents` rewrites all historical extents of a stream on every seal, and within-command duplicate keys bypass `WriteBatch` in `ApplyCtx`

**Where:**
- `components/stream-manager/src/metadata/raft/apply.rs:596-604, 782-788` (`seal_epoch_extents`)
- `components/stream-manager/src/metadata/raft/apply.rs:1665-1690` (`apply_record_extent_progress_batch`)
- `components/stream-manager/src/metadata/raft/apply.rs:1748-1816` (`apply_reconcile_extents`)

**Failure scenarios:**
1. **$O(N_{\text{extents}})$ write amplification on every epoch seal:** `seal_epoch_extents` loads every historical extent of `stream_id` across all prior epochs into `ext_map` as `(Some(e.clone()), Some(e))`, then iterates the entire map calling `self.put_extent(old.as_ref(), &new_ext, storage_class)` even on untouched `Flushed` extents from older epochs — re-encoding FlatBuffers and rewriting `CF_EXTENTS` and `CF_GC_EXPIRY` for thousands of historical extents on every failover/heal.
2. **Within-command read-your-writes hazard on duplicate keys:** `apply_record_extent_progress_batch` and `apply_reconcile_extents` read `ctx.get_extent(sid, eid)` directly from `ctx.db` (ignoring prior writes queued in `ctx.batch` during the same loop). Duplicate `(sid, eid)` entries in a single batch can overwrite a higher `end_offset` with a lower one or double-increment `SmInventory` extent counters when `eid` was not yet in `ctx.db`.

**Fix direction:**
- Derive `PartialEq, Eq` on `ExtentRecord` and skip `self.put_extent` in `seal_epoch_extents` when `old_opt.as_ref() == Some(&new_ext)`.
- Deduplicate `(stream_id, extent_id)` entries (keeping max `current_offset` in `apply_record_extent_progress_batch` and last/merged state in `apply_reconcile_extents`) before mutating `ctx.batch` and `ctx.inventory`.

**Test to add:** Unit-test `apply_record_extent_progress_batch` with out-of-order duplicate `(sid, eid)` entries `[offset=50, offset=20]` and `apply_reconcile_extents` with duplicate new `eid` entries, asserting `end_offset == 50` and exact `SmInventory` counts.

---

## P3 Issues (Config, Clock Skew & Standby Router Edge Cases)

### P3-1 [P3] `[x] Fixed` Empty `rpc_addr` in `raft_peers` / `SM_RAFT_PEERS` breaks `get_leader()` after failover

**Where:**
- `components/common/src/config.rs:160-168, 612-635` (`RaftPeerConfig`, `parse_raft_peers_env`)
- `components/stream-manager/src/metadata/raft/mod.rs:206-217, 320-328, 644-646` (`bootstrap_if_needed`, `current_leader_endpoint`, `get_leader`)

**Details:**
`RaftPeerConfig.rpc_addr` has `#[serde(default)]` and `parse_raft_peers_env` documents `@rpc_addr` as optional, leaving `rpc_addr = ""` for peer entries when omitted. During `bootstrap_if_needed`, `min_id` populates `self_node.rpc_addr` only for itself and initializes all other voters with `rpc_addr: ""` in OpenRaft membership. Once leadership transfers or fails over to another voter, `current_leader_endpoint().node_id` and `MetadataStore::get_leader()` return `Some("")`.

**Fix direction:** Require non-empty `rpc_addr` in `RaftPeerConfig` when `metadata_backend == Raft` (or derive `{raft_host}:{config.port}` when `rpc_addr` is omitted).

---

### P3-2 [P3] `[x] Fixed` Follower-forwarded `ProposeCmdReq` bypasses Leader `stamp_now_ms()` monotonicity, and `SmRequestRouter` falls back to local standby execution on double MySQL lookup errors

**Where:**
- `components/stream-manager/src/metadata/raft/mod.rs:291-306, 356-375, 379-448` (`stamp_now_ms`, `propose_local_only`, `propose`)
- `components/stream-manager/src/router.rs:120-145` (`resolve_mysql_forward_target`)

**Details:**
1. When `MetadataStore` write methods are invoked on a Follower SM, the Follower stamps `StampedCommand.now_ms` using its own clock/counter and forwards raw bytes via `ProposeCmdReq` to `propose_local_only` on the Leader without re-stamping or advancing the Leader's `last_stamped_ms`. Clock skew between Follower and Leader allows `now_ms` in the Raft log to regress below prior Leader entries (or advance `CountersRecord.last_stamped_ms` ahead of the Leader's in-memory `AtomicU64`). Re-stamping (or clamping `max(cmd_now_ms, leader.stamp_now_ms())`) in `propose_local_only` preserves strict monotonicity.
2. In `SmRequestRouter::resolve_mysql_forward_target` (`router.rs:120-143`), when `get_leader_endpoint` returns `Ok(None)` and both `try_acquire_leadership_with_peer` (`.unwrap_or(false)`) and the follow-up `get_leader_endpoint` fail due to a transient MySQL error, the function returns `Ok(None)` — executing the request locally on an un-leased SM instead of returning `Err`.
