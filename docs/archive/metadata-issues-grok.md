# Code Review: Pluggable Metadata (`MySQL` & `OpenRaft + RocksDB`), Single-Leader Forwarding, and Multiplexed EN Sessions (`2c84f42..87faeab`)

- **Reviewed range:** `2c84f4226d41b91936721ef530f9f60e91c5216b..87faeab83e79822755309286a9dac899b9e4230b` (6 commits on `opt/metadata`: `8156dff`, `90907e6`, `151955a`, `7b1975c`, `3f87374`, `87faeab`)
- **Checked against:** `docs/plan/metadata.md`, `docs/design.md`, `docs/archive/metadata-issues-carbon.md`, and `deploy/helm/lake-stream`
- **Line numbers:** refer to `HEAD` (`87faeab83e79822755309286a9dac899b9e4230b`)

## Verdict

All 5 issues identified in this review (2 P1, 2 P2, 1 P3) have been fixed and verified.

| Severity | Open | Fixed |
|----------|------|-------|
| P1 (blocker) | 0 | 2 |
| P2 | 0 | 2 |
| P3 | 0 | 1 |

---

## P1 Blockers (Single-Leader Fencing & Snapshot Crash Safety)

### P1-1 [P1] `[x] Fixed` MySQL Single-Leader execution trusts `is_mysql_leader` and keeps running after the lease expires

**Where:**
- `components/stream-manager/src/router.rs:103-106` (`SmRequestRouter::resolve_mysql_forward_target`)
- `components/stream-manager/src/router.rs:168-174` (`SmRequestRouter::forward_to_peer` self-address short-circuit)
- `components/stream-manager/src/heartbeat_checker.rs:117-159` (`run_heartbeat_checker` lease acquire/renew and detached `reconcile_on_startup`)
- `components/stream-manager/src/heartbeat_checker.rs:173-184, 587-617, 748-749` (maintenance pass, background renewer, `lease_lost`)
- `components/stream-manager/src/lib.rs:205-222` (boot-time MySQL `try_acquire_leadership` + synchronous `reconcile_on_startup`)
- `components/stream-manager/src/store/startup_and_register.rs:31-151` (`reconcile_on_startup` never re-checks leadership)
- `components/stream-manager/src/store/seal_advance.rs:337-384, 473-488` (Phase 1 `resolve_committed_offset` before `bump_epoch_and_seal_allocate`)
- `components/stream-manager/src/metadata/mysql/node_metrics_and_lease.rs:535-556` (`try_acquire_leadership`)
- `components/common/src/config.rs:658, 661` (defaults: check interval 3s, lease 10s)

**Failure scenario:**
1. `SM-1` holds `stream_manager_leadership` and `is_mysql_leader == true`. `resolve_mysql_forward_target` returns `Ok(None)` immediately and never reads the lease row again.
2. `run_heartbeat_checker` renews the lease only at the top of the loop. `check_expired_and_recover_with_lease` then scans every active stream (`get_replicas_with_liveness` per stream) before any further renewal. The background renewer starts only when `work` is non-empty, and its first `renew_leadership` waits `lease_secs / 3` (3s at the default 10s lease).
3. A scan, `reconcile_sweep`, stale-flush, or retention GC longer than 10s lets `lease_until` pass. `SM-2` `try_acquire_leadership` succeeds (`WHERE lease_until < NOW(3) OR node_id = ?`).
4. `SM-1` keeps `is_leader_flag == true` until the pass returns. The renewer sets `lease_lost` and stops further failover batches, and it does not clear `is_leader_flag`, so client and ExtentNode frames on `SM-1` still execute locally.
5. `reconcile_on_startup`, spawned at boot and again on every `became_leader`, calls `MetadataStore` directly and does not watch the flag. Both SMs run it together.
6. Epoch bumps are fenced by the `stream.epoch` CAS inside `bump_epoch_and_seal_allocate`, so the second transaction returns `EpochAlreadyAdvanced`. Both SMs already sent `SealExtentNodePrepare` in `resolve_committed_offset`. They can fence the same Primary and commit whichever Phase 1 offset wins the race. Heartbeats, progress, and retention GC are outside that CAS.
7. A `LeaderHint` whose `peer_addr` equals `self_peer_addr` takes the same local path in `forward_to_peer` (lines 169-174) with no lease check and no Raft `is_local_leader` check.

**Fix direction:**
- Fence each MySQL mutation with the leadership row (`id = 1 AND node_id = ? AND lease_until >= NOW(3)`), or drop `is_mysql_leader` and resolve the lease on every request.
- Renew across the whole maintenance pass, including the pre-`work` scan. On renewal failure, clear `is_leader_flag` before the in-flight batch finishes.
- Cancel `reconcile_on_startup` when the lease is lost. Skip `handle_frame` on a self-hint unless this node still holds the lease (MySQL) or `ensure_linearizable` succeeds (Raft).

**Test to add:** Two MySQL StreamManagers, lease 2s, and a leader pass that blocks in the stream scan for longer than the lease. Assert the standby's `try_acquire_leadership` returns true, the old leader's next `CreateStream` / `Heartbeat` is forwarded or rejected, and only one SM issues `SealExtentNodePrepare` for a given `(stream, epoch)`.

---

### P1-2 [P1] `[x] Fixed` `build_snapshot` publishes `CURRENT` and prunes files without `snapshot_lock`, racing `install_snapshot`

**Where:**
- `components/stream-manager/src/metadata/raft/state_machine.rs:369-445` (`RocksSnapshotBuilder::build_snapshot`: read lock dropped at line 391; `write_current_pointer` + `prune_old_snapshots` at 443-444)
- `components/stream-manager/src/metadata/raft/state_machine.rs:545-601` (`install_snapshot`: `write_current_pointer` at 593, `prune_old_snapshots` at 600, both outside the write lock held only inside `apply_snapshot_file_to_db`)
- `components/stream-manager/src/metadata/raft/state_machine.rs:79-95` (`prune_old_snapshots` deletes every other `snap-*.snap`, including `snap-installed-*`)
- `components/stream-manager/src/metadata/raft/state_machine.rs:43-61` (`RocksStateMachine::new` recovery: marker file, else `CURRENT`)
- OpenRaft 0.10.2 `src/core/sm/worker.rs` `Worker::build_snapshot` spawns the builder and continues apply / `InstallFullSnapshot` on the state-machine worker

**Failure scenario:**
1. This node is Raft leader. OpenRaft spawns `build_snapshot`. The builder takes `snapshot_lock` only long enough to create a `rocksdb::Snapshot`, then drops it and writes `snap-{idx}-{nonce}.snap` while apply continues.
2. The node steps down and `install_snapshot` runs on the worker: it renames `snap-installed-{idx}-{nonce}.snap`, writes `CURRENT` to that name, sets `KEY_SM_INSTALLING_SNAPSHOT`, and starts clearing `SM_DATA_CFS`.
3. The in-flight build finishes, writes `CURRENT` back to the older `snap-*` file, and `prune_old_snapshots` deletes `snap-installed-*`.
4. A crash in that window leaves the installing marker pointing at a deleted file. Recovery falls through to `CURRENT`. If `CURRENT` names the older snapshot, recovery replays that snapshot over a half-wiped DB.
5. If the Raft log was already purged up to the installed index, the gap between the restored snapshot and the purged prefix does not replay.

`write_current_pointer` syncs the temp file and `rename`s it, and it does not `fsync` the snapshot directory, so a crash can also lose the directory entry that `CURRENT` depends on.

**Fix direction:**
- Hold one lock across snapshot-file publish, `CURRENT` update, and prune in both `build_snapshot` and `install_snapshot`.
- Before publishing a build, re-read `KEY_SM_LAST_APPLIED` under that lock and delete the new file when an install has moved the applied index.
- `fsync` the snapshot directory after the `CURRENT` rename.
- Keep the existing crash test (marker set, install file present). Add the overlap below.

**Test to add:** Start `build_snapshot`, block it after the RocksDB snapshot is taken and before `write_current_pointer`, run `install_snapshot` to completion, then let the build finish. Assert `CURRENT` still names the installed snapshot, `KEY_SM_INSTALLING_SNAPSHOT` is clear, and the installed keys survive. Repeat with a crash injected after the build's prune and assert recovery does not load the older snapshot.

---

## P2 Issues (Readiness & Forwarded Propose)

### P2-1 [P2] `[x] Fixed` Raft `/readyz` treats a cached `current_leader` as quorum

**Where:**
- `components/stream-manager/src/metadata/raft/mod.rs:532-543` (`RaftMetadataBackend::ping`)
- `components/stream-manager/src/lib.rs:406-417` (`/readyz` calls `store.ping()`)

**Failure scenario:**
1. `ping` returns success when `current_leader_endpoint()` is `Some`, then reads inventory through `read_snap` (no `ensure_linearizable`).
2. `current_leader` is the local metrics watch. A fully partitioned former leader keeps `current_leader == Some(self)` until it observes a higher term, which it cannot do while partitioned.
3. `/readyz` stays `200 OK`. Client reads on that node fail in `read_linearizable`, and writes block in `client_write` until the Raft timeout. Kubernetes keeps routing to the isolated leader.

Followers that can name a leader also pass `ping`. That is acceptable while they can forward. The partitioned former leader cannot.

**Fix direction:**
- `ping` on the local leader should call `ensure_linearizable(ReadPolicy::ReadIndex)` and fail `/readyz` on `QuorumNotEnough` / `ForwardToLeader`.
- A follower should report ready only when it still has a leader endpoint and a recent successful peer RPC, or when a forwarded readiness check to that leader succeeds.

**Test to add:** Three-node Raft cluster. Stop two voters so the old leader loses quorum without seeing a higher term. `GET /readyz` on the isolated leader must return 503, and `DescribeStream` must return an error.

---

### P2-2 [P2] `[x] Fixed` `RaftMetadataBackend::propose` drops `ProposeCmdOutcome::Error` from the hint hop

**Where:**
- `components/stream-manager/src/metadata/raft/mod.rs:428-455` (`propose`, specifically the `LeaderHint` arm at 439-450)

**Failure scenario:**
1. `client_write` returns `ForwardToLeader`. `propose` sends `ProposeCmdReq` to `leader_addr`.
2. That peer answers `ProposeCmdOutcome::LeaderHint(hint)` (it is no longer leader).
3. The follow-up `propose_cmd(&hint)` returns `ProposeCmdOutcome::Error`. The `if let ProposeCmdOutcome::Response` misses it, the error is discarded, and the `for attempt in 0..3` loop continues.
4. The caller eventually sees `Raft propose exhausted leadership retries` instead of the peer's error (`not leader`, decode failure, apply `ErrInternal`). A deterministic reject is retried twice and reported as a timeout-shaped failure.

`ProposeCmdOutcome::Error` on the first hop (line 452) is returned. Only the hint hop swallows it.

**Fix direction:**
- Match `ProposeCmdOutcome::Error` and `LeaderHint` from the hint hop the same way as the first hop: return the error, or follow one more hint and then return `ProposeCmdOutcome::Error`.

**Test to add:** Follower `propose` where the first peer returns a leader hint and the hinted peer returns `ProposeCmdResp.ok = false` with a fixed `error_msg`. Assert that message is the `StorageError`, with a single hint RPC.

---

## P3 Issues (ExtentNode Connect Timeout)

### P3-1 [P3] `[x] Fixed` ExtentNode `Connect` handshake still uses `StreamClient`'s 2s default timeout

**Where:**
- `components/extent-node/src/stream_manager_client.rs:123-157` (`SmSession::get_or_connect`, `client.send_frame(connect_frame)` at line 136)
- `components/client/src/stream_client/mod.rs:542-556` (`send_frame` vs `send_frame_with_timeout`)
- `components/stream-manager/src/router.rs:160-166` (forward floor is 12s only for `IsolateNode` and `DeleteStream`; `Connect` stays at 2s)

**Failure scenario:**
1. `get_or_connect` registers the ExtentNode with `send_frame`, which waits `request_timeout` (default 2000ms).
2. `IsolateNode` was given `send_frame_with_timeout` so an 8s budget survives. `Connect` was not.
3. A Follower that must forward `Connect`, or a Leader whose `register_node` exceeds 2s, fails the handshake. `get_or_connect` rotates `addr_index` and tries the next SM. Under a slow Leader, every address fails the same way and startup registration retries in a loop.

**Fix direction:**
- Send the `Connect` frame with `send_frame_with_timeout` using the session `request_timeout` override (or the same floor as other control RPCs that the Follower must forward).

**Test to add:** Follower SM whose forwarded `Connect` handler sleeps 3s. Assert `get_or_connect` completes against that Follower when `request_timeout` is 5s, and the shared session stays up for the following heartbeat.
