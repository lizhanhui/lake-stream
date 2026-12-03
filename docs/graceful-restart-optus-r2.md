# Code Review Round 2: Graceful ExtentNode Decommissioning Fixes

- **Reviewed commit:** `a3c0d97` ("Fix graceful decommissioning review issues…"), as the diff `be54a37..a3c0d97`
- **Checked against:** `docs/plan/graceful-restart.md`, `docs/design.md` (Scheduled Decommissioning), and the previous review `docs/graceful-restart-opus.md` (revision 2)
- **Branch state when written:** `feat/graceful-restart` at `2fcb0fa`. That commit only changes `client/src/lib.rs`, `metadata.rs` (seek replica ordering, node-scoped joins), `docs/design.md` and tests. It does not touch the code behind the findings below, so they still apply. `2fcb0fa` itself was **not** reviewed.
- **Line numbers** refer to `2fcb0fa`.

## Verification Performed

| Check | Result |
|-------|--------|
| `cargo test --test node_isolation_integration --locked` (local MySQL + S3) | 8/8 passed |
| `cargo test -p rpc node_management --locked` | 1/1 passed |
| `cargo check --all-targets --locked` | Clean |
| `helm lint deploy/helm/lake-stream` (with required MySQL values set) | Passed |
| `git diff --check be54a37 a3c0d97` | Clean |

**About evidence:** every open issue below was found by tracing code. None was reproduced by a failing test. Each one names the test that would confirm it and guard the fix.

## Verdict

**Request changes before production rollout.**

The fixes close the original single-stream C1 case (Phase 1 completes, Phase 2 never arrives) and the steady-state C2 case (capacity already insufficient). Several paths can still lose acknowledged RF=1 S3 records on shutdown, and the planned-seal capacity check can still go stale under concurrent isolation.

| Severity | Open |
|----------|------|
| P1 (blocker) | 5 |
| P2 | 2 |

---

## Status of Revision 2 Findings

| Rev 2 | Status | Notes |
|-------|--------|-------|
| C1 RF=1 data loss on SIGTERM | **Partially fixed** | Adds prepare rejection, an unconditional bounded Phase 2 wait, and RF=1 pending promotion. Four residual paths remain: R2-1 to R2-4. |
| C2 Sweep fences a stream it cannot re-place | **Partially fixed** | `SealMode::PlannedEvacuation` now checks the configured RF quorum before Phase 1, and the sweep uses the configured RF. The check is still a snapshot (R2-5). |
| I1 Isolate RPC has no budget | **Partially fixed** | Helm plumbs `shutdownIsolateTimeoutSecs`, the EN loops `isolate_self`, and a 5 s pass budget was added. The budget does not bound the batch in progress (R2-6). |
| I2 `lsctl --wait` reports Dead as drained | **Fixed** | `--wait` exits non-zero on Dead or Alive. `describe_nodes` reports `drain_safe = false` for Dead nodes. Covered by the lsctl test. |
| I3 Silent loss of redundancy | **Fixed** | Adds `streams_degraded` and heartbeat re-expansion, and documents the policy. Re-expansion adds steady-state cost (R2-7). |
| I4 Test gaps | **Mostly fixed** | New tests cover RF=1/RF=2/timeout-0 SIGTERM, the degraded RF=5 skip, the sweep and `repair_unready_extents`, client retries, and Dead-node `--wait`. The races in R2-1 to R2-5 are not covered. |
| M1 `describe_nodes` N+1 scans | Fixed | Uses a fixed number of bulk grouped queries. |
| M2 Swallowed errors | Fixed | Adds `warn!` on each path. |
| M3 `isolate_self` stops at first SM error | Fixed | Tries the next SM on `IsolateNodeRespError`. |
| M4 Restart clears isolation | Documented | Stated as intentional in the plan and design. |
| M5 `streams_failed` covers two causes | Fixed | Adds `streams_skipped` to the wire format. |
| M6 `unisolate` mid-evacuation | Fixed | Re-checks `is_node_draining` between batches. |
| M7 Plan/implementation drift | Fixed | Plan updated. |
| M8 Read re-seek scope | Fixed | Retries only on `Network` / `Internal` errors. |

---

## Open Issues

### R2-1 [P1] Shutdown can interrupt a Prepare after it fences writes but before it seals the extent

**Where:** `components/extent-node/src/store/seal.rs:100-149`, `components/extent-node/src/lib.rs:355-375`, `components/extent-node/src/store/mod.rs:653-655`

**Failure scenario:**
1. A `SealExtentNodePrepare` passes the `rejecting_seal_prepare` check (`seal.rs:100`), then fences the epoch (`mark_epoch_sealed`, `seal.rs:114`).
2. It yields while waiting for an in-flight writer to drain (`seal.rs:137-149`). `FLAG_SEAL_FLUSH_PENDING` is not set until `stream.seal()` runs later (`seal.rs:218-230`).
3. `stop()` sets the reject flag and checks `has_seal_flush_pending()`. It sees nothing pending, skips the wait, and closes ingress. `handler.rs:200` (`conn_tasks.abort_all()`) cancels the Prepare task.
4. The RF=1 fallback `seal_standalone_s3_active_extents_for_shutdown()` skips the stream because its epoch is fenced (`mod.rs:653-655`). `promote_standalone_pending_seal_flushes_for_shutdown()` needs a sealed, pending extent, so it does nothing.
5. The active extent's acknowledged records exist only in RAM, and the process exits.

**Fix direction:**
- Make the admission check and the fence atomic. For example, check the flag under the same `role_transition` write lock that `mark_epoch_sealed` takes, or keep an "admitted Prepare" counter that `stop()` waits on before closing ingress.
- After ingress closes, treat a **fenced but still Active** standalone RF=1 S3 extent as sealable at its local committed offset (RF=1 has no quorum, so the local offset is authoritative).

**Test to add:** RF=1 S3 stream with acknowledged records; inject a pause between `mark_epoch_sealed` and `stream.seal()` (a test hook or a held in-flight writer); call `stop()`; assert every acknowledged record is readable from S3.

### R2-2 [P1] Shutdown promotion ignores older RF=1 epochs whose Phase 2 is pending

**Where:** `components/extent-node/src/store/mod.rs:608-619`, `components/extent-node/src/stream.rs:2029-2039`, `components/extent-node/src/store/register.rs:243`

**Failure scenario:**
1. With `shutdown_isolate_timeout_secs = 0` (supported), or any normal client-driven seal, SM seals epoch E1 on a single Alive RF=1 node. It then registers E2 on the **same** node. Phase 2 for E1 is sent from a detached task (`stream-manager/src/store.rs:2992`) and can arrive late.
2. `RegisterExtent(E2)` replaces the stream epoch and the `ReplicaInfo` (`register.rs:243`). E1's extent stays in RAM with `FLAG_SEAL_FLUSH_PENDING` set.
3. The node stops before E1's Phase 2 arrives. Promotion checks only `stream.epoch()` (E2) and `primary_replica_at(stream, E2)` (`mod.rs:612-619`), and `promote_pending_seal_flushes_for_shutdown` filters on `ext.epoch == epoch` (`stream.rs:2032-2038`). E1 is never promoted.
4. E1's records are lost.

Phase 2 itself already handles this case: `seal.rs:599-625` treats the pending bit as proof of historical Primary ownership after a newer `RegisterExtent`. Shutdown promotion does not.

**Fix direction:** When Prepare sets the pending bit, record that the extent belonged to a standalone Primary (for example, a per-extent flag). Have shutdown promotion scan **all** pending extents, not only the current epoch.

**Test to add:** RF=1 S3 stream on node A; seal so that E2 is registered on node A; withhold E1's `SealExtentNodeCommit`; stop node A; assert E1's records are readable.

### R2-3 [P1] A full update queue can leave uploaded records unreadable

**Where:** `components/extent-node/src/store/mod.rs:619-634`, `components/extent-node/src/stream.rs:2046-2050`, `components/extent-node/src/stream_manager_client.rs:310-314`, `components/stream-manager/src/metadata.rs:3414` (`record_extent_flushed`, rejection at `3566`), `components/stream-manager/src/store.rs:3350-3363`

**Failure scenario:**
1. Phase 1 ran on the EN, but SM never committed the seal in MySQL (SM crashed, or the test's manual-Prepare scenario). In MySQL the extent is still `Active`.
2. Promotion marks the extent `quorum_sealed`, `sm_seal_acked` and `flush_authorized` **locally** (`stream.rs:2048-2050`), then sends `UpdateExtentSealed` with `try_send`. If the 1024-entry update queue is full, the error is ignored (`mod.rs:623`).
3. `reconcile_unflushed_extents()` does not re-send it, because it skips fenced epochs (`mod.rs:504`) and the extent is already marked acknowledged.
4. `flush_pending_updates()` ignores both a full barrier channel and its own timeout (`stream_manager_client.rs:310-314`), so it is not proof of delivery.
5. The S3 upload succeeds, but `record_extent_flushed` rejects `UpdateExtentFlushed` because the row is `Active` or missing. SM replies `epoch_active = false` (`store.rs:3350-3363`), and the EN treats that as success. The object exists in S3, but metadata never points to it, so normal reads cannot find it.

**Fix direction:**
- Do not set `sm_seal_acked` locally during shutdown promotion. Leave it to the real SM acknowledgement.
- Deliver the shutdown `UpdateExtentSealed` with backpressure and retry (an awaited `send` bounded by the shutdown deadline), and confirm the acknowledgement before treating the extent as durable.
- Have `flush_pending_updates` report whether the barrier completed, and log or act on the failure.

**Test to add:** shrink or saturate the update queue (or delay SM), run the manual-Prepare C1 scenario, and assert that the extent ends up `Flushed` in MySQL and readable through `ClusterClient::read`.

### R2-4 [P1] Shutdown can leave authorized RF=1 extents out of the S3 drain

**Where:** `components/extent-node/src/lib.rs:381-397`, `components/extent-node/src/store/mod.rs:539-556`, `components/extent-node/src/s3_flusher.rs:236-282`

**Failure scenario:**
1. During shutdown the tick task has already stopped (`lib.rs:372-375`), so nothing retries reconciliation periodically.
2. `stop()` runs `reconcile_unflushed_extents()` twice. Each pass uses `try_send` on the 1024-entry flush queue and stops at the first failure, expecting a "retry on next tick" that never comes (`mod.rs:545-556`).
3. With many promoted standalone extents, or S3 workers briefly stalled, the queue can be full on both passes.
4. `drain_remaining` uploads only what is already queued or in flight (`s3_flusher.rs:236-282`). It never enumerates authorized extents again. Extents left out are lost at exit, even if S3 recovers and the drain finishes well within `shutdown_flush_timeout_secs`.

**Fix direction:** Add a shutdown-specific enqueue that waits for queue capacity (awaited `send` bounded by the flush deadline), or alternate draining and reconciling until no authorized, unflushed extent remains or the deadline passes. Log anything still unflushed at exit.

**Test to add:** use a small flush queue or an S3 uploader that stalls and then recovers; create more authorized RF=1 extents than the queue holds; stop the node; assert that all of them reach `Flushed`.

### R2-5 [P1] The planned-seal capacity check can go stale under concurrent isolation

**Where:** `components/stream-manager/src/store.rs:2889-2938` (pre-check at `2890`, Phase 1 at `2915`, allocation at `2935-2938`)

**Failure scenario:**
1. Four Alive nodes; an RF=5 stream already degraded to 3 replicas (planned quorum = 3).
2. Operator isolates replica X. For this stream, the pre-check sees 3 Alive nodes (≥ 3) and passes.
3. Before the allocator reads its candidates, a second isolation (another operator, or a SIGTERM self-isolation) marks a different node Draining.
4. Phase 1 has already fenced the live Primary. `pick_nodes_excluding` reads 2 Alive nodes and fails ("need at least 3"). MySQL is unchanged, but the old epoch is fenced on the EN.
5. The stream is unwritable until capacity returns. Every client `sm.seal` and every sweep tick repeats the failure.

The pre-check and the allocator each call `get_alive_nodes()` separately, with a Phase 1 RPC in between.

**Fix direction:** Choose a successor replica set **before** Phase 1 and pass it to allocation, excluding only nodes that fail during Phase 1. Alternatively, serialize planned seals with `mark_node_draining` (for example, a cluster-level placement lock or a capacity reservation) so the capacity seen by the check cannot shrink before allocation.

**Test to add:** RF=5 stream degraded to 3 replicas on 4 Alive nodes; pause `seal_and_advance_epoch_planned` after the pre-check (test hook); isolate a second node; resume; assert the stream is still writable at its original epoch.

### R2-6 [P2] The 5 s isolate pass budget does not bound the batch in progress

**Where:** `components/stream-manager/src/store.rs:1662-1750` (batch loop), `1755-1825` (post-pass work)

**Failure scenario:** The deadline is checked only before starting batch 2 or later. Batch 1 always runs, and a running batch is never time-limited. After the loop, the DR flush inspection runs once per unflushed sealed extent, followed by three more SQL scans. On a dense node, or with a slow MySQL or EN, one pass can exceed the EN's remaining `isolate_self` budget. The EN then times out, closes ingress while SM is still sealing, and the request keeps running on SM (handlers are not cancelled when the client disconnects). This feeds R2-1 and R2-2.

**Fix direction:** Bound each `seal_and_advance_epoch_planned` call (or the whole batch) with `tokio::time::timeout_at(pass_deadline)`, and bound or skip the post-pass DR flush loop once the deadline has passed. Consider passing the caller's remaining budget in `IsolateNode` so SM can stop before the EN gives up.

**Test to add:** inject latency into Phase 1 or `RegisterExtent` so that one batch takes longer than the budget; assert `IsolateNode` returns within a stated limit and the EN still shuts down without data loss.

### R2-7 [P2] Re-expansion adds a per-stream MySQL lookup to every heartbeat sweep

**Where:** `components/stream-manager/src/heartbeat_checker.rs:332-345`

**Failure scenario:** With no node draining and every stream at full RF, `reexpansions_queued` never increments. Every healthy stream therefore triggers `get_stream_replication_factor` on every tick, on top of the existing per-stream `get_replicas_with_liveness`. This roughly doubles the leader's per-tick query count in steady state. The scan runs **before** the background lease-renewal task starts (`heartbeat_checker.rs:368`), so on large clusters a longer scan uses up more of the leader lease.

**Fix direction:** Return `replication_factor` from `get_streams_with_active_extents` (join `stream`), or batch-load RF for all active streams once per tick.

**Test to add:** a unit or metrics test asserting that the number of queries per sweep does not grow with the number of healthy full-RF streams; or at least a benchmark note in the plan.

---

## Recommended Order of Work

1. **R2-1, R2-2, R2-3, R2-4** (RF=1 durability on shutdown). They share one design question: what local state proves that an RF=1 extent must be uploaded and recorded before exit. Fix them together, with one deterministic shutdown test harness that can pause Prepare, withhold Phase 2, and saturate the update and flush queues.
2. **R2-5**: choose placement before Phase 1, or serialize planned seals with draining.
3. **R2-6**: enforce the pass deadline on in-flight work.
4. **R2-7**: remove the per-stream RF query.
