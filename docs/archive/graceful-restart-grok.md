# Code Review: Graceful ExtentNode Decommissioning (`be54a37`)

Reviewed commit: `be54a37bbeea6358dec7f02c6736f924a7ccfbe7` on `feat/graceful-restart` (*Add graceful ExtentNode decommissioning, isolation API, and lsctl CLI*).

Scope: design, implementation, and testing of `NodeState::Draining`, `DescribeNode` / `IsolateNode` / `UnisolateNode`, StreamManager evacuation, `ExtentNode` SIGTERM self-isolation, `ClusterClient` failover smoothing, and the `lsctl` admin CLI.

**Verdict:** The lifecycle model is the right one, and the happy path matches it. `Draining` stays reachable for seal, read, and S3 flush, and only `Alive` is eligible for placement. Two shutdown and operator-wait behaviors will report success, or drop the fast path, while data is still only in memory. Fix the `--wait` / `Dead` success criteria and the SIGTERM timeout-versus-ingress interaction before relying on this for Spot reclaim or rolling upgrade.

The integration tests were not executed as part of this review. They are `#[serial]` and require MySQL plus S3.

---

## Design

`NodeState::Draining = 3` is the right split. Marking the node `Dead` would revive it on the next heartbeat and would skip Phase 2 commit, unflushed reads, and `ForwardFlushed`. Keeping `get_alive_nodes` as `state = Alive` and treating `Alive` and `Draining` as reachable in `get_replicas_with_liveness` matches the seal-and-new design.

The incarnation rules are also right, and the MySQL assignment order is load-bearing. Same-process reconnects stay `Draining`. A new `incarnation_id` rejoins as `Alive`. Heartbeat expiry and `Disconnect` both go to `Dead`. `IsolateNode` is idempotent. `UnisolateNode` refuses an address owned by another live node.

```2082:2094:components/stream-manager/src/metadata.rs
        // NOTE: In MySQL `ON DUPLICATE KEY UPDATE`, assignments are evaluated left-to-right.
        // `state` MUST appear before `incarnation_id` so the conditional compares against
        // the previously persisted `incarnation_id`.
        sqlx::query(
            "INSERT INTO node (node_id, addr, heartbeat_interval_ms, last_heartbeat, state, availability_zone, placement_group, incarnation_id) \
             VALUES (?, ?, ?, NOW(3), ?, ?, ?, ?) \
             ON DUPLICATE KEY UPDATE addr = VALUES(addr), \
             heartbeat_interval_ms = VALUES(heartbeat_interval_ms), \
             last_heartbeat = NOW(3), \
             state = IF(state = ? AND incarnation_id != 0 AND incarnation_id = VALUES(incarnation_id), state, VALUES(state)), \
             availability_zone = VALUES(availability_zone), \
             placement_group = VALUES(placement_group), \
             incarnation_id = VALUES(incarnation_id)",
        )
```

Evacuation reuses `seal_and_advance_epoch` in batches of 16, with `heartbeat_checker` and `repair_unready_extents` as the catch-up path. That is the right split between the synchronous RPC and a leader sweep. The quorum pre-check matches `Allocator::pick_nodes_excluding`, which already allows a degraded replica set when at least `RF/2+1` alive nodes remain.

`drain_safe` is not "this node's uploads finished." `describe_nodes` and `isolate_node` set it from `get_cluster_drain_safety(Some(node_id)).is_safe()`, which is cluster-wide: zero at-risk sealed extents if this node is excluded, and zero under-replicated active extents anywhere. A peer still holding the RAM copy makes `drain_safe` true while `unflushed_sealed_s3_extents > 0`. Any unrelated `primary_ready = 0` stream makes it false. `lsctl isolate --wait` also requires the local unflushed count to hit zero, so the wait loop is stricter than the flag. The design note describes only the at-risk count plus local active extents.

Isolation is committed before that pre-check:

```1609:1636:components/stream-manager/src/store.rs
        let node = self.store.mark_node_draining(&resolved.node_id).await?;
        info!(
            "isolate_node: marked node {} (addr={}) as Draining",
            node.node_id, node.addr
        );

        // Seal and fail over every active stream having a replica on this node
        // (both Primary and Secondary roles) in bounded-concurrency batches.
        // Pre-check that enough `Alive` peers exist to satisfy each stream's write
        // quorum BEFORE calling `seal_and_advance_epoch` so we never fence a live
        // Primary when no successor epoch can be allocated.
        let active_streams = self.store.get_active_streams_on_node(&node.addr).await?;
        let alive_peer_count = self.store.get_alive_nodes().await?.len();
        // ...
            if alive_peer_count < quorum {
                // ...
                streams_failed += 1;
                continue;
            }
```

A node that cannot be evacuated is already out of the allocator. Existing streams keep serving, but placement capacity is gone until `unisolate`. On a 3-node RF=3 cluster, isolating the second node leaves one `Alive` node and skips the seal.

---

## Implementation

### `lsctl isolate --wait` treats a crash as a finished drain

`is_node_fully_drained` returns true as soon as the node is `Dead`:

```498:504:src/bin/lsctl.rs
fn is_node_fully_drained(node: &NodeDetail) -> bool {
    node.state == NodeState::Dead
        || (node.active_primary_count == 0
            && node.active_secondary_count == 0
            && node.unflushed_sealed_s3_count == 0
            && node.drain_safe)
}
```

`describe_nodes` makes that look healthy. Active and unflushed counts are joined only to `Alive`/`Draining` rows, and a `Dead` node is hardcoded to `drain_safe = true` with `at_risk = 0`:

```2716:2724:components/stream-manager/src/metadata.rs
            let (at_risk_sealed_s3_count, drain_safe) = if state == NodeState::Dead {
                (0, true)
            } else {
                let safety = self.get_cluster_drain_safety(Some(&node_id)).await?;
                (
                    safety.at_risk_sealed_s3_extents,
                    safety.is_safe() && active_primary_count == 0 && active_secondary_count == 0,
                )
            };
```

Heartbeat expiry during `--wait` (the Spot case this feature is for) exits 0. Sealed bytes that never reached S3 are invisible in that response.

### SIGTERM can close ingress while StreamManager is still sealing

`isolate_self` is one synchronous RPC. The default budget is 10 seconds (`shutdown_isolate_timeout_secs`). A read timeout returns `None` and does not mean the server stopped:

```294:300:components/extent-node/src/stream_manager_client.rs
                Err(_) => {
                    warn!(
                        "isolate_self({}): timed out waiting for SM {addr}",
                        self.node_id
                    );
                    return None;
                }
```

`ExtentNode::stop` then closes the listener. The in-flight `IsolateNode` on StreamManager is still in `seal_and_advance_epoch`, whose Phase 1 needs this process to answer `SealExtentNodePrepare`. The pod grace period in Helm is 180 seconds (`extentNode.terminationGracePeriodSeconds`), so the default cuts the fast path off long before Kubernetes will SIGKILL.

The Phase 2 wait does not cover that failure. It runs only when `isolate_self` returns `Some` and `streams_sealed > 0`, and only for one second:

```332:347:components/extent-node/src/lib.rs
        if !self.shutdown_isolate_timeout.is_zero()
            && let Some(res) = self
                .stream_manager_client
                .isolate_self(self.shutdown_isolate_timeout)
                .await
            && res.streams_sealed > 0
        {
            // Give SM's async Phase 2 `SealExtentNodeCommit` tasks a brief window
            // to deliver commit + enqueue S3 flushes before closing TCP ingress.
            let commit_wait_deadline = tokio::time::Instant::now() + Duration::from_secs(1);
            while self.store.has_seal_flush_pending()
                && tokio::time::Instant::now() < commit_wait_deadline
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
```

Phase 2 is `tokio::spawn`ed inside `seal_and_advance_epoch` and is what clears `FLAG_SEAL_FLUSH_PENDING` and enqueues the S3 flush. `reconcile_unflushed_extents` only re-enqueues extents that already have `FLAG_FLUSH_AUTHORIZED`. A pending seal flag left after the 1-second wait, or after a timeout that skips the wait, is not flushed by the CARBON-004 fallback. For RF=1 that buffer is the only copy. `lsctl`'s global `--timeout-ms` (default 10s) has the same shape: the isolate RPC can time out after StreamManager has already moved the node to `Draining`.

### Cold reads still prefer the draining replica

`seek_extent` / `seek_timestamp` append strictly `Alive` nodes only when no historical replica is `Alive`. The draining replica stays `is_alive = true` and keeps role 0, so it is tried first. The new `ClusterClient` read retry runs only when the extent was not already `Flushed`, so a flushed object served by a node that then exits does not re-seek.

### `describe_nodes` scales poorly

Every node calls `get_cluster_drain_safety`, which scans sealed and active S3 extents twice. `lsctl describe extent-node` with no target is O(nodes × extents). One cluster-wide safety snapshot joined to per-node counts would match the current answers.

### Smaller issues

- Every isolate, unisolate, and describe failure is `ErrorCode::InternalError`, including not found, `Dead`, and an ambiguous address.
- `remaining_active_extents` is `get_active_streams_on_node().len()`, a count of `(stream_id, epoch)` pairs.
- `get_active_streams_on_node` treats `n.incarnation_id IS NULL` as an incarnation match. `get_active_streams_on_draining_nodes` does not. A replica whose node join misses is included.
- Helm still has no `shutdown_isolate_timeout_secs` and no `preStop` `lsctl isolate --wait`. Rolling restart depends on the 10-second SIGTERM path plus the existing `/readyz` gate. `serde(default)` keeps old config files loading.
- The `NotPrimary` / `EpochStale` retry in `append` and `append_batch` is copied in full. `refresh_route` does update the cache when `DescribeStream` already shows a new primary, which is what the empty match arm relies on.

The wire path itself is consistent: opcodes `0x38` / `0x3A` / `0x3C`, FlatBuffers tables, encode/decode, and `StreamClient` methods line up, and `sm_nodes_count{state="draining"}` is exported.

---

## Testing

`tests/node_isolation_integration.rs` and the frame round-trip tests cover the happy path well:

- Live appends while the RF=3 primary, then a secondary, are isolated; offsets and payloads match; the sealed extent is readable after the isolated node stops.
- Heartbeats do not revive `Draining`. A direct `register_node_with_incarnation` with the same id keeps `Draining`. `unisolate` returns `Alive`. A new process incarnation rejoins `Alive`. `kill` moves `Draining` to `Dead`. Isolate and unisolate of a `Dead` node fail.
- `ExtentNode::stop` with the heartbeat checker interval at 60 seconds still advances the epoch and flushes extent 1, with live RF=2 appends.
- The `lsctl` binary is executed for `describe` (node, stream, extent), `isolate --wait`, and `unisolate`, in table and JSON.

These do not cover the failure modes above:

- The RF=1 stream is never pinned to the isolated node, so a single-copy primary drain is accidental.
- The crash test writes no records and does not assert a DR `FlushExtent` or a durable object. `docs/plan/graceful-restart.md` says it does.
- Nothing asserts that a below-quorum isolate skips `seal_and_advance_epoch` and leaves the extent writable.
- Nothing asserts `--wait` fails when the node dies, or that SIGTERM still flushes an RF=1 extent if `IsolateNode` exceeds 10 seconds or Phase 2 lands after the 1-second wait.
- Cold-read routing, address-conflict `unisolate`, and a real same-incarnation TCP reconnect are untested. The reconnect case calls `MetadataStore` directly.
