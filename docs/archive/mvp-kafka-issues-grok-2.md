# Review: Kafka MVP audit fixes (second pass)

Commits reviewed:

- `170656ab58e50e9f71522a3fbe216e16137628ad` — fix: resolve Kafka MVP audit findings (KB-001 through KB-008)
- `a0e3925f687b8f8b787fc473fb1fe36c05e01117` — fix: satisfy clippy::manual_flatten in kafka_mvp_integration

Baseline: `9820b7d7bd06ee6f569935739db5495f9a465fa4` (findings in [`docs/archive/mvp-kafka-issues-grok.md`](archive/mvp-kafka-issues-grok.md)).

Scope: the fix diff in `broker-core`, `protocol-kafka`, `client`, `extent-node`, `stream-manager`, `rpc`, Helm broker templates, and `tests/kafka_mvp_integration.rs`.

`170656a` closes the original quorum-read, trim, coordinator-fencing, metrics, and API-advertisement findings. Three behaviors are still wrong: a byte-capped Fetch reports a fake high watermark for the partitions it did not read, VIP coordinator forwarding cuts off Join/Sync at 30 seconds, and `DeleteStream` still deletes MySQL metadata when replica or S3 cleanup did not succeed. Leader epoch can also move backward after a historical read.

Reviewed by reading `9820b7d..a0e3925`. The suites cited in the fix commit were not re-run.

## Status of KB-001 .. KB-008

| ID | Status | What landed |
|----|--------|-------------|
| KB-001 | Fixed | `read_extent_bounded` reads `ExtentState::Active` only from `ROLE_PRIMARY` (no secondary hedge). A Fetch that never touches the active extent calls `query_primary_offset`, and that value replaces `CachedPartitionState.high_watermark`. |
| KB-002 | Fixed | Every Fetch refreshes `trim_offset` on a 5s TTL and returns `OFFSET_OUT_OF_RANGE` when `fetch_offset < trim`. Custom `retention.ms` (other than `-1` or the cluster default) is `INVALID_CONFIG`. `DescribeConfigs` marks `retention.ms` read-only. |
| KB-003 | Fixed | Heartbeat `UPDATE` must match `(broker_id, incarnation_id)` and `rows_affected > 0`. The process no longer inserts itself into the live set. `is_local_group_coordinator` requires this incarnation. `ensure_group_loaded` restores `broker_group_member`. Join/Sync persist the snapshot before waiters are woken; persist failure evicts the group. Dropped waiters get `NOT_COORDINATOR` when ownership has moved. |
| KB-004 | Partial | Control-plane topic reads bypass the 2s cache. `UnknownStream` on Produce/Fetch evicts the catalog entry. `BindingStore` reloads on create and delete. ExtentNode `DeleteStream` drops the in-memory stream. StreamManager still deletes MySQL rows after a failed or timed-out replica/S3 cleanup (KB2-003). |
| KB-005 | Fixed | Per-API response counters (`api`, `error_code`) and latency histograms. `fastrace` spans on dispatch, append, and fetch. `/readyz` checks MySQL, incarnation liveness, and StreamManager. Shutdown stops accept and drains in-flight responses for up to 5s before deregistering. |
| KB-006 | Fixed | Advertised Produce is v3..v9 and Fetch is v4..v13. `enable.idempotence=true` is an integration assertion that the producer fails. KIP-74, LogAppendTime `maxTimestamp`, and readiness are covered. |
| KB-007 | Partial | Member `OffsetCommit` outside `Stable` returns `REBALANCE_IN_PROGRESS`. Static rejoin with an unchanged subscription keeps the generation (the new member id is fenced against the old one; the test asserts that). Fetch/Metadata epoch can decrease when a read only sees an older sealed extent (KB2-004). |
| KB-008 | Partial | `advertise_vip` publishes one broker (id 1) at the VIP in Metadata and FindCoordinator. Group RPCs on a non-owner pod are forwarded to the owner. The forward deadline is 30s and there is no hop limit (KB2-002). Helm still uses a Deployment, which is the intended shape for VIP mode. |

## Summary

| ID | Severity | Area | Title |
|----|----------|------|-------|
| KB2-001 | High | Fetch / KIP-74 | Byte-capped partitions are returned with `high_watermark == fetch_offset` |
| KB2-002 | Medium | VIP forwarding | JoinGroup and SyncGroup are cut off at 30s, and forwards can loop |
| KB2-003 | Medium | DeleteStream | Metadata is deleted even when replica or S3 cleanup did not succeed |
| KB2-004 | Low | Leader epoch | A historical extent read can publish an older epoch |

---

## KB2-001 — Byte-capped partitions are returned with `high_watermark == fetch_offset`

**Severity:** High (a consumer treats an unread partition as caught up)

**Location:** `components/protocol-kafka/src/handlers/fetch.rs` — `execute_fetch_pass`

### Root cause

Once one partition has filled the response `max_bytes`, every later partition is answered without calling `fetch_partition`:

```rust
if total_bytes >= max_bytes && total_bytes > 0 {
    let mut pd = PartitionData::default()
        .with_partition_index(item.partition_index)
        .with_error_code(error_codes::NONE)
        .with_high_watermark(item.fetch_offset)
        .with_last_stable_offset(item.fetch_offset)
        .with_records(Some(Bytes::new()));
    if api_version >= 5 {
        pd = pd.with_log_start_offset(0);
    }
    // ...
}
```

`high_watermark` is the caller's fetch offset. `log_start_offset` is 0. The error code is `NONE`.

`test_kb003_kb005_kb006_fencing_readiness_kip74_and_idempotence_opt_out` builds this case: topic `kip74-topic` has two partitions, each with a ~400-byte record, and the Fetch uses `max_bytes = 50`. The test asserts partition 0 is non-empty and partition 1 is empty. It does not assert partition 1's high watermark.

### Impact

A consumer whose position on partition 1 is 0 receives `high_watermark = 0` and empty records. Clients that fetch only while `position < high_watermark` do not ask for partition 1 again. Metadata does not carry the high watermark, so nothing else corrects it. The partition looks fully consumed.

### Fix

For a partition skipped only because the response budget is exhausted, return the real `high_watermark` and `log_start_offset` from `query_primary_offset` and the trim cache, with empty records. Alternatively omit that partition from the response so the client sends it again. Extend the KIP-74 test to assert partition 1's high watermark is 1 (one record produced) while its record set is empty.

---

## KB2-002 — JoinGroup and SyncGroup are cut off at 30s, and forwards can loop

**Severity:** Medium (VIP mode drops in-flight group joins and can proxy a request back and forth)

**Locations:**

- `components/protocol-kafka/src/forward.rs` — `FORWARD_IO_TIMEOUT`, `maybe_forward_group_request`
- `components/protocol-kafka/src/dispatch.rs` — JoinGroup, SyncGroup, Heartbeat, LeaveGroup, OffsetCommit, OffsetFetch
- `components/broker-core/src/coordinator.rs` — `max_rebalance_timeout` clamp of 5s..300s

### Root cause

When `advertise_vip` is set and this pod is not the rendezvous owner, `maybe_forward_group_request` opens a new TCP connection and writes the original frame. `FORWARD_IO_TIMEOUT` is 30 seconds. The owner may block inside `JoinGroup` or `SyncGroup` until `rebalance_timeout_ms`, which the coordinator clamps to 300 seconds (`max_rebalance_timeout`).

The forwarder has no hop counter. `maybe_forward_group_request` decides ownership from the local live set. If pod A and pod B disagree, A forwards to B and B forwards the same frame back to A. Each hop is a new connection. The chain runs until the 30s I/O timeout.

`dispatch` records the forwarded call as Kafka error code 0 regardless of the error code inside the forwarded response.

`test_kb008_stateless_deployment_vip_mode_and_coordinator_forwarding` joins both members within a 40ms initial rebalance delay, so both the timeout and a membership disagreement stay outside the test.

### Impact

A JoinGroup that lands on a non-owner via the Service is aborted at 30s while the owner still has that member in `PreparingRebalance`. The client retries, often with a new member id (KIP-394), and the group gains a duplicate member until the session timeout. A short ownership disagreement multiplies connections until the forward timeout fires.

### Fix

Bound forwarding to one hop (a private request header, or refuse to forward a connection whose peer is another broker). Set the forward deadline to the request's `rebalance_timeout_ms` / `session_timeout_ms` for JoinGroup and SyncGroup. On a forward I/O failure, return `NOT_COORDINATOR` so the client refreshes FindCoordinator. Count the forwarded response's error code in the API metrics.

---

## KB2-003 — Metadata is deleted even when replica or S3 cleanup did not succeed

**Severity:** Medium (DeleteTopics can return success and leave RAM arenas or S3 objects behind)

**Locations:**

- `components/stream-manager/src/store.rs` — `handle_delete_stream`
- `components/extent-node/src/store/seal.rs` — `ExtentNodeStore::handle_delete_stream`

### Root cause

StreamManager collects flushed `s3_key`s and alive replica addresses, then sends `DeleteStream` to each replica. S3 keys are attached only to the first address (`idx == 0`). Every send is wrapped in `tokio::time::timeout(2s, ...)` and the result is discarded (`let _ = ...`). `describe_stream_extents` failure is also ignored (`if let Ok`), which leaves both address and key lists empty. `MetadataStore::delete_stream` then removes `stream`, `extent`, `stream_replica`, and `stream_sequence` and the RPC returns success.

On the ExtentNode, a failed `delete_object` is a warning. The in-memory stream is removed before the S3 deletes run, so a failed delete cannot be retried from that node.

### Impact

A slow replica, a describe error, or an S3 error still produces a successful `DeleteTopics`. The MySQL rows are gone, so no later reconciler can find the keys. The object remains in the bucket, and a replica that missed the RPC keeps the arena until restart.

### Fix

Treat a describe failure and any replica timeout or non-success as a failed `DeleteStream` and leave the metadata in place. Fan S3 keys out only after the chosen node reports every `delete_object` succeeded, or delete the objects from StreamManager with the same credentials. Retry or record the leftover keys before committing the metadata delete.

---

## KB2-004 — A historical extent read can publish an older epoch

**Severity:** Low (Metadata `leader_epoch` and the patched batch header can decrease)

**Locations:**

- `components/broker-core/src/storage.rs` — `PartitionLogManager::fetch_partition`
- `components/protocol-kafka/src/handlers/metadata.rs` — `cached_leader_epoch`

### Root cause

`fetch_partition` starts `observed_epoch` from the cache, then replaces it with the epoch of each extent it reads:

```rust
if ext_epoch > 0 {
    observed_epoch = ext_epoch;
}
```

A Fetch that returns from a sealed extent and stops at `max_bytes` never sees the active extent. The sealed extent's epoch is written back:

```rust
if observed_epoch > 0 {
    state.leader_epoch = observed_epoch;
}
```

`patch_record_batch_for_fetch` stamps that same value into `partitionLeaderEpoch`. Metadata v7+ advertises `cached_leader_epoch` for the partition. Append only raises the cached epoch (`max`). Fetch can lower it.

### Impact

A client that observed leader epoch 5 can next see epoch 1 on Metadata or inside a record batch after a catch-up read of an older extent. KIP-320 clients treat a decreasing epoch as a new leader epoch and can fence or refresh more often than the stream epoch actually changed.

### Fix

Keep `leader_epoch` monotonic in the cache (`max` with the extent epoch). When the fetch never touches the active primary, leave the cached epoch unchanged, or set it from the primary route's epoch. Assert in the cold-fetch test that the advertised epoch does not fall below the epoch returned by the previous tail fetch.

---

## Suggested order

1. KB2-001, and extend the existing KIP-74 test to assert the unread partition's high watermark.
2. KB2-002, before enabling `advertise_vip` with session timeouts above 30s.
3. KB2-003, so `DeleteTopics` success means the S3 keys and replica arenas are gone.
4. KB2-004, with the cold-fetch epoch assertion.
