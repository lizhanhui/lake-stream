# Review: Stateless Kafka Broker MVP

Commit reviewed:

- `9820b7d7bd06ee6f569935739db5495f9a465fa4` — feat: add stateless unified broker (lake-broker) and Kafka protocol MVP

Scope: `components/broker-core`, `components/protocol-kafka`, `src/bin/lake-broker.rs`, the quorum-read and `DeleteStream` hooks in `extent-node`, `stream-manager`, `client`, and `rpc`, plus `deploy/helm/lake-stream` broker templates and `tests/kafka_mvp_integration.rs`.

The crate split, the zero-copy `RecordBatch` v2 path, and the ordered Kafka TCP pipeline are a solid MVP skeleton. Fetch high watermark is not the quorum tail the commit describes. Group failover restores committed offsets and a generation counter. The three integration tests do not lock those behaviors in. Hold the Kafka-compatibility claim until the fetch watermark is fixed and covered by a regression test.

Reviewed by reading `9820b7d`. The suites cited in the commit message were not re-run.

## What holds up

- `parse_and_validate_record_batches` checks magic, `batchLength`, CRC32C over `bytes[21..end]`, compression `0..=4`, and `offset_span`. Unit tests round-trip none, gzip, snappy, lz4, and zstd.
- CreateTime fetch patching writes `baseOffset` and `partitionLeaderEpoch` outside the CRC. LogAppendTime sets attribute bit 3, rewrites `maxTimestamp`, and updates CRC32C without decompressing.
- The TCP server bounds each connection to 32 in-flight requests and writes responses through `FuturesOrdered`. `acks=0` omits the response frame. The KIP-511 ApiVersions v0 downgrade is unit-tested.
- Topic create deletes already-provisioned LakeStream streams when the MySQL insert fails. Broker migrations use `broker_schema_history` and `GET_LOCK('lake_broker_migrate', 30)`. `BrokerConfig`'s `Debug` impl redacts `mysql_password`.
- The classic group integration test shows `OffsetFetch` of offset 42 surviving a coordinator stop.

## Summary

| ID | Severity | Area | Title |
|----|----------|------|-------|
| KB-001 | High | Fetch / quorum read | Fetch can publish a high watermark that is not the quorum tail |
| KB-002 | High | Retention / Fetch | `retention.ms` is stored, and the hot Fetch path never applies log start |
| KB-003 | High | Group coordinator | Ownership can split, and member rows are written and never restored |
| KB-004 | Medium | Catalog / DeleteStream | Topic cache and stream deletion leave a window of stale or orphaned data |
| KB-005 | Medium | Observation | Logs, metrics, traces, and readiness do not show broker failure |
| KB-006 | Medium | Protocol / tests | Advertised API surface is wider than the tests and the idempotent-producer story |
| KB-007 | Low | Group / Fetch semantics | Leader epoch is the constant 1, and several group transitions are weaker than Kafka |
| KB-008 | Low | Helm | The chart publishes pod IPs behind one ClusterIP Service |

---

## KB-001 — Fetch can publish a high watermark that is not the quorum tail

**Severity:** High (a consumer can observe an un-quorumed suffix, or stop at an extent end)

**Locations:**

- `components/extent-node/src/store/read.rs` — `ExtentNodeStore::handle_read`
- `components/extent-node/src/stream.rs` — `Stream::quorum_committed_offset`
- `components/client/src/lib.rs` — `ClusterClient::read_single_extent_from_info` (10ms hedge)
- `components/broker-core/src/storage.rs` — `PartitionLogManager::fetch_partition`

### Root cause

`quorum_committed_offset` clamps an Active read only when `primary_replica_at` says this node is the current primary of an `RF >= 2` stream. Every other replica answers with `stream.max_offset()` and an unclamped slice:

```rust
let hwm = match self.primary_replica_at(stream_id, cur_epoch) {
    Some(replica) => stream.quorum_committed_offset(cur_epoch, replica.is_standalone()),
    None => stream.max_offset(),
};

let active_primary_quorum_end = if let Some((ext_epoch, _, false)) = extent_meta
    && let Some(replica) = self.primary_replica_at(stream_id, ext_epoch)
    && !replica.is_standalone()
{
    Some(stream.quorum_committed_offset(ext_epoch, false).0)
} else {
    None
};
```

`ClusterClient::new` sets `hedge_delay` to 10ms. `read_extent_bounded` starts the second live replica at that delay and returns the first non-empty success. A secondary that has already applied the forward, before the primary's ack queue reaches quorum, wins that race whenever the primary is slower than 10ms.

A second hole is on the cold path. When the contacted replica has no in-memory stream, `handle_read` sets `high_watermark` to the request `max_offset`. For a Sealed or Flushed extent that value is `extent.end_offset`. The S3 response then carries the extent end as if it were the stream tail.

`PartitionLogManager` treats every returned watermark as a stream high watermark and only lets the cache move up:

```rust
if observed_hwm > state.high_watermark {
    state.high_watermark = observed_hwm;
} else {
    observed_hwm = state.high_watermark;
}
```

`append_record_batches` also stores `next_offset` into the same field as soon as `append_entries` returns, and the fetch loop does `observed_hwm.max(cursor)` over whatever records the replica returned. One dirty or extent-local sample sticks for the life of the cache entry.

### Impact

On the default RF=2 configuration this commit tests, a Fetch can return bytes the primary has not quorum-acked. An epoch change that truncates that suffix leaves the consumer past the new tail. A catch-up read served by a node that has already evicted the stream can advertise that extent's end as `high_watermark`. The consumer treats itself as caught up and does not read the live tail. Later primary reads that report the real, lower quorum offset are overwritten by the cache.

### Fix

Serve Kafka Fetch from the current primary. Write `quorum_committed_offset` into every `ReadResp`, including the S3 path when the stream object is gone (query the primary, or return the extent end only as an extent bound). Replace the cached watermark when the primary reports a lower one. Add a test where the secondary already has the append and the primary ack queue has not reached quorum, and assert `fetch_partition` does not return those bytes.

---

## KB-002 — `retention.ms` is stored, and the hot Fetch path never applies log start

**Severity:** High (after any trim, consumers miss `OFFSET_OUT_OF_RANGE` and keep `log_start_offset = 0`)

**Locations:**

- `components/protocol-kafka/src/handlers/admin.rs` — `handle_create_topics`, `handle_describe_configs`
- `components/broker-core/src/catalog.rs` — `broker_topic.retention_ms`
- `components/broker-core/src/storage.rs` — `PartitionLogManager::fetch_partition`, `get_or_refresh_trim_offset`

### Root cause

`CreateTopics` accepts `retention.ms` (`>= -1`) and persists it. `DescribeConfigs` echoes it. No task reads `retention_ms` and advances a LakeStream `trim_offset`.

`fetch_partition` compares the cursor with `CachedPartitionState.trim_offset`, which starts at 0:

```rust
let mut log_start_offset = { cache.read().trim_offset };
if cursor < log_start_offset {
    // OFFSET_OUT_OF_RANGE
}
```

`get_or_refresh_trim_offset` runs for a negative fetch offset and from `resolve_hwm_and_trim` after an empty read above the cached watermark. A Fetch inside the cached range never calls it. The response `log_start_offset` is that stale field. `append_record_batches` returns the same cached trim on the Produce response (`log_start_offset`, v5+). `TRIM_REFRESH_TTL` (30s) only applies after something has already refreshed the field. `ListOffsets(-2)` does force a fresh trim, so EARLIEST and Fetch disagree.

### Impact

Kafka clients treat `retention.ms` as the topic retention window. With the default of 7 days, data is kept until some other LakeStream trim runs. Once `trim_offset` does move, Fetch still reports `log_start_offset = 0` and serves offsets below the log start, so `auto.offset.reset` does not run.

### Fix

Until a trimmer exists, reject `retention.ms` other than the documented sentinel, or mark the config as non-applied in `DescribeConfigs`. On every Fetch, refresh trim on the TTL and return `OFFSET_OUT_OF_RANGE` when `fetch_offset < trim`. Return that same trim as `log_start_offset` on Produce and Fetch.

---

## KB-003 — Ownership can split, and member rows are written and never restored

**Severity:** High (two coordinators, or a failover that drops the group)

**Locations:**

- `components/broker-core/src/cluster.rs` — heartbeat loop, `is_local_group_coordinator`
- `components/broker-core/src/coordinator.rs` — `ensure_group_loaded`, `persist_group_snapshot`, `ensure_coordinator`
- `components/broker-core/src/errors.rs` — `CoordinatorLoadInProgress` (defined, never constructed)

### Root cause

`ensure_group_loaded` selects `generation_id` and `protocol_type`, then inserts an `Empty` `GroupEntry`. `broker_group_member` is deleted and reinserted by `persist_group_snapshot` and is never selected. `DescribeGroups` falls through to MySQL for an unloaded group and returns `members: []` even when those rows exist.

Persist failures are logged and ignored:

```rust
if let Err(e) = persist_group_snapshot(&self.store, &snap).await {
    warn!("persist group '{}' after join failed: {e}", snap.group_id);
}
```

The in-memory generation still advances. A later owner loads the older MySQL generation. Clients that already observed the higher generation receive `ILLEGAL_GENERATION` or collide with the next `generation_id += 1`.

Membership itself can split. After a successful live-broker `SELECT`, a process whose `broker_id` is absent pushes itself back into the local set:

```rust
if !nodes.iter().any(|b| b.broker_id == bg_local.broker_id) {
    nodes.push(bg_local.clone());
}
```

That happens when the heartbeat `UPDATE` matched 0 rows (replaced incarnation, or the row aged out past `broker_ttl_ms`) while `SELECT` still succeeds. `is_local_group_coordinator` compares `broker_id` only. Two live processes with the same id both accept `JoinGroup` and `OffsetCommit`. Heartbeat `UPDATE` does not check `rows_affected`, so the fenced process keeps serving. `CoordinatorLoadInProgress` is never returned, so there is no load fence around hydration.

`ensure_coordinator` removes the in-memory group when rendezvous moves. Waiting `JoinGroup` / `SyncGroup` oneshots are dropped. `join_group` maps a closed receiver to `REBALANCE_IN_PROGRESS` (27) rather than `NOT_COORDINATOR` (16). The sweeper path does send `NOT_COORDINATOR` when it drops the group on its own tick.

### Impact

Killing a coordinator, which the integration test does, keeps offset 42 and moves the generation forward for a brand-new member. It does not keep assignments or static members. An existing member's next `Heartbeat` is `UNKNOWN_MEMBER_ID`. Two owners in an overlap window (stable `broker_id` restart, or a broker that can read MySQL and cannot refresh its heartbeat) both commit group state. The last `persist_group_snapshot` wins.

### Fix

Fence coordinator RPCs on `incarnation_id`. Leave this process out of the local live set when its row is expired or the stored incarnation differs. Check `rows_affected` on heartbeat and stop taking group traffic when the update matches nothing. Restore members under the persisted generation, and fail the Join/Sync/Leave response when the snapshot persist fails. Map a dropped waiter to `NOT_COORDINATOR` when ownership has moved.

---

## KB-004 — Topic cache and stream deletion leave a window of stale or orphaned data

**Severity:** Medium (delete/recreate mis-route, S3 and RAM leaks)

**Locations:**

- `components/broker-core/src/catalog.rs` — `CACHE_TTL`, `delete_topic_inner`, `cleanup_streams`
- `components/broker-core/src/routing.rs` — `BindingStore`
- `components/stream-manager/src/store.rs` — `handle_delete_stream`
- `components/stream-manager/src/metadata.rs` — `MetadataStore::delete_stream`

### Root cause

`TopicCatalog` caches a positive lookup for 2 seconds in that process only. `delete_topic_inner` commits the MySQL delete, evicts the local cache, then best-effort calls `ClusterClient::delete_stream`. Other brokers keep the old `TopicInfo` and its stream ids until the TTL. Negative lookups are not cached, so a create on another broker becomes visible on the next miss. A delete followed by a same-name recreate does not: the second broker still holds the previous stream ids.

`DeleteStream` looks up the latest extent and `seal_extent_node_pooled`s each live replica with a 200ms timeout, ignoring errors. `MetadataStore::delete_stream` then deletes `stream_replica`, `extent`, `stream_sequence`, and `stream`. It does not delete S3 objects or evict ExtentNode memory. The plan text for this commit says deletion schedules S3 object deletion and replica eviction.

`create_topic` inserts the default `broker_binding` inside the topic transaction. `BindingStore::reload` runs once from `BrokerContext::start`. Later creates and deletes do not reload it. `match_destinations` has no caller on the Kafka produce or fetch path. Kafka routing is the catalog's partition map.

### Impact

The integration test deletes and recreates `orders.created` through one admin client. A second broker still produces to the deleted streams for up to 2 seconds, then loads the new topic id. Records from that window are on streams whose metadata is already gone. Deleted topics leave S3 objects and in-memory arenas behind. The binding table does not steer Kafka traffic.

### Fix

Publish a catalog generation (or `updated_at`) and drop a local entry when it changes. Delete S3 keys and evict replica memory before `DeleteStream` returns success, and reconcile rows whose metadata commit already happened. Reload `BindingStore` on topic create and delete, or stop writing bindings until a protocol reads them.

---

## KB-005 — Logs, metrics, traces, and readiness do not show broker failure

**Severity:** Medium (a stuck produce, a rebalance loop, or a down StreamManager stays Ready and looks idle)

**Locations:**

- `components/broker-core/src/metrics.rs` — `BrokerMetrics`, `spawn_health_server`
- `components/protocol-kafka/src/server.rs` — `serve_connection`
- `components/protocol-kafka/src/dispatch.rs` — unhandled `api_key` warning
- `components/broker-core/src/coordinator.rs` — persist `warn`s
- `src/bin/lake-broker.rs` — `telemetry::init_telemetry`
- `deploy/helm/lake-stream/templates/broker-deployment.yaml` — `/readyz`, `/healthz`

### What exists

| Signal | Present |
|--------|---------|
| Counters | `active_connections`, `kafka_requests_total`, `kafka_request_errors_total`, produce request/batch/byte totals, fetch request/byte totals, `fetch_long_poll_wakeups_total`, extent-cache hit/miss |
| Logs | register/deregister, topic create/delete, heartbeat and topology warnings, persist warnings, accept errors, unhandled api key, socket errors at debug |
| Traces | `lake-broker` initializes OTLP. `fastrace` spans remain on ExtentNode and StreamManager |
| Probes | `GET /healthz` returns `ok`. `GET /readyz` runs `SELECT 1`. `GET /metrics` renders the counters as Prometheus text |
| Shutdown | SIGINT/SIGTERM calls `BrokerContext::stop`, which stops the sweeper and sets `broker_node.state = Dead` |

### Gaps

`kafka_request_errors_total` increments only when `dispatch_request` returns `anyhow::Error`. Per-partition Kafka codes (`OFFSET_OUT_OF_RANGE`, `NOT_COORDINATOR`, `CORRUPT_MESSAGE`, `UNKNOWN_TOPIC_OR_PARTITION`) are invisible. There is no latency histogram and no `api_key` / error label.

Produce, Fetch, Join, Sync, Leave, generation changes, session expiry, and `NotCoordinator` are not logged. A corrupt batch is returned to the client and does not show up in the broker log.

`protocol-kafka` and `broker-core` handlers have no `fastrace` span, so the configured OTLP endpoint does not see the Kafka request that triggered an ExtentNode read.

`/healthz` is a constant 200. `/readyz` stays 200 when StreamManager is unreachable and when this process's incarnation is no longer the `broker_node` row. The HTTP server reads one 2KiB buffer and closes. That is enough for a kube probe. It is not a request log.

`serve_connection` leaves the loop as soon as the shutdown watch flips. In-flight `FuturesOrdered` work is dropped. Connection tasks are spawned and not joined, so `KafkaServer::stop` returns while appends are still running, and process exit aborts them.

### Fix

Record `api_key`, version, and the Kafka error code with a latency histogram. Log coordinator transitions and data-plane errors with `broker_id`, group, topic, and partition. Span `append_record_batches` and `fetch_partition`. Fail `/readyz` when the registry row is stale or StreamManager ping fails. On shutdown, stop accept, finish in-flight responses, then deregister.

---

## KB-006 — Advertised API surface is wider than the tests and the idempotent-producer story

**Severity:** Medium (stock Java producers fail; the consistency claims have no regression test)

**Locations:**

- `components/protocol-kafka/src/dispatch.rs` — `SUPPORTED_APIS`
- `components/protocol-kafka/src/handlers/fetch.rs` — `session_id = 0` for Fetch v7+
- `tests/kafka_mvp_integration.rs`
- `components/broker-core/src/*` unit tests
- `components/protocol-kafka/src/{codec,dispatch}.rs` unit tests

### Root cause

`ApiVersions` advertises Produce v3..v11, Fetch v4..v16, ListOffsets v1..v9, OffsetCommit v2..v9, JoinGroup v0..v9, and the other classic admin and group keys. `InitProducerId` is omitted on purpose. The commit message says clients then negotiate non-idempotent produce. Java clients since Kafka 3.0 default `enable.idempotence=true` and fail producer startup when `InitProducerId` is absent from ApiVersions. They do not downgrade. The confluent-kafka integration test sets `enable.idempotence=false`, which matches librdkafka's default and hides this.

Fetch v7+ can carry a fetch session. The handler always returns `session_id=0`, which is the spec's "session not created, send a full fetch" signal. That fallback is untested. Advertising v16 also advertises topic-id fetches, forgotten-topic lists, and leader-epoch fields the handler fills with constants (see KB-007).

Committed tests:

| Test | What it asserts |
|------|-----------------|
| `test_confluent_kafka_e2e_admin_produce_consume_all_codecs` | Admin create/delete/recreate, five codecs, assign+seek consume, `extent_cache_hits_total >= 3` |
| `test_kafka_wire_long_poll_list_offsets_and_log_append_time` | ApiVersions, compact policy rejected, long-poll wakeup, ListOffsets EARLIEST/LATEST/timestamp, LogAppendTime attribute bit, Fetch past HWM, `acks=0`, DeleteTopics |
| `test_kafka_classic_consumer_groups_rebalance_and_broker_failover` | FindCoordinator, KIP-394 member id, two-member join/sync, heartbeat, offset 42 across coordinator stop, generation moves forward for a new member |

There is no assertion for an uncommitted suffix, a `trim_offset > 0`, a flushed extent, a multi-partition `max_bytes` cap, session timeout, static membership, or `NOT_COORDINATOR`. The commit message lists S3 cold-read and KIP-74 fairness among what `kafka_mvp_integration.rs` verified. Those scenarios are not in the file.

Unit tests added with the crates: record-batch CRC and codecs, canonical round-trip, topic-name grammar, `+`/`#` filters, rendezvous balance over 300 keys, one group protocol vote, cached extent lookup, password redaction, frame size limit, ApiVersions v0 downgrade, and "header version functions do not panic" across the advertised range. Group timeouts, cache rollover, and per-version request/response bytes are untested. `components/extent-node` has no test for `quorum_committed_offset`.

The LogAppendTime integration check asserts `timestamp_type == LogAppend` and that `ListOffsets` at the server timestamp returns offset 0. It does not assert each record's timestamp. `kafka-protocol` 0.18 sets `Record.timestamp` to `baseTimestamp + timestampDelta` and ignores `maxTimestamp` even when the attribute bit says LogAppendTime. Java and librdkafka follow the spec and use `maxTimestamp` in that case. The patch of `maxTimestamp` plus the attribute bit is what those clients read. A regression that updates the bit and writes the wrong `maxTimestamp` can still pass `timestamp_type` alone.

### Fix

Document `enable.idempotence=false` as a requirement and test a client that has the default on, or implement `InitProducerId` with a real producer epoch and reject reused sequences. Cap advertised Fetch at the last version whose fields are implemented and tested. Add the quorum-isolation and cold-read tests before calling the MVP compatible. Assert the numeric LogAppendTime `maxTimestamp` on the raw batch.

---

## KB-007 — Leader epoch is the constant 1, and several group transitions are weaker than Kafka

**Severity:** Low (KIP-320 fencing is inert; a few group edges surprise strict clients)

**Locations:**

- `components/protocol-kafka/src/handlers/fetch.rs` — `fetch_partition(..., leader_epoch = 1, ...)`
- `components/protocol-kafka/src/handlers/metadata.rs` — `with_leader_epoch(1)`
- `components/protocol-kafka/src/handlers/list_offsets.rs` — `leader_epoch` 1 when `offset >= 0`
- `components/broker-core/src/coordinator.rs` — `offset_commit`, static member replace, `join_group` closed-receiver path
- `components/protocol-kafka/src/server.rs` — shutdown branch in `serve_connection`

### Root cause

Metadata, Fetch, and ListOffsets stamp leader epoch `1` for every partition. The value does not track the LakeStream extent epoch. `OffsetForLeaderEpoch` is not advertised, so clients that require it will not fence on truncation. Combined with KB-001, a high watermark that should fall stays at the cached value and the epoch never changes, so the client has no second signal.

`offset_commit` checks member id and generation when `generation_id >= 0`. It does not require `GroupState::Stable`. A commit during `PreparingRebalance` or `CompletingRebalance` is persisted.

A `JoinGroup` with `group_instance_id` removes the previous member id when the new id differs, then calls `enter_preparing_rebalance` whenever the group is not already preparing. KIP-345 static rejoin inside the session timeout is specified to keep the generation. This path always rebalances.

`acks=1` and `acks=-1` both call `append_entries`, which waits for the stream's write quorum. `acks=1` is therefore as durable as `acks=all`, at the quorum latency. That is safe. It is a different latency contract than Kafka's leader-local `acks=1`.

### Fix

Surface the extent epoch as `leader_epoch` once it is stable across soft-affinity moves, or stop advertising leader epoch until then. Reject `OffsetCommit` outside `Stable` unless `generation_id < 0`. On static rejoin of a live member, return the current generation and assignment. If `acks=1` is meant to match Kafka, return after the primary local append and keep the quorum wait on `acks=-1` only.

---

## KB-008 — The chart publishes pod IPs behind one ClusterIP Service

**Severity:** Low (in-cluster bootstrap works; clients that follow Metadata off the pod network do not)

**Locations:**

- `deploy/helm/lake-stream/templates/broker-deployment.yaml`
- `deploy/helm/lake-stream/templates/configmap-broker.yaml`
- `deploy/helm/lake-stream/values.yaml` — `broker.enabled: false`, `replicas: 2`

### Root cause

The broker is a `Deployment`. `broker_id` is omitted, so each process auto-allocates a new id (`broker_id = 0`). The entrypoint sets `advertise_host = ${POD_IP}`. The Service is one ClusterIP selecting every replica. There is no headless Service and no per-pod DNS name. Default affinity is empty, so both replicas can land on one node. Readiness is `/readyz` (KB-005). `broker.enabled` defaults to false, so this is opt-in.

### Impact

A client that bootstraps through the Service gets a Metadata response whose broker list is pod IPs and ephemeral broker ids. Pod IPs are unreachable from outside the pod network and change on every restart. The next connection follows an address and a broker id that will not come back. Soft-affinity leadership moves on every restart because the id is new.

### Fix

Run brokers as a StatefulSet behind a headless Service. Advertise the pod DNS name. Pin `broker_id` to the ordinal. Keep auto-allocation for tests.

---

## Suggested order

1. KB-001, with a regression that a secondary-only response cannot satisfy Fetch before quorum.
2. KB-002, so `log_start_offset` and `OFFSET_OUT_OF_RANGE` match `trim_offset` even before a retention task exists.
3. KB-003, incarnation fencing and failing the group RPC when persist fails.
4. KB-005, request error codes, latency, and a readiness check that includes StreamManager.
5. KB-006, either a hard idempotence opt-out test or `InitProducerId`.
6. KB-004, KB-007, KB-008 as follow-ups before any multi-broker production enablement.
