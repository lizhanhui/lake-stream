# Memory Storage Class: Retention Window and Kafka Offset Semantics

## Overview

`StorageClass::Memory` is a bounded log. **Dropping overflow is expected. Advertising the dropped prefix as readable is not.** StreamManager (SM) now advances the existing `stream.trim_offset` as the Memory window moves. An ExtentNode (EN) can report that a read is older than its local window, but the broker must distinguish that observation from a committed retention decision before telling Kafka to reset a consumer.

This refinement changes neither the configured cache size nor the eviction policy. It introduces no new storage class, background sweep, SQL schema, Raft command or wire error code. It does not add producer backpressure, pin data for slow consumers, or turn replication into an archive.

Related designs: [adaptive extent capacity](adaptive-capacity.md), [epoch transitions](explicit-epoch-state-machine.md), [timestamp lookup](stream-timestamp.md), [Kafka integration](unified-broker-kafka.md) and [stream recovery](stream-force-seal-repair.md).

## Motivation and reproduction

In a 300-second RF=2, single-partition run, the consumer delivered 184,740 records in an initial burst and then repeatedly requested offset 184,740, the start of extent 5. The reported 616 records/s was the burst divided by the entire run. The broker logged `extent 5 not found` and returned `UNKNOWN_SERVER_ERROR` (−1). Refreshing the broker cache did not fix the read: SM still resolved the offset to a historical extent row, although neither replica could reload its contents.

The harness used four slots and a maximum extent capacity of 64 MiB. At 400 MiB/s per partition, a full-sized extent represents about 160 ms of input. Three full predecessors plus the partially filled active extent hold roughly 480–640 ms of input at that rate. This is a sizing estimate, not a time guarantee: adaptive growth, batch framing, compression and partition skew affect the actual window.

A controlled RF=2 probe wrote 121 uncompressed 512 KiB values into nine 8 MiB extents. Extents 1–8 held 15 records each; extent 9 was active. The reader cleared its broker cache before each lookup. Changing only the number of slots moved the failure boundary by exactly one extent:

| Slots | Retained extents | Last expired offset | First readable offset | Advertised minimum before fix |
|---:|---|---:|---:|---:|
| 4 | 6–9 | 74 | 75 | 0 |
| 5 | 5–9 | 59 | 60 | 0 |

Returning a different error code alone would not suffice. A consumer configured to reset to `earliest` would seek back to an unreadable offset. Conversely, treating every missing extent as expired could cause a consumer to skip retained records during failover.

## 1. Retention contract

| Term | Meaning |
|---|---|
| `cache_extents` (`N`) | Maximum retained extents per stream, **including** the active extent when present. The public policy value `0` requests the SM default at creation. |
| `trim_offset` (`L`) | Monotonic, inclusive lower bound for the stream. A smaller logical offset is no longer retained. |
| High watermark (`H`) | Exclusive quorum-committed tail. Moving `L` does not advance `H`. |
| Local window | Extents present in one EN snapshot. Replica lag, placement and publication timing can make this differ from the committed window. |

For a Memory stream with a positive resolved `N`, order that stream's extent rows by descending `extent_id` after applying the current mutation. If at least `N` rows exist, the candidate is the `start_offset` of row `N` (one-based). Persist `max(previous_trim_offset, candidate)`. Otherwise preserve the previous floor. Both backends skip the calculation for a stored zero limit and for non-Memory streams.

- **Count rows, not ID differences.** An epoch change can leave gaps in extent IDs. With IDs `1, 2, 4` and two slots, keep `2, 4`; do not look for ID `3`.
- **Use logical start offsets.** Extents can differ in size and entries can cover multiple offsets. Byte capacity, record count and extent ID are not interchangeable.
- **A one-slot window is valid.** On publication of a successor starting at 15, offsets below 15 expire. If no records have committed in the successor yet, `L == H` describes an empty retained log.
- **Trimming is not deletion.** Historical rows may outlive their payloads. Metadata GC remains responsible for reclaiming rows; clients must respect the floor even when GC is disabled.
- **Durable classes are different.** For `S3` and `JournalS3`, eviction from RAM does not establish that an object is unavailable. Keep the existing cold-read and retention-GC rules.

## 2. Publishing the window

```mermaid
sequenceDiagram
    participant EN as ExtentNode
    participant SM as StreamManager
    participant DB as MySQL or Raft state machine
    participant B as Kafka broker
    EN->>EN: Roll over and evict excess Memory extents
    EN->>SM: Report quorum seal and optional successor
    SM->>DB: Check epoch and apply extent changes
    DB->>DB: Find oldest retained row and advance trim_offset
    DB-->>SM: Commit extent changes and floor together
    B->>SM: Seek or refresh earliest offset
    SM-->>B: Resolve within the retained window or reject expired offset
```

The diagram shows the steady state. Local eviction and SM publication are **not** a distributed atomic operation. A read can arrive between the first two steps. Only the extent metadata and `trim_offset` change atomically with one another.

### Metadata mutation points

| Operation | When to calculate the floor |
|---|---|
| Autonomous `record_extent_sealed` | After recording the quorum-sealed extent and inserting its optional successor. A zero successor ID does not consume a slot. |
| Epoch advance | After reconciling predecessors, sealing the previous epoch and allocating the successor. Use the updated floor in the new epoch's bootstrap metadata. |
| `seal_epoch_only` | After reconciliation and sealing, without inventing a successor. |
| `reconcile_extents` | After merging the current epoch's reported extents. This also covers reconciliation after a leadership change. |

The existing epoch check rejects superseded notifications before they can advance the window. Repeated or late updates cannot lower a published floor. The calculation uses the resulting metadata, not the reporting replica's local minimum. In particular, a new replica holding only the current extent cannot by itself expire all historical data.

### MySQL

[`advance_memory_trim_tx`](../../components/stream-manager/src/metadata/mysql/extent_lifecycle.rs) reuses the locked stream row for the class, slot count and previous floor. The transaction reads one `start_offset` using `ORDER BY extent_id DESC LIMIT 1 OFFSET N-1` for that stream, then updates `stream` only if the candidate is larger. The lookup runs after the transaction's own extent writes. On failure the transaction rolls back both changes.

The same helper is used in [epoch allocation](../../components/stream-manager/src/metadata/mysql/epoch_seal.rs) and [startup reconciliation](../../components/stream-manager/src/metadata/mysql/progress_flush_and_gc.rs). No extra window query runs on durable streams or on every append.

### OpenRaft + RocksDB

[`ApplyCtx::advance_memory_trim`](../../components/stream-manager/src/metadata/raft/apply.rs) computes the same result within one committed command. RocksDB iterators cannot see pending `WriteBatch` changes, so `ApplyCtx` records Memory extent starts and deletions for that command. It merges those changes with a reverse scan of the stream's extent keys, ignoring keys already replaced or deleted. The scan stops after collecting `N` unchanged rows or reaching the preceding stream.

This avoids scanning all historical extents on every autonomous rollover. The ordered merge includes a newly allocated successor immediately and never counts an overwritten row twice. The stream record and extent changes are written in the same batch.

## 3. Fetch, rollover races and consumer recovery

```mermaid
flowchart TD
    F[Fetch partition] --> C{Below known trim?}
    C -->|Yes| O[OFFSET_OUT_OF_RANGE with bounds]
    C -->|No| R[Read cached extent or resolve via Seek]
    R -->|Records or valid tail| S[Return available records or empty tail]
    R -->|Local window miss| Q[Invalidate stale extent and re-seek]
    Q -->|Resolved| R
    Q -->|Invalid offset| B[Refresh trim and primary high watermark]
    B -->|Expired or beyond tail| O
    B -->|At tail| S
    B -->|Inside window, metadata incomplete| D{Retry budget left?}
    D -->|Yes| Q
    D -->|No| T[REQUEST_TIMED_OUT]
```

1. **ExtentNode:** [the read handler](../../components/extent-node/src/store/read.rs) consults one `StreamView`. For a missing Memory extent with no explicit S3 key, both the requested ID and the requested offset must precede the oldest resident extent's ID and start offset. Only then does the node return the existing `InvalidOffset` code for this case. An empty snapshot, a hole in the middle, or an unrelated I/O failure is not proof of expiry.
2. **Client and broker:** [replica selection](../../components/client/src/cluster/read.rs) can still find a readable replica. On a cached read failure the [partition log manager](../../components/broker-core/src/storage.rs) invalidates the stale extent. If a freshly resolved non-object read also returns `InvalidOffset`, the broker retries `Seek` using the shared rollover delays of 1, 2, 4, 8, 16, 32 and 64 ms. These are sleep intervals, not a bound on total RPC time. Exhausting this path returns `FetchMetadataTimeout`, not a speculative reset.
3. **Authoritative range check:** When `Seek` rejects the initial cursor, refresh `L` and query the primary for `H`. A gap inside `[L, H)` is retryable. `H` itself is a valid empty fetch. A request below `L` or above `H` is out of range. When a later hop encounters an invalid seek after accumulating records, the broker can return the prefix already read.
4. **Kafka response:** [Fetch](../../components/protocol-kafka/src/handlers/fetch.rs) returns `OFFSET_OUT_OF_RANGE` (1) with the known high watermark, last stable offset and, for Fetch v5+, log start offset when the broker has a range error with bounds. Other errors do not invent bounds. Unresolved metadata gaps map to `REQUEST_TIMED_OUT` (7) via the [error mapping](../../components/protocol-kafka/src/error_codes.rs).
5. **Reset:** `ListOffsets(EARLIEST)` forces a trim refresh. `LATEST` remains the quorum high watermark. Normal Fetch uses the existing five-second trim cache and may briefly report an older floor; foreground and background refreshes take the maximum with the cached value. A consumer can reset to the retained start or tail according to its own policy. The broker does not silently move the requested cursor. If the window advances again during reset, the caller may need another lookup.

## 4. Operational boundaries

- The window is a stream policy, not a guarantee of replica availability. A dead node, in-window hole or network partition is not a retention decision. Use the normal recovery path for those failures.
- Existing streams acquire the refined floor on the next applicable mutation or reconciliation. There is no eager scan of all historical rows at upgrade. Disabling or increasing a retention limit cannot recover already dropped bytes.
- A larger cache buys time for a burst of lag. It cannot make a permanently slower reader catch up. Estimate required headroom per partition and account for replication when budgeting RAM. Use durable storage when readers need replay beyond that window.
- **Storage correctness and measurement validity are distinct.** Expiring an old offset is correct even if it invalidates a lossless throughput measurement. A live benchmark must distinguish sustained delivery from a stall and from a successful reset that skips records. See [profiling validation](../testing/profiling-kafka-throughput.md). No benchmark setting controls the SM floor.

## 5. Verification and test plan

| Scenario | Expected result | Coverage |
|---|---|---|
| RF=2, two brokers, one cache slot | Warm the reader at 0, roll over with sixteen 512 KiB values, then verify Fetch at 0 returns `(code=1, low=15, high=16)`. `EARLIEST` returns 15 and Fetch at 15 delivers data. | [`memory_rollover_exposes_retained_start_to_fetch_and_list_offsets`](../../tests/kafka/storage_and_transport.rs) |
| Duplicate seals and epoch changes | With two slots, advance the floor to 10, then 25 across an epoch change. Reject the stale epoch, preserve the floor, and keep durable classes at 0 for the same rollovers. | [`memory_window_counts_real_extents_and_fences_old_epochs`](../../components/stream-manager/tests/raft_metadata_conformance.rs) |
| In-window rollover gap | Retry a stale predecessor or missing successor within the shared budget; return a timeout rather than instructing a reset for an unresolved retained offset. | [`fetch_rollover_reseeks_until_successor_or_bounded_error`](../../tests/kafka/storage_and_transport.rs) |
| Time-based GC | Preserve independent contiguous-prefix trimming of expired metadata. | [`metadata_retention_gc_contiguous_trim_memory_sealed_and_seek`](../../tests/stream_management.rs) |

Run the Raft suite standalone. The Kafka and stream-management tests clean their configured MySQL database; use a disposable test database, never a shared deployment.

```bash
cargo test --locked -p stream-manager --test raft_metadata_conformance
cargo test --locked --test kafka memory_rollover_exposes_retained_start_to_fetch_and_list_offsets
cargo test --locked --test kafka fetch_rollover_reseeks_until_successor_or_bounded_error
cargo test --locked --test stream_management metadata_retention_gc_contiguous_trim_memory_sealed_and_seek
```

For a live stress check, deliberately lag a consumer on a dedicated RF=2 Memory topic. Record the requested offset, refreshed earliest offset, high watermark and broker error code across several rollovers. Verify that confirmed expiry yields code 1, that a consumer can resume from the retained range, and that the same expired cursor does not loop on code −1. Repeat with a reader that stays inside the window as a control.
