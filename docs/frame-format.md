# Frame Format & Opcodes

#### Frame Format (Protocol v3 — Length-Field + FlatBuffers)

All wire frames use a **length-field framing envelope** separating evolvable FlatBuffers metadata from zero-copy binary bulk payloads:

```
+-----------------------+-----------------------+-------------------------------+-------------------------+
| frame_length : u32 BE | metadata_len : u32 BE | flatbuffer_metadata : [u8; M] | bulk_payload : [u8; P]  |
+-----------------------+-----------------------+-------------------------------+-------------------------+
```

| Field | Size | Description |
|-------|------|-------------|
| `frame_length` | 4B (u32 BE) | Total byte length following this field: `4 + metadata_len + bulk_payload.len()` (`4 <= frame_length <= 64 MiB` / `MAX_FRAME_BODY_LEN`) |
| `metadata_len` | 4B (u32 BE) | Byte length `M` of the FlatBuffer-encoded `FrameMetadata` table (`1 <= M <= frame_length - 4`) |
| `flatbuffer_metadata` | `M` bytes | FlatBuffers root table `lake_stream.rpc.FrameMetadata` defined in `components/rpc/flatbuffers/protocol.fbs` (file identifier `"LSTR"`, verified via `flatbuffers::root`) |
| `bulk_payload` | `P = frame_length - 4 - M` bytes | Raw zero-copy user message data **exclusively** (`Append`, `AppendBatch`, `Forward`, `ForwardBatch`, `ReadResp`). Always omitted (`P = 0`) for control-plane, lifecycle, management, and error frames. |

**Byte Order**: Framing length prefixes (`frame_length`, `metadata_len`) and record length prefixes in `bulk_payload` use **big-endian (network) byte order**; FlatBuffers internal fields follow the FlatBuffers wire specification (little-endian, verified by the generated reader).

**Schema Evolution**: `FrameMetadata` contains `version: ubyte` (currently `3`), `flags: ubyte`, `message: Message` (a FlatBuffers `union` of all request, response, error, and fire-and-forget tables), and optional `error_message: string` (set on `*Error` responses, 0 bytes on wire when absent). All control-plane, lifecycle, management, and error metadata live in FlatBuffers tables (`NodeMetrics`, `ReplicaDetail`, `ExtentInfo`, `ExtentSummary`) so new optional fields can be appended cleanly without breaking existing decoders.

**Zero-Copy Bulk Payload**: Only user message bytes (`Append`, `AppendBatch`, `Forward`, `ForwardBatch`, `ReadResp`) are placed in `bulk_payload` outside the FlatBuffer so neither the encoder nor the decoder copies user payloads through `FlatBufferBuilder`. On decode, `bulk_payload` is sliced directly out of the socket `BytesMut` into `bytes::Bytes`.

**Rust Representation**: The `Frame` type uses a `FixedHeader` + `VariableHeader` enum + `Option<Bytes>` user-data payload + `Option<String>` `error_message` API in Rust, encoded/decoded via `components/rpc/flatbuffers/protocol.fbs` (compiled at build time by `flatc` in `components/rpc/build.rs`).

> Note: All `*Error` responses carry their human-readable error description in `FrameMetadata.error_message` with no `bulk_payload`.

> Note: The per-opcode field tables below document the logical fields carried by each `Message` variant in `components/rpc/flatbuffers/protocol.fbs` and its corresponding `bulk_payload` (if any).

#### Opcodes

Grouped by category with gaps for future growth.

#### Flag Convention

All request-response opcodes use a uniform flag convention:

| Flag | Meaning |
|------|---------|
| 0x00 | Request |
| 0x01 (FLAG_RESPONSE) | Success response |
| 0x80 (FLAG_RESPONSE_ERROR) | Error response |

Lower flag bits (0x02, 0x04) are available for per-opcode request-side semantics:
- APPEND: 0x02 = FLAG_SYSTEM_TICK (synthetic capacity-scaling tick)
- DESCRIBE_STREAM: 0x02 = FLAG_DESCRIBE_STREAM_BY_NAME (name-based lookup)
- FORWARD: uses `0x00` (Forward/ForwardBatch), `0x01` (ForwardInitExtent), `0x02` (ForwardChecksum) without response, and request-response `0x03` (`ForwardFlushed`) / `0x04` (`ForwardFlushedAck`)
- UPDATE_EXTENT: request-response lifecycle RPCs using `0x00` (`UpdateExtentImmutable`), `0x02` (`UpdateExtentFlushed`), and `0x04` (`UpdateExtentProgress` / `UpdateExtentProgressBatch`), answered with `0x01` (`UpdateExtentAck`) or `0x80` (`UpdateExtentError`)

**Data path (0x01-0x0F) -- Client <-> Extent Node**

##### 0x01 CREATE_STREAM (Client <-> Stream Manager)

Create a new stream. `replication_factor` must be >= 1; the server rejects `replication_factor = 0`. If `min/max_extent_capacity = 0`, defaults apply (8 MiB / 256 MiB). If `cache_extents = 0`, Stream Manager uses 4. If `extent_growth_factor = 0`, default 2 is used.

**Request (flag=0x00): Client -> SM**

```
Fixed Header (8B)
Variable Header:
  [request_id            : u32]
  [name_len              : u16]
  [stream_name           : bytes]  -- human-readable stream name
  [replication_factor    : u8]
  [min_extent_capacity   : u32]    -- minimum arena size in bytes (0 = default 8 MiB)
  [max_extent_capacity   : u32]    -- maximum arena size in bytes (0 = default 256 MiB)
  [cache_extents         : u16]    -- max extents to retain in memory (0 = default 4)
  [extent_growth_factor  : u8]    -- adaptive growth multiplier (0 = default 2)
  [storage_class       : u8]    -- 0 = Memory, 1 = S3 (default), 2 = JournalS3
No Payload.
```

**Response (flag=0x01): SM -> Client**

Returns the newly created stream ID, initial extent ID, and the Primary Extent Node address.

```
Fixed Header (8B)
Variable Header:
  [request_id   : u32]
  [stream_id    : u32]
  [extent_id    : u32]
  [epoch        : u32]    -- initial stream epoch (always 1 for new streams; 0 is reserved for unversioned appends)
  [addr_len     : u16]
  [primary_addr : bytes]  -- address of the initial extent's Primary node
No Payload.
```

**Error (flag=0x80): SM -> Client**

```
Fixed Header (8B)
Variable Header:
  [request_id  : u32]
  [error_code  : u16]
Payload:
  [payload_len : u32]
  [payload     : bytes]  -- human-readable error message
```

##### 0x03 APPEND (Client <-> Primary)

Append a message to a data stream. The client targets a stream by `(stream_id, epoch)` — the epoch identifies the replica set. The Primary routes the append to the current active extent; the client does not choose which extent to write to. If the epoch is stale (the replica set was reassigned via an epoch bump), the server returns `EpochStale`. Client-only operation; replication uses the dedicated Forward opcode (0x05).

**Request (flag=0x00): Client -> Primary**

```
FlatBuffers Message::Append (flags=0x00):
  request_id   : uint32    -- correlates request/response
  stream_id    : uint32    -- target stream
  epoch        : uint32    -- target epoch (0 = accept any epoch)
  offset_span  : uint32    -- 1-based logical offset span (>= 1; default 1)
  timestamp_ms : uint64    -- client CreateTime (preserved verbatim on CreateTime streams; ignored on LogAppendTime streams)
Bulk Payload:
  raw entry payload bytes (application data or opaque Kafka RecordBatch)
```

**Ack (flag=0x01): Primary -> Client**

Confirms a successful append after quorum ACK is achieved. The response includes the epoch and extent_id the entry landed on for diagnostics — the client can verify the epoch matches and log which extent was used.

```
FlatBuffers Message::AppendAck (flags=0x01):
  request_id   : uint32    -- correlates with original APPEND request
  stream_id    : uint32    -- stream that was appended to
  epoch        : uint32    -- epoch at append time (diagnostics)
  extent_id    : uint32    -- extent that was appended to (diagnostics)
  offset       : uint64    -- assigned base logical offset
  offset_span  : uint32    -- logical offset span of the entry (>= 1)
  timestamp_ms : uint64    -- stored timestamp (LogAppendTime or CreateTime, Unix ms)
No Bulk Payload.
```

**Batch Request (`AppendBatch`, flag=0x00): Client -> Primary**

Contiguous batch append carrying `entry_count` universally framed 16-byte-header entries (`[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]...`) in the bulk payload section (used by `StreamClient::append_batch()`, `append_entries()`, and zero-linger auto-coalescing).

```
FlatBuffers Message::AppendBatch:
  request_id   : uint32    -- correlates request/response
  stream_id    : uint32    -- target stream
  epoch        : uint32    -- target epoch (0 = accept any epoch)
  entry_count  : uint32    -- number of 16-byte-header entries in bulk payload
Bulk Payload:
  [len_0: u32 BE][ts_0: u64 BE][span_0: u32 BE][payload_0]...
```

**Batch Ack (`AppendBatchAck`, flag=0x01): Primary -> Client**

```
FlatBuffers Message::AppendBatchAck:
  request_id   : uint32    -- correlates with AppendBatch request
  stream_id    : uint32    -- stream that was appended to
  epoch        : uint32    -- epoch at append time
  extent_id    : uint32    -- extent that was appended to
  base_offset  : uint64    -- assigned base logical offset of first entry in batch
  entry_count  : uint32    -- number of committed entries
  offset_span    : uint32    -- sum of offset_span across all entries in the batch
  timestamp_ms   : uint64    -- max stored timestamp (Unix ms) across the batch
  timestamp_type : TimestampType -- stream timestamp policy (LogAppendTime=0, CreateTime=1)
No Bulk Payload.
```

**Error (flag=0x80): Primary -> Client**

```
Fixed Header (8B)
Variable Header:
  [request_id   : u32]
  [stream_id    : u32]
  [epoch        : u32]
  [extent_id    : u32]
  [error_code   : u16]
Payload:
  [payload_len  : u32]
  [payload      : bytes]  -- human-readable error message
```

##### 0x05 FORWARD (Primary -> Secondary / Stream Manager -> Replica)

Dedicated opcode for replication and eviction notifications. Uses FlatBuffers message variants and flags to distinguish six variants (`Forward`, `ForwardBatch`, `ForwardInitExtent`, `ForwardChecksum`, `ForwardFlushed`, `ForwardFlushedAck`):

**flag=0x00 Forward** — Per-record replication. Carries the primary-assigned `byte_pos` so the secondary writes each record at the exact same arena position, enabling bit-for-bit identical replicas. A receiver accepts it only with an explicit Secondary assignment for the same epoch and an existing target extent at that epoch. Any role/epoch/extent mismatch is rejected without mutation or `Watermark`. Fire-and-forget: no `request_id`; secondary responds with cumulative `Watermark`.

```
FlatBuffers Message::Forward (flags=0x00):
  stream_id    : uint32    -- target stream
  extent_id    : uint32    -- target extent
  epoch        : uint32    -- stream epoch
  offset       : uint64    -- primary-assigned base logical offset for this entry
  byte_pos     : uint64    -- primary-assigned byte position in arena
  offset_span  : uint32    -- logical offset span of this entry (>= 1)
  timestamp_ms : uint64    -- primary-resolved entry timestamp (Unix ms)
Bulk Payload:
  raw entry payload bytes
```

**flag=0x00 ForwardBatch** — Contiguous zero-copy arena slice replication from Primary to Secondary. Secondary validates all 16-byte entry headers, performs a single `memcpy` + single SIMD CRC32 update under `replication_lock`, and emits a single cumulative `Watermark`.

```
FlatBuffers Message::ForwardBatch (flags=0x00):
  stream_id      : uint32    -- target stream
  extent_id      : uint32    -- target extent
  epoch          : uint32    -- stream epoch
  start_offset   : uint64    -- primary-assigned logical offset of first entry
  start_byte_pos : uint64    -- primary-assigned arena byte offset of first entry
  entry_count    : uint32    -- number of 16-byte-header entries in bulk payload
  offset_span    : uint32    -- sum of offset_span across all entries in bulk payload
Bulk Payload:
  contiguous zero-copy slice of Primary's Arc<ArenaBuffer>
```

**flag=0x01 ForwardInitExtent** — Sent once by the Primary before the first Forward frame for a **within-epoch autonomous rollover** successor extent (`extent_id == prev_extent_id + 1`), on the same FIFO channel. Initial epoch membership is established eagerly by Stream Manager via `RegisterExtent`, so `ForwardInitExtent` never creates a stream or initializes a new epoch; it strictly advances an already-registered Secondary at the exact same `epoch` when `stream.max_offset() == start_offset`. If lost or rejected, that Secondary is quarantined for the rest of the epoch and withholds Watermarks; only a newer epoch registered via SM clears quarantine. No payload, no response.

```
Fixed Header (8B)    -- flags=0x01
Variable Header (36B):
  [stream_id            : u32]    -- target stream
  [extent_id            : u32]    -- new extent
  [epoch                : u32]    -- stream epoch
  [start_offset         : u64]    -- extent base offset
  [extent_capacity      : u32]    -- arena size in bytes (primary's actual capacity)
  [cache_extents        : u16]    -- max extents to retain in memory
  [min_extent_capacity  : u32]    -- floor for adaptive shrink (0 = default 8 MiB)
  [max_extent_capacity  : u32]    -- ceiling for adaptive growth (0 = default 256 MiB)
  [extent_growth_factor : u8]     -- adaptive growth multiplier (0 = default 2)
  [storage_class        : u8]     -- 0 = Memory, 1 = S3, 2 = JournalS3
No Payload.
```

**flag=0x02 ForwardChecksum**

```
Fixed Header (8B)    -- flags=0x02
Variable Header (24B):
  [stream_id        : u32]    -- target stream
  [extent_id        : u32]    -- sealed extent
  [epoch            : u32]    -- stream epoch
  [checksum         : u32]    -- CRC32 of the extent's committed data
  [committed_bytes  : u64]    -- byte count of committed data
No Payload.
```

**flag=0x03 ForwardFlushed / flag=0x04 ForwardFlushedAck** — Request-response eviction notification delivered by **Stream Manager** to all alive replicas (with bounded retries) after committing `UpdateExtentFlushed` in MySQL. Replicas mark the extent flushed, immediately evict excess flushed extents beyond `cache_extents` (and resume any `DeferredSuccessor` waiting on S3 backpressure), and reply idempotently with `ForwardFlushedAck`.

```
FlatBuffers Message::ForwardFlushed (flags=0x03):
  request_id : uint32    -- correlates request/response
  stream_id  : uint32    -- target stream
  extent_id  : uint32    -- flushed extent
  epoch      : uint32    -- stream epoch
No Bulk Payload.

FlatBuffers Message::ForwardFlushedAck (flags=0x04):
  request_id : uint32    -- echoes request_id
  stream_id  : uint32    -- target stream
  extent_id  : uint32    -- flushed extent
No Bulk Payload.
```

##### 0x06 SEAL_STREAM_MANAGER (Client <-> Stream Manager)

Epoch-based seal. Flags distinguish request (0x00), response (0x01), and error (0x80).

**Request (flag=0x00): Client -> SM**

Client requests SM to seal the active extent at the given epoch, bump epoch, and allocate a new extent.

```
Variable Header:
  [request_id : u32]
  [stream_id  : u32]
  [epoch      : u32]    -- seal active extent at this epoch
No Payload.
```

**Response (flag=0x01): SM -> Client**

Returns the new epoch and primary address for the replacement extent.

```
Variable Header:
  [request_id   : u32]
  [stream_id    : u32]
  [offset       : u64]    -- committed end offset of sealed extent
  [new_epoch    : u32]    -- epoch of the newly allocated extent
  [addr_len     : u16]
  [primary_addr : bytes]  -- address of the new extent's Primary node
No Payload.
```

**Error (flag=0x80): SM -> Client**

```
Variable Header:
  [request_id : u32]
  [stream_id  : u32]
  [error_code : u16]
Payload:
  [payload_len : u32]
  [payload     : bytes]  -- human-readable error message
```

##### 0x07 SEAL_EXTENT_NODE (Stream Manager <-> Extent Node)

Two-phase seal protocol. **Phase 1 (Prepare)**: SM queries each EN to seal its last mutable extent and report the committed offset. SM collects responses and computes the quorum-committed offset. **Phase 2 (Commit)**: SM broadcasts the authoritative committed offset to all replicas so they correct their local seal point; replicas acknowledge with `SealExtentNodeCommitResp` (`flag=0x03`).

**Prepare (flag=0x00): SM -> EN**

`extent_id_from` is SM's last known extent — the EN returns all extents with `extent_id >= extent_id_from` in the response payload.

```
Variable Header:
  [request_id     : u32]
  [stream_id      : u32]
  [epoch          : u32]    -- seal last mutable extent at this epoch
  [extent_id_from : u32]    -- SM's last known extent
  [start_offset   : u64]    -- hint for absent-extent handling
No Payload.
```

**Response (flag=0x01): EN -> SM**

Header carries the just-sealed extent. Payload carries predecessor extents that SM may not know about (from autonomous seal-and-new before SM was notified).

```
FlatBuffers Message::SealExtentNodeResp (flags=0x01):
  request_id        : uint32           -- correlates request/response
  stream_id         : uint32           -- sealed stream
  epoch             : uint32           -- sealed epoch
  extent_id         : uint32           -- the just-sealed (last mutable) extent
  start_offset      : uint64           -- extent start offset
  end_offset        : uint64           -- committed end offset
  predecessors      : [ExtentSummary]  -- autonomous extents in [extent_id_from, extent_id)
No Bulk Payload.
```

An ExtentNode with no in-memory state for `(stream_id, epoch)` (e.g., after an in-place volatile restart) fences `epoch` and returns `SealExtentNodeRespError` (`ErrorCode::UnknownStream`) instead of fabricating `Ok(start_offset)`.

**Error (flag=0x80): EN -> SM**

```
Variable Header:
  [request_id : u32]
  [stream_id  : u32]
  [error_code : u16]
Payload:
  [payload_len : u32]
  [payload     : bytes]  -- human-readable error message
```

**Commit (flag=0x02): SM -> EN**

SM broadcasts the authoritative quorum-committed offset after computing it from Prepare responses. ENs fence the sealed epoch, clear any deferred backpressure successor, correct their local seal point (which may differ if they sealed at their own local offset during Prepare), and on the S3 Primary trigger the deferred S3 flush with SM's authoritative `end_offset`. Returns `SealExtentNodeCommitResp` (`flag=0x03`).

```
FlatBuffers Message::SealExtentNodeCommit (flags=0x02):
  request_id   : uint32    -- correlates request/response
  stream_id    : uint32    -- stream whose extent was sealed
  extent_id    : uint32    -- sealed extent
  epoch        : uint32    -- stream epoch
  start_offset : uint64    -- extent start offset
  end_offset   : uint64    -- authoritative committed end offset
No Bulk Payload.
```

**Commit Response (flag=0x03): EN -> SM**

```
FlatBuffers Message::SealExtentNodeCommitResp (flags=0x03):
  request_id   : uint32    -- correlates with SealExtentNodeCommit
  stream_id    : uint32    -- stream whose extent was sealed
  extent_id    : uint32    -- committed sealed extent
No Bulk Payload.
```

##### 0x08 QUERY_OFFSET (Client <-> Extent Node / Stream Manager)

Query the max offset (exclusive) for a stream.

**Request (flag=0x00): Client -> EN / SM**

```
Fixed Header (8B)
Variable Header:
  [request_id   : u32]    -- correlates request/response
  [stream_id    : u32]    -- target stream
No Payload.
```

**Response (flag=0x01): EN / SM -> Client**

Returns the current max offset.

```
Fixed Header (8B)
Variable Header:
  [request_id   : u32]    -- correlates with original QUERY_OFFSET request
  [stream_id    : u32]    -- queried stream
  [offset       : u64]    -- max offset (exclusive)
No Payload.
```

**Error (flag=0x80): EN / SM -> Client**

```
Fixed Header (8B)
Variable Header:
  [request_id  : u32]
  [stream_id   : u32]
  [error_code  : u16]
Payload:
  [payload_len : u32]
  [payload     : bytes]  -- human-readable error message
```

##### 0x0A READ (Client <-> Extent Node)

Read messages from a stream starting at a given logical offset. The server resolves the byte position internally via the extent's internal index, so clients only need to provide the logical offset.

**Request (flag=0x00): Client -> EN**

```
FlatBuffers Message::Read (flags=0x00):
  request_id   : uint32    -- correlates request/response
  stream_id    : uint32    -- target stream
  extent_id    : uint32    -- target extent
  offset       : uint64    -- start logical offset (floor-aligned to containing entry)
  max_entries  : uint32    -- maximum number of entries to return
  max_offset   : uint64    -- exclusive logical offset upper bound (0 = unbounded)
  max_bytes    : uint32    -- bulk payload byte cap (0 = server default 32 MiB)
  s3_key       : string    -- optional canonical S3 object key for stateless S3 cold reads
No Bulk Payload.
```

**Response (flag=0x01): EN -> Client**

Read response carrying universally framed 16-byte-header entries.

```
FlatBuffers Message::ReadResp (flags=0x01):
  request_id   : uint32    -- correlates with original READ request
  stream_id    : uint32    -- stream that was read from
  base_offset  : uint64    -- floor-aligned base offset of the first returned entry
  entry_count  : uint32    -- actual number of entries returned
Bulk Payload:
  repeated [payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload] per entry
```

**Error (flag=0x80): EN -> Client**

```
Fixed Header (8B)
Variable Header:
  [request_id  : u32]
  [stream_id   : u32]
  [extent_id   : u32]
  [offset      : u64]
  [error_code  : u16]
Payload:
  [payload_len : u32]
  [payload     : bytes]  -- human-readable error message
```

##### 0x0C LOOKUP_TIMESTAMP (Client <-> Extent Node)

Resolve the earliest offset whose `timestamp_ms >= target_timestamp_ms`. Supports both **stream-scoped Primary fast path** (`has_extent_id = false`, 1 RTT with 0 MySQL/S3 calls for MQTT `SUBSCRIBE`) and **extent-scoped RAM / stateless S3 cold lookup** (`has_extent_id = true`, optional `s3_key`).

```fbs
table LookupTimestamp {
    request_id: uint32;
    stream_id: uint32;
    timestamp_ms: uint64;
    has_extent_id: bool = false;
    extent_id: uint32 = 0;
    min_offset: uint64 = 0;
    max_offset: uint64 = 0;
    s3_key: string;
}

table LookupTimestampResp {
    request_id: uint32;
    stream_id: uint32;
    offset: uint64;
    matched_timestamp_ms: uint64 = 0;
    found: bool = false;
    need_sm_fallback: bool = false;
}

table LookupTimestampRespError {
    request_id: uint32;
    stream_id: uint32;
    error_code: ErrorCode = InternalError;
}
```

**Lifecycle (0x10-0x1F) -- Extent Node <-> Stream Manager**

##### 0x10 CONNECT (Extent Node <-> Stream Manager)

First frame after an Extent Node connects to Stream Manager. Registers the node's identity, advertise address, heartbeat interval, and optional topology (`availability_zone`, `placement_group`) directly in FlatBuffers `Message::Connect` metadata. Stream Manager uses 1.5x `heartbeat_interval_ms` as the dead-node timeout and persists `availability_zone` + `placement_group` in the `node` table for hierarchical fault-domain replica spreading.

**Request (flag=0x00): EN -> SM**

```
FlatBuffers Message::Connect (flags=0x00):
  request_id            : uint32    -- correlates request/response
  node_id               : string    -- unique node identifier
  addr                  : string    -- advertised listen address (host:port)
  heartbeat_interval_ms : uint32    -- heartbeat interval in milliseconds
  availability_zone     : string    -- optional AZ identifier (e.g. "ap-guangzhou-3")
  placement_group       : string    -- optional placement group / rack ID (e.g. "pg-rack-1")
  incarnation_id        : uint64    -- unique non-zero per-process incarnation ID for in-place restart detection
No Bulk Payload.
```

**Ack (flag=0x01): SM -> EN**

Acknowledges Extent Node registration.

```
Fixed Header (8B)
Variable Header:
  [request_id    : u32]
No Payload.
```

**Error (flag=0x80): SM -> EN**

```
Fixed Header (8B)
Variable Header:
  [request_id  : u32]
  [error_code  : u16]
Payload:
  [payload_len : u32]
  [payload     : bytes]  -- human-readable error message
```

##### 0x12 DISCONNECT (Extent Node <-> Stream Manager)

Graceful shutdown. Stream Manager stops allocating new extents to this node.

**Request (flag=0x00): EN -> SM**

```
FlatBuffers Message::Disconnect (flags=0x00):
  request_id : uint32
  node_id    : string    -- node identifier
No Bulk Payload.
```

**Ack (flag=0x01): SM -> EN**

Acknowledges disconnect.

```
Fixed Header (8B)
Variable Header:
  [request_id    : u32]
No Payload.
```

**Error (flag=0x80): SM -> EN**

```
Fixed Header (8B)
Variable Header:
  [request_id  : u32]
  [error_code  : u16]
Payload:
  [payload_len : u32]
  [payload     : bytes]  -- human-readable error message
```

##### 0x14 HEARTBEAT (Extent Node -> Stream Manager)

Connection keepalive within the interval declared in CONNECT. Carries runtime `NodeMetrics` table in FlatBuffers metadata for load-aware extent placement.

```
FlatBuffers Message::Heartbeat (flags=0x00):
  request_id : uint32
  node_id    : string       -- node identifier
  metrics    : NodeMetrics  -- table { available_memory_bytes, total_memory_bytes,
                            --         appends_per_sec, active_extent_count,
                            --         bytes_written_per_sec }
No Bulk Payload.
```

**Heartbeat response** (Stream Manager -> Extent Node): echoes request_id, no payload.

```
Fixed Header (8B)
Variable Header:
  [request_id    : u32]
No Payload.
```

##### 0x15 REGISTER_EXTENT (Stream Manager <-> Extent Node)

Register an extent's replica membership eagerly on the **Primary (`role = 0`) and all Secondaries (`role = 1..rf-1`)** in parallel. The Primary receives the full secondary address list for broadcast forwarding and clears `FLAG_INIT_FORWARD` on the initial epoch extent; Secondaries receive an empty `replica_addrs` list. SM waits for all replica `RegisterExtentAck` responses (flag=0x01) before flipping `primary_ready = 1`. Within-epoch autonomous rollovers continue to use `ForwardInitExtent`.

**Request (flag=0x00): SM -> EN**

```
Fixed Header (8B)
Variable Header:
  [request_id              : u32]
  [stream_id               : u32]    -- stream this extent belongs to
  [extent_id               : u32]    -- extent being registered
  [role                    : u8]     -- 0 = Primary, 1+ = Secondary
  [replication_factor      : u8]
  [epoch                   : u32]    -- stream epoch for this extent registration
  [start_offset            : u64]    -- SM-assigned authoritative start offset of the extent;
                                      Extent Nodes must use this value, never local state
  [cache_extents           : u16]    -- max extents to retain in memory per stream
  [min_extent_capacity     : u32]    -- floor for adaptive shrink (0 = default 8 MiB)
  [max_extent_capacity     : u32]    -- ceiling for adaptive growth (0 = default 256 MiB)
  [extent_growth_factor    : u8]     -- adaptive growth multiplier (0 = default 2)
  [storage_class           : u8]     -- 0 = Memory, 1 = S3, 2 = JournalS3
  replica_addrs            : [string] -- secondary addresses in FlatBuffers metadata (empty for RF=1)
No Bulk Payload.
```

**Ack (flag=0x01): EN -> SM**

Acknowledges extent registration.

```
Fixed Header (8B)
Variable Header:
  [request_id  : u32]
  [stream_id   : u32]    -- stream that was registered
  [extent_id   : u32]    -- extent that was registered
No Payload.
```

**Error (flag=0x80): EN -> SM**

```
Fixed Header (8B)
Variable Header:
  [request_id  : u32]
  [stream_id   : u32]
  [extent_id   : u32]
  [error_code  : u16]
Payload:
  [payload_len : u32]
  [payload     : bytes]  -- human-readable error message
```

##### 0x17 WATERMARK (Secondary -> Primary)

Monotonic within-epoch cumulative ACK from Secondary to Primary. Watermarks advance monotonically across autonomous rollover extents within the same `epoch` (ordered by `(extent_id, offset)`), so a watermark on a successor extent confirms all prior offsets of predecessor extents in that epoch.

```
Fixed Header (8B)
Variable Header (20B):
  [stream_id    : u32]    -- stream the watermark applies to
  [extent_id    : u32]    -- extent the watermark applies to
  [epoch        : u32]    -- stream epoch for data integrity
  [offset       : u64]    -- highest committed offset (inclusive, cumulative)
No Payload.
```

##### 0x18 UPDATE_EXTENT (ExtentNode <-> Stream Manager)

Ordered request-response lifecycle RPCs from EN to SM. Request flags distinguish three variants (`0x00 = Sealed`, `0x02 = Flushed`, `0x04 = Progress`); SM responds with `UpdateExtentAck` (`flag=0x01`) or `UpdateExtentError` (`flag=0x80`).

**flag=0x00 UpdateExtentImmutable** — Sent by Primary after an autonomously sealed extent reaches write quorum (`PendingSealBarrier` drained). Carries explicit `start_offset` and `end_offset`; `new_extent_id == 0` indicates a `SealedOnly` backpressure seal without successor. Primary enqueues `s3_flusher` only after receiving `UpdateExtentAck { epoch_active: true }`.

```
FlatBuffers Message::UpdateExtentImmutable (flags=0x00):
  request_id          : uint32    -- correlates request/response
  stream_id           : uint32    -- stream that was sealed
  epoch               : uint32    -- current epoch at time of seal
  sealed_extent_id    : uint32    -- extent that was sealed
  start_offset        : uint64    -- authoritative start_offset of sealed extent
  end_offset          : uint64    -- committed end_offset of sealed extent
  new_extent_id       : uint32    -- newly created extent (0 for SealedOnly)
  new_extent_capacity : uint32    -- capacity of newly created extent
No Bulk Payload.
```

**flag=0x04 UpdateExtentProgress / UpdateExtentProgressBatch** — Periodic delta-only quorum-committed offset progress report sent by Primaries on a dedicated SM progress connection (keeping lifecycle RPCs free of head-of-line blocking).

```
FlatBuffers Message::UpdateExtentProgress (flags=0x04):
  request_id     : uint32    -- correlates request/response
  stream_id      : uint32    -- stream being reported
  epoch          : uint32    -- current epoch
  extent_id      : uint32    -- active extent
  current_offset : uint64    -- quorum-committed offset

FlatBuffers Message::UpdateExtentProgressBatch (flags=0x04):
  request_id     : uint32                  -- correlates request/response
  entries        : [ExtentProgressEntry]   -- batched (stream_id, epoch, extent_id, current_offset)
No Bulk Payload.
```

**flag=0x02 UpdateExtentFlushed** — Sent by the EN that uploaded an already-`Sealed` extent to S3 (Primary after `UpdateExtentAck`, or Secondary on DR `FlushExtent`). SM enforces strict `Sealed -> Flushed` (and idempotent `Flushed -> Flushed`) at exact `(epoch, start_offset, end_offset)` and broadcasts ACKed `ForwardFlushed` to alive replicas.

```
FlatBuffers Message::UpdateExtentFlushed (flags=0x02):
  request_id   : uint32    -- correlates request/response
  stream_id    : uint32    -- stream whose extent was flushed
  epoch        : uint32    -- extent's creation epoch (immutable)
  extent_id    : uint32    -- flushed extent
  start_offset : uint64    -- extent start offset
  end_offset   : uint64    -- committed end offset (canonical: actual_end_offset)
  s3_key       : string    -- optional canonical S3 object key
No Bulk Payload.
```

**flag=0x01 UpdateExtentAck / flag=0x80 UpdateExtentError (SM -> EN)**:

```
FlatBuffers Message::UpdateExtentAck (flags=0x01):
  request_id   : uint32    -- echoes request_id
  stream_id    : uint32    -- target stream
  extent_id    : uint32    -- sealed/progressed/flushed extent
  epoch_active : bool      -- true when epoch matches stream's active epoch in SM

FlatBuffers Message::UpdateExtentError (flags=0x80):
  request_id   : uint32    -- echoes request_id
  stream_id    : uint32    -- target stream
  error_code   : ErrorCode -- Ok(0), UnknownStream(1), InvalidOffset(2), EpochSealed(3), InternalError(4), EpochStale(5), NotPrimary(6), OutOfOrderSequence(7), InvalidProducerEpoch(8), UnknownProducerId(9), ReplicationTimeout(10), InvalidRequest(11), PayloadTooLarge(12), ResourceExhausted(13), NodeShuttingDown(14), UnknownNode(15), SealRequired(16), StreamAlreadyExists(17)
```

##### 0x19 REPORT_EXTENTS (Stream Manager <-> Extent Node)

SM queries an EN for all extents it holds for a stream at a given epoch (recovery path).

**Request (flag=0x00): SM -> EN**

```
FlatBuffers Message::ReportExtents (flags=0x00):
  request_id   : uint32    -- correlates request/response
  stream_id    : uint32    -- target stream
  epoch        : uint32    -- epoch to report
No Bulk Payload.
```

**Response (flag=0x01): EN -> SM**

EN response with extent state for reconciliation (`SealExtentNodeResp.predecessors` reuses the same `ExtentSummary` table).

```
FlatBuffers Message::ReportExtentsResp (flags=0x01):
  request_id   : uint32           -- correlates request/response
  stream_id    : uint32           -- queried stream
  epoch        : uint32           -- epoch reported
  extents      : [ExtentSummary]  -- table { extent_id, start_offset, end_offset, state }
No Bulk Payload.
```

**Error (flag=0x80): EN -> SM**

```
Fixed Header (8B)
Variable Header:
  [request_id  : u32]
  [stream_id   : u32]
  [epoch       : u32]
  [error_code  : u16]
Payload:
  [payload_len : u32]
  [payload     : bytes]  -- human-readable error message
```

##### 0x1B FLUSH_EXTENT (Stream Manager <-> Extent Node)

SM commands an EN to upload a sealed extent to S3 (disaster recovery). Request-response (`FlushExtent` flag=0x00, `FlushExtentResp` flag=0x01, `FlushExtentRespError` flag=0x80). The EN queues the upload on its background S3 flusher and sends `UpdateExtentFlushed` (0x18, flag=0x02) back to SM on success. EN deduplicates concurrent FlushExtent requests via a per-stream in-progress tracking set (`Stream::flush_in_progress`), checked via `start_flush`/`finish_flush`. SM may send this to ALL replicas concurrently — S3 PUT is idempotent.

**Request (flag=0x00): SM -> EN**

```
Fixed Header (8B)
Variable Header (32B):
  [request_id    : u32]    -- correlates request/response
  [stream_id     : u32]    -- stream whose extent should be flushed
  [extent_id     : u32]    -- sealed extent to upload
  [epoch         : u32]    -- stream epoch
  [start_offset  : u64]    -- extent start offset (for S3 key)
  [end_offset    : u64]    -- extent end offset (for S3 key)
No Payload.
```

**Response (flag=0x01): EN -> SM**

```
Fixed Header (8B)
Variable Header (12B):
  [request_id    : u32]
  [stream_id     : u32]
  [extent_id     : u32]
No Payload.
```

**Error (flag=0x80): EN -> SM**

```
Fixed Header (8B)
Variable Header (14B):
  [request_id    : u32]
  [stream_id     : u32]
  [extent_id     : u32]
  [error_code    : u16]
Payload:
  [payload_len   : u32]
  [payload       : bytes]  -- human-readable error message
```

##### 0x1D HEAL_REPLICA (Extent Node / Admin Client <-> Stream Manager)

Lifecycle RPC allowing the Primary ExtentNode's background heal sweeper or an administrative caller (e.g., `lsctl`) to report stalled or quarantined minority Secondary replica(s) on an `RF >= 3` stream to Stream Manager for proactive epoch healing (`HealReplica` flag=0x00, `HealReplicaResp` flag=0x01, `HealReplicaRespError` flag=0x80).

- **Validation & idempotency:** StreamManager requires `configured_rf >= 3` and filters `stalled_addrs` strictly to addresses matching Secondary replicas (`role >= 1`) of `(stream_id, epoch)`; non-matching addresses are silently ignored and an empty filtered set returns `SkippedNoSpare`. Stale epochs (`epoch < current_epoch`) or concurrent seals that already advanced `epoch` return `SkippedStaleEpoch` with the current `new_epoch`; future epochs (`epoch > current_epoch`) return `EpochStale`.
- **Request (`HealReplica`, flag=0x00): Caller -> SM** — FlatBuffers fields: `request_id: uint32`, `stream_id: uint32`, `epoch: uint32`, `stalled_addrs: [string]`. No binary payload.
- **Response (`HealReplicaResp`, flag=0x01): SM -> Caller** — FlatBuffers fields: `request_id: uint32`, `stream_id: uint32`, `new_epoch: uint32`, `action: HealReplicaAction` (`0 = Healed`, `1 = SkippedNoSpare`, `2 = SkippedStaleEpoch`).
- **Error (`HealReplicaRespError`, flag=0x80): SM -> Caller** — FlatBuffers fields: `request_id: uint32`, `stream_id: uint32`, `error_code: ErrorCode` + `FrameMetadata.error_message`.

**Management (0x30-0x3F) -- Client <-> Stream Manager**

##### 0x30 DESCRIBE_STREAM (Client <-> Stream Manager)

Describe a stream's extents with replica info and node liveness.

**Request (flag=0x00): Client -> SM**

When `FLAG_DESCRIBE_STREAM_BY_NAME` (0x02) is set, the frame includes `stream_name` for name-based lookup; `stream_id` is ignored.

```
Fixed Header (8B)
Variable Header:
  [request_id   : u32]    -- correlates request/response
  [stream_id    : u32]    -- target stream (ignored when flag 0x02 set)
  [count        : u32]    -- 0 = all extents, 1 = active only, N = at most N from latest
  If FLAG_DESCRIBE_STREAM_BY_NAME (0x02):
    [name_len   : u16]
    [stream_name: bytes]  -- resolve stream by name instead of stream_id
No Payload.
```

**Response (flag=0x01): SM -> Client**

Payload = encoded `Vec<ExtentInfo>`, ordered by extent_id **descending** (latest first). When `count > 0`, at most `count` extents are returned starting from the latest.

```
Fixed Header (8B)
Variable Header:
  [request_id   : u32]    -- correlates with original DESCRIBE_STREAM request
  [stream_id    : u32]    -- queried stream
Payload:
  [payload_len  : u32]
  [payload      : bytes]  -- encoded Vec<ExtentInfo> (see ExtentInfo format below)
```

**Error (flag=0x80): SM -> Client**

```
Fixed Header (8B)
Variable Header:
  [request_id  : u32]
  [stream_id   : u32]
  [error_code  : u16]
Payload:
  [payload_len : u32]
  [payload     : bytes]  -- human-readable error message
```

##### 0x32 DESCRIBE_EXTENT (Client <-> Stream Manager)

Describe a single extent.

**Request (flag=0x00): Client -> SM**

```
Fixed Header (8B)
Variable Header:
  [request_id   : u32]    -- correlates request/response
  [stream_id    : u32]    -- target stream
  [extent_id    : u32]    -- target extent
No Payload.
```

**Response (flag=0x01): SM -> Client**

Payload = encoded `Vec<ExtentInfo>` with exactly 1 entry.

```
Fixed Header (8B)
Variable Header:
  [request_id   : u32]    -- correlates with original DESCRIBE_EXTENT request
  [stream_id    : u32]    -- queried stream
Payload:
  [payload_len  : u32]
  [payload      : bytes]  -- encoded Vec<ExtentInfo> (1 entry)
```

**Error (flag=0x80): SM -> Client**

```
Fixed Header (8B)
Variable Header:
  [request_id  : u32]
  [stream_id   : u32]
  [extent_id   : u32]
  [error_code  : u16]
Payload:
  [payload_len : u32]
  [payload     : bytes]  -- human-readable error message
```

##### 0x34 SEEK (Client <-> Stream Manager)

Resolve a logical offset to the extent that contains it.

**Request (flag=0x00): Client -> SM**

```
Fixed Header (8B)
Variable Header:
  [request_id   : u32]    -- correlates request/response
  [stream_id    : u32]    -- target stream
  [offset       : u64]    -- target logical offset
No Payload.
```

**Response (flag=0x01): SM -> Client**

Payload = encoded `Vec<ExtentInfo>` with exactly 1 entry.

```
Fixed Header (8B)
Variable Header:
  [request_id   : u32]    -- correlates with original SEEK request
  [stream_id    : u32]    -- queried stream
  [offset       : u64]    -- resolved offset
Payload:
  [payload_len  : u32]
  [payload      : bytes]  -- encoded Vec<ExtentInfo> (1 entry)
```

**Error (flag=0x80): SM -> Client**

```
Fixed Header (8B)
Variable Header:
  [request_id  : u32]
  [stream_id   : u32]
  [offset      : u64]
  [error_code  : u16]
Payload:
  [payload_len : u32]
  [payload     : bytes]  -- human-readable error message
```

For sealed/flushed extents: `start_offset <= offset < end_offset`. For the active extent: `offset >= start_offset` (end_offset equals start_offset in metadata until sealed).

##### 0x36 SEEK_TIMESTAMP (Client <-> Stream Manager)

Resolve a target millisecond timestamp against MySQL `extent` metadata (`first_timestamp`, `max_timestamp`) and `stream.trim_offset`, returning either an immediate exact offset (`has_exact = true`, avoiding EN/S3 calls when `target_ts <= first_timestamp` and `start_offset >= trim_offset`, accurate for both `LogAppendTime` and out-of-order `CreateTime`) or the candidate `ExtentInfo`.

```fbs
table SeekTimestamp {
    request_id: uint32;
    stream_id: uint32;
    timestamp_ms: uint64;
}

table SeekTimestampResp {
    request_id: uint32;
    stream_id: uint32;
    timestamp_ms: uint64;
    trim_offset: uint64 = 0;
    has_exact: bool = false;
    exact_offset: uint64 = 0;
    has_exact_timestamp: bool = false;
    exact_timestamp_ms: uint64 = 0;
    extents: [ExtentInfo];
}

table SeekTimestampRespError {
    request_id: uint32;
    stream_id: uint32;
    timestamp_ms: uint64;
    error_code: ErrorCode = InternalError;
}
```

**ExtentInfo** FlatBuffers table (shared by `DescribeStreamResp.extents`, `DescribeExtentResp.extents`, `SeekResp.extents`, and `SeekTimestampResp.extents`; no `bulk_payload`):

```fbs
table ReplicaDetail {
    node_addr: string;
    role: ubyte;       // 0 = Primary, 1+ = Secondary
    is_alive: bool;    // true when node.state == Alive
}

table ExtentInfo {
    extent_id: uint32;
    start_offset: uint64;
    end_offset: uint64;
    state: ExtentState = Unspecified;  // 0=Unspecified, 1=Mutable, 2=Immutable, 3=Flushed
    epoch: uint32;
    replicas: [ReplicaDetail];
    s3_key: string;    // canonical S3 object key when state == Flushed (omitted if absent)
    first_timestamp_ms: uint64 = 0;
    max_timestamp_ms: uint64 = 0;
}
```