# Codebase Consistency Findings

This document records inconsistencies found while comparing the implementation with [`design.md`](design.md). Findings are ordered by impact. Line references identify the reviewed code and may move as the implementation changes.

## P0: Data Integrity and Consistency

### 1. Secondary nodes accept client appends — Resolved

The design requires the Primary to be the sole append acceptor. Previously, the append path wrote the record before checking the replica role, and the Secondary branch then returned a successful `AppendAck`. A stale or misrouted client could therefore receive success for a record written to only one Secondary, without forwarding or quorum replication.

**Resolution:** APPEND now requires an explicit Primary `ReplicaInfo` before leader election and repeats the check at the mutation boundary. Explicit and lazily created Secondaries return `NotPrimary` (error code 6) without changing the stream. The client maps this response to `StorageError::NotPrimary` so callers can rediscover through `DescribeStream`. Regression tests cover both Secondary states and verify that their maximum offset is unchanged.

### 2. Replication transport can drop records and acknowledge across the gap — Resolved

The downstream channel and TCP session can lose Forward frames. Previously, the Secondary trusted FIFO ordering as lossless delivery, advanced `committed_offset` directly to any received offset, and returned that value as a cumulative Watermark. A later record could therefore falsely acknowledge a missing predecessor.

**Resolution:** `Extent::replicate` now serializes Secondary writers and requires both the received offset and byte position to equal the extent's next contiguous frontiers before writing any data. Gaps return `StorageError::ReplicationGap`; layout divergence returns `StorageError::ReplicationPositionMismatch`. Either error leaves the arena, index, CRC, counters, and committed frontiers unchanged, so `finish_forward` withholds the Watermark. Tests cover logical gaps, byte-position gaps, concurrent duplicate Forwards, unchanged state and CRC, post-seal late contiguous replication, and the absence of a Watermark after a skipped Forward. Reliable replay remains a separate availability enhancement; the current fix restores quorum safety by stalling the affected Secondary.

### 3. `RegisterExtent` cannot establish an authoritative start offset — Resolved

The `RegisterExtent` protocol does not include `start_offset` (`design.md:710-735`). When an Extent Node creates an extent from this request, it guesses the start offset using its local `stream.max_offset()` (`components/extent-node/src/store/register.rs:101-109`). A newly assigned node can have no preceding extent and choose zero; a lagging node can choose a stale value.

`ForwardInitExtent` carries the correct start offset, but only creates the extent if it does not already exist (`components/extent-node/src/store/forward.rs:163-177`). When the SM's `RegisterExtent` and the Primary's `ForwardInitExtent` disagree, the stale/guessed value can be installed.

This can restart or overlap logical offsets after an epoch change.

**Resolution:** `RegisterExtent` (sent only to the **Primary**) now carries the SM-assigned authoritative `start_offset` (u64) in its variable header, encoded after `epoch`. The Stream Manager populates it from the values it persists: the allocation `start_offset` for initial extents and the sealed extent's `end_offset` for seal-and-new successors (`components/stream-manager/src/store.rs`). The Primary installs the extent at the wire value and propagates the same authoritative `start_offset` once to secondaries via in-band `ForwardInitExtent` (the sole secondary creation path; the SM no longer sends `RegisterExtent` to secondaries). ForwardInitExtent installs an epoch-qualified Secondary role and atomically creates the extent if absent; a newer init demotes a former Primary, while stale/conflicting init is ignored. Forward and ForwardChecksum validate the Secondary role plus stream/extent epoch before mutation. Initialization remains best-effort with no replay: lost init or a replication gap quarantines that Secondary for the rest of the epoch and withholds Watermarks; same-epoch successor extents cannot make it rejoin, while RF=3 may operate temporarily degraded until a later epoch. Watermark quorum accounting is extent-qualified so successor progress cannot acknowledge missing predecessor records. Primary registration is idempotent and uses the wire value instead of `stream.max_offset()`. Regression tests cover fresh/stale local state, role transition, Secondary append rejection, batch rejection without mutation, and init-before-Forward ordering.

### 4. Primary seal reports the local append frontier rather than the quorum frontier — Documentation only

Primary sealing returns `start_offset + record_count`, while quorum progress is tracked separately in `AckQueue`. The implementation intentionally does not wait for the quorum frontier during sealing so autonomous extent transitions remain local and fast.

Consequently, locally appended records that have not reached quorum can be included in the sealed metadata range. They may become visible despite the client not receiving an APPEND ACK, and losing the Primary before replication or S3 flush can leave holes that surviving replicas cannot serve. This failure mode is accepted for the target workload in exchange for non-blocking seals.

**Documentation resolution:** `design.md` now distinguishes the Primary's local seal frontier from the quorum-confirmed client ACK frontier and documents the duplicate and hole trade-offs. No implementation change is required.

### 5. Epoch CAS does not fence the epoch observed by the client request — Resolved

**Resolution:** `MetadataStore::bump_epoch` now takes `expected_epoch` directly and fences `WHERE stream_id = ? AND epoch = ?` without re-reading. Furthermore, `handle_epoch_seal` / `seal_and_advance_epoch` execute the epoch fence, bump, seal, successor allocation, and replica insertion inside a single atomic transaction (`bump_epoch_and_seal_allocate`), returning `EpochAlreadyAdvanced` if another caller already bumped the epoch and rejecting future epochs (`epoch > current_epoch`) with `EpochStale`.

### 6. Epoch bump and successor allocation are separate transactions — Resolved

**Resolution:** `MetadataStore::bump_epoch_and_seal_allocate` combines the `SELECT epoch ... FOR UPDATE` fence, `UPDATE stream SET epoch = ?`, target extent sealing, `stream_sequence` increment, successor `extent` insertion, and `stream_replica` insertion in one MySQL transaction. Node placement happens before starting the transaction, so allocation or database failures cannot leave `stream.epoch` advanced without a matching active extent and replica set.

### 7. Seal predecessor payload is incompatible with its parser — Resolved

**Resolution:** `ExtentNodeStore::build_seal_predecessor_payload` now encodes `[extent_id:u32][start_offset:u64][end_offset:u64][state:u8]` (21 bytes per entry), matching `ReportExtentsResp`, `design.md`, and Stream Manager's `parse_seal_predecessor_payload`. Regression tested in `seal_predecessor_payload_includes_state_byte`.

## P1: Recovery, Availability, and Durability

### 8. Primary `RegisterExtent` failures are ignored — Resolved

**Resolution:** `handle_create_stream`, `seal_and_advance_epoch`, and `seal_allocate_register` now propagate `register_primary` errors instead of suppressing them. During `CreateStream`, a `register_primary` failure triggers compensating `MetadataStore::delete_stream` cleanup so no orphaned stream name remains reserved without a live Primary.

### 9. Automatic dead-node failover is not implemented — Resolved

**Resolution:** `heartbeat_checker::check_expired_nodes` now marks all expired nodes DEAD first, gathers affected active extents via `get_active_extents_on_node`, and proactively invokes `StreamManagerStore::seal_and_advance_epoch` whenever the dead node was the Primary or surviving replicas fell below quorum (`alive < rf / 2 + 1`). Streams that retain a live Primary and quorum (e.g. RF=3 with one dead secondary) are intentionally left undisturbed.

### 10. Secondary extents are not sealed during autonomous transitions — Resolved

**Resolution:** `Extent` now records `expected_committed_bytes` from `ForwardChecksum` (`store_primary_checksum_with_bytes`) and seals locally inside `try_verify_checksum()` once all committed bytes arrive. Additionally, `handle_forward_init_extent` seals the previous same-epoch extent at `start_offset` and runs `try_verify_checksum()` when creating an autonomous successor extent. Regression tested in `autonomous_secondary_seals_and_verifies_via_forward_checksum_bytes` and `secondary_seals_predecessor_on_successor_forward_init`.

### 11. Forward and Watermark epochs are not validated — Resolved

**Resolution:** `Forward`, `ForwardChecksum`, `Watermark`, `ForwardFlushed`, `SealExtentNodeCommit`, and `FlushExtent` all validate the frame epoch against the local role/stream/extent epoch before mutating state or advancing quorum accounting.

### 12. Flushed extents can be evicted but cannot be read from S3 — Resolved

**Resolution:** `Stream` retains lightweight `EvictedExtentMeta` when a flushed S3 extent is evicted. `S3Client::get_object_range`, chunk-index/chunk-record decoders in `s3_codec.rs`, and the bounded concurrent LRU cache in `s3_reader.rs` (`S3ReadCache`) are integrated into `async fn ExtentNodeStore::handle_read` to serve evicted extents transparently via S3 range requests. Regression tested across None, Zstd, and LZ4 compression in `cold_read_range_and_lru_cache_all_compressions`.

### 13. Flush scheduling can silently lose sealed extents — Resolved

**Resolution:** Flush channel capacity was increased to 1024, `ExtentNode::start` only wires `flush_tx` when S3 is configured (preventing closed-channel errors), and `ExtentNodeStore::reconcile_unflushed_extents()` runs periodically on the background tick loop to rediscover and enqueue any sealed S3 extent whose initial `try_send` encountered backpressure. Regression tested in `reconcile_unflushed_extents_recovers_dropped_flush`.

### 14. Post-flush notifications are lossy — Resolved

**Resolution:** `s3_flusher` now delivers `ExtentUpdate::Flushed` asynchronously via `.send().await` (carrying `s3_key`) rather than dropping on `try_send`. `StreamManagerClient::update_session` propagates send failures to trigger reconnect/SM failover and buffers failed `Flushed` and `Sealed` notifications in a bounded `pending_retry` queue across reconnects.

### 15. Memory-class streams can be uploaded during SM-driven seal — Resolved

**Resolution:** Both `handle_seal` and `handle_flush_extent` now enforce `storage_class != StorageClass::Memory` before queueing S3 flush requests. Regression tested in `memory_stream_does_not_flush_on_sm_seal`.

### 16. Oversized appends can be abandoned after the second `ExtentFull` — Resolved

**Resolution:** `do_append_and_respond` and `handle_append_batch_inner` reject payloads where `4 + payload.len() > max_extent_capacity` immediately with `AppendAckError` without sealing. All retry paths (`handle_append`, `drain_follower_jobs`, `handle_append_batch_inner`) also handle backpressure (`seal_and_create == None`) and second-`ExtentFull` responses by explicitly sending error frames so no client ever hangs. Regression tested in `oversized_append_returns_error_promptly_without_hanging`.

### 17. CreateStream is not atomic — Resolved

**Resolution:** `handle_create_stream` picks healthy nodes before touching MySQL, executes `stream` + `stream_sequence` + initial `extent` + `stream_replica` creation in one MySQL transaction (`create_stream_with_initial_extent`), and deletes the stream metadata if `register_primary` fails. `MetadataStore::create_stream` also wraps its inserts in a transaction.

### 18. Reconciliation can retain an incorrect zero start offset — Resolved

**Resolution:** `reconcile_extents` and `record_extent_flushed_with_key` now overwrite zero `start_offset` placeholders whenever authoritative metadata provides `start_offset > 0`, and `record_extent_sealed` infers a missing sealed extent's `start_offset` from its immediate predecessor when present.

## P2: Protocol and API Robustness

### 19. Decoder trusts unbounded and malformed frame lengths — Resolved

**Resolution:** `Frame::decode` now enforces `MAX_FRAME_BODY_LEN` (64 MiB) and validates magic, version, opcode, and flag combinations before reserving memory. All per-opcode body reads use checked helpers returning `StorageError::InvalidFrame` instead of panicking on truncated/malformed input, trailing bytes are rejected, and `Frame::error_from_request` no longer panics on unexpected variants. Regression tested in `rpc::frame::tests`.

### 20. Heartbeat success response does not follow the response convention — Resolved

**Resolution:** Added `VariableHeader::HeartbeatAck { request_id }` encoded with `FLAG_RESPONSE = 0x01` and no payload section. Stream Manager, Extent Node, `StreamManagerClient`, and `StreamClient::heartbeat` all emit and validate `HeartbeatAck`. Regression tested in `heartbeat_ack_uses_response_flag_and_no_payload`.

### 21. Several documented wire layouts differ from implementation — Resolved

**Resolution:** Updated `docs/frame-format.md` to document big-endian byte order, `MAX_FRAME_BODY_LEN`, `ReadRespError` (`extent_id`, `offset`), `ReportExtentsRespError` (`epoch`), `UpdateExtentSealed` (`new_extent_capacity`), `UpdateExtentFlushed` (optional `s3_key` payload), `FlushExtent` request-response variants, and exact variable-header byte counts.

### 22. Public frame construction does not enforce valid flag combinations — Resolved

**Resolution:** `Frame::flags()` now derives wire flags strictly from `VariableHeader` (permitting caller-supplied `FLAG_SYSTEM_TICK` only on `VariableHeader::Append`), and `Frame::decode` rejects frames with both `FLAG_RESPONSE` and `FLAG_RESPONSE_ERROR` set. Regression tested in `flags_ignore_caller_injected_invalid_bits` and `decode_rejects_invalid_response_and_error_flag_combo`.

### 23. Length-prefixed strings can overflow their `u16` length — Resolved

**Resolution:** Added `Frame::try_encode` (invoked by `FrameCodec::encode`) to validate all `u16`-prefixed fields and total body size before encoding, returning `StorageError::InvalidFrame` on overflow. Payload builders enforce `u16::try_from`, and `StreamClient` validates string arguments upfront. Regression tested in `try_encode_rejects_u16_overflow_stream_name` and `validate_u16_str_rejects_oversized_strings`.

### 24. Client response validation is inconsistent — Resolved

**Resolution:** `StreamClient::{create_stream, append, read, query_offset, connect_extent_node, heartbeat, disconnect_extent_node, describe_stream, describe_extent, seek, describe_stream_by_name}` now strictly match their expected `VariableHeader` response variants, and `StreamClient::read` rejects truncated or trailing-garbage `ReadResp` payloads with `StorageError::InvalidFrame`.

### 25. The documented client connection pool/router is absent — Resolved

**Resolution:** Added `client::ClusterClient`, providing multi-SM failover, a pooled per-ExtentNode `StreamClient` cache, per-stream `(Epoch, primary_addr)` route caching, automatic `append` routing with rediscovery/seal retry on `NotPrimary`/`EpochStale`/`ExtentSealed`/network errors, and `seek`-backed `read` routing across live replicas.

## P3: Smaller Correctness Issues

### 26. Internal index capacity does not account for empty payloads — Resolved

**Resolution:** Reduced `MIN_RECORD_SIZE` in `components/extent-node/src/extent.rs` from `5` to `4` (4-byte length prefix + 0-byte payload) and bounded `try_advance_committed` by `record_count`. Regression tested in `empty_payloads_fit_in_internal_index_without_tail_loss`.

### 27. Zero growth factor is not normalized on RegisterExtent — Resolved

**Resolution:** `handle_register_extent` now normalizes `scale_factor == 0` to `DEFAULT_EXTENT_GROWTH_FACTOR` (2) and ensures `max_capacity >= min_capacity`. Regression tested in `memory_stream_does_not_flush_on_sm_seal`.

### 28. One follower-triggered transition omits ForwardChecksum — Resolved

**Resolution:** Added the missing `self.send_forward_checksum(stream_id, notification.sealed_extent_id)` call in `handle_append`'s normal-path follower drain loop.

### 29. Multipart completion failure does not abort the upload — Resolved

**Resolution:** `multipart_upload` in `components/extent-node/src/s3.rs` now calls `abort_multipart_upload` to clean up uploaded parts whenever `complete_multipart_upload` fails.

### 30. S3 metadata fields are not maintained — Resolved

**Resolution:** `UpdateExtentFlushed` carries the uploaded `s3_key` in its optional payload, and `MetadataStore::record_extent_flushed_with_key` persists both `s3_key` and `flushed_at = NOW(3)` across all state transitions. Regression tested in `update_extent_flushed_with_s3_key_round_trip`.

## Documentation Drift and Internal Contradictions

1. The introductory seal section uses obsolete request flags and legacy extent-based behavior that conflict with the current epoch-only protocol (`design.md:36-60` versus `design.md:419-460`).
2. The index sentinel is documented as `u32::MAX`, while the implementation uses zero and stores `byte_pos + 1` (`design.md:1287-1296`, `components/extent-node/src/extent.rs:13-19`).
3. S3 flushing is mostly assigned to the Primary, but two sections assign it to Secondary-1 (`design.md:807`, `design.md:1336`). The implementation consistently uses the Primary.
4. Phase 2 says seal resolution takes the minimum offset, while the current design and implementation use quorum order statistics (`design.md:1584-1590`).
5. Phase 3 lists cold reads, time-based flush, a read cache, and MinIO integration tests as deliverables, but these are not implemented (`design.md:1595-1606`).
6. The crate tree omits the SNAFU crates and describes RPC framing as a single file rather than a module directory (`design.md:1041-1103`).
7. `common` is described as having zero runtime dependencies, but it directly depends on `sqlx`, `serde`, `toml`, and `nix` (`design.md:1120-1123`, `components/common/Cargo.toml:6-12`).
8. `moka` is listed as a dependency but is absent from the workspace and Extent Node manifests (`design.md:1139`).
9. The sample S3 configuration documents a bucket default that differs from the actual empty default (`conf/extent-node.toml:40-42`, `components/common/src/config.rs:102-104`).
10. Several SQL definitions in the design differ from the migrations in integer signedness, timestamp types, defaults, and leadership seed data (`design.md:1484-1522`).

## Verified Areas

The review also confirmed that these areas broadly match the design:

- Opcode numbers, protocol magic, protocol version, and fixed-header size.
- Stream-level leader election and group-commit ownership.
- Quorum formula `required_secondary_acks = RF / 2`.
- Healthy-path replication of the Primary-assigned byte position.
- Normal inclusive Watermark and exclusive QueryOffset conventions.
- O(1) internal index lookup on the normal path.
- Adaptive extent growth, cap, and idle shrink behavior.
- Normal S3-versus-Memory eviction gating.
- S3 v2 object header, offset-based key, chunk index, compression, and CRC layout.
- Leadership acquire, renew, and release SQL.
- Persisted node metrics and load-aware allocation.

## Test Status During Review

- `cargo test --workspace --lib`: 121 tests passed.
- `cargo test --workspace`: unit tests passed, then the suite stopped at `describe_stream_rf2_integration` because the configured external MySQL connection timed out at `tests/describe_rf2_integration.rs:45-49`.
- Integration tests after that failure were not executed.
