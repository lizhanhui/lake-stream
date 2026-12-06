# Review: Kafka Idempotent Producer

Commit reviewed:

- `ddc6b9997be697b666e0527a6c883cc96696d887` — feat(kafka): support idempotent producers (InitProducerId & native Primary dedup)

Scope: `ProducerStateTable` in `components/common`, the primary append / forward / seal / register path in `extent-node`, snapshot persistence in `stream-manager`, `EntrySequence` plumbing in `client` and `rpc`, `InitProducerId` and `Produce` v3–v12 in `protocol-kafka` and `broker-core`, and `tests/kafka_integration/idempotent_producer.rs`. Design note: `docs/plan/kafka-idempotent-producer.md`.

The placement is right. Sequence checks live on the primary extent node, brokers stay stateless, and a normal idempotent produce (one record batch, `acks=all`, at most five in flight) deduplicates across broker hops and a primary failover. Recovery is weaker than the design note claims: two uncommitted epoch bumps drop committed batches from the dedup window, and an empty or corrupt seal snapshot leaves the previous MySQL blob in place.

Reviewed by reading `ddc6b999`. The suites cited in the commit message were not re-run.

## What holds up

- `ProducerStateTable` matches Kafka's per-partition rules: five retained batches, `i32::MAX → 0` via `increment_sequence`, unknown producer when `base_sequence != 0`, stale epoch rejected, epoch bump accepted only at sequence 0. The state mutex sits on `Stream` outside `StreamInner`, so appends do not take the read lock.
- `InitProducerId` with a null `transactional_id` allocates a new `producer_id >= 1000` at epoch 0. That matches Kafka's coordinator for non-transactional producers. Epoch bumps are client-side: the next produce uses the same id, epoch + 1, sequence 0, and `check_entry` accepts that. A non-null `transactional_id` returns `INVALID_REQUEST` (42).
- Duplicate retries complete as Kafka success (`error_code = 0`) with the original base offset and log-append time. `ClusterClient` does not retry `OutOfOrderSequence`, `InvalidProducerEpoch`, or `UnknownProducerId`, so a sequence error does not seal the stream and append again.
- Under RF ≥ 2, a duplicate ack is queued on the same quorum watermark as the original append. `idempotent_rf2_duplicate_ack_gates_on_quorum_watermark` locks that in. Secondaries record forwarded sequences at the primary's offsets.
- `ProduceEnqueueGate` orders enqueue onto `StreamClient`'s writer and releases before the quorum wait, so five in-flight produces still share one replication round trip.
- `test_idempotent_producer_e2e_dedup_epoch_bump_and_failover` covers `InitProducerId` v0–v5, a cross-broker retry of a committed batch, sequence errors with `log_start_offset >= 0`, primary isolation onto a third extent node, and a fetch that expects offsets `0..14` once. The default confluent-kafka producer (no idempotence override, `max.in.flight=5`, all five codecs) is in the same test.

## Summary

| ID | Severity | Area | Title |
|----|----------|------|-------|
| IDP-001 | High | Producer state / seal | Two uncommitted epoch bumps drop committed batches from the dedup window |
| IDP-002 | Medium | Stream Manager | An empty or corrupt seal snapshot leaves the previous `producer_state` blob in place |
| IDP-003 | Medium | RegisterExtent | A corrupt snapshot is logged and the new epoch comes up with an empty table |
| IDP-004 | Medium | AppendBatch | Multi-entry duplicate replies assume a contiguous offset range, and the split path can commit a prefix then fail the batch |
| IDP-005 | Low | S3 | The SST meta block is written and never loaded |
| IDP-006 | Medium | Tests | Recovery, wraparound, expiration, and the Java client are not covered |
| IDP-007 | Low | Migrations | `producer_state` and `broker_producer_id_block` were edited into already-shipped V1 files |

---

## IDP-001 — Two uncommitted epoch bumps drop committed batches from the dedup window

**Severity:** High (a fallback seal forgets batches that are still in the log; a later retry appends them again)

**Locations:**

- `components/common/src/producer_state.rs` — `ProducerStateTable::record_committed`, `truncate_from_offset`
- `components/extent-node/src/store/seal.rs` — `handle_seal_commit` calls `truncate_producer_state`
- `components/stream-manager/src/store.rs` — `resolve_committed_offset` truncates the snapshot to the committed end

### Root cause

`prev_epoch_state` stores one previous epoch. Each client bump overwrites that slot with the epoch being left, then starts a new batch list:

```rust
if seq.producer_epoch > entry.producer_epoch {
    let prev_epoch = entry.producer_epoch;
    let prev_batches = std::mem::take(&mut entry.batches);
    entry.prev_epoch_state = if prev_batches.is_empty() {
        None
    } else {
        Some(Box::new((prev_epoch, prev_batches)))
    };
    entry.producer_epoch = seq.producer_epoch;
    entry.push_batch(meta, now_ms);
}
```

`truncate_from_offset` only rolls back that one slot. If the current batches and that slot both end above `committed_end_offset`, the producer entry is removed:

```rust
if entry.batches.is_empty() {
    if let Some(prev) = entry.prev_epoch_state.take() {
        let (prev_epoch, mut prev_batches) = *prev;
        prev_batches.retain(|b| b.end_offset() <= committed_end_offset);
        if !prev_batches.is_empty() {
            entry.producer_epoch = prev_epoch;
            entry.batches = prev_batches;
            return true;
        }
    }
    false
}
```

`encode_snapshot(Some(limit))` uses the same one-slot rollback.

### How it happens

1. Epoch 0 batches are quorum-committed and still inside the 5-batch window.
2. The client bumps to epoch 1 (KIP-360, local epoch increment, sequence 0). The primary accepts the batch and records it before quorum.
3. A late epoch-0 retry returns `INVALID_PRODUCER_EPOCH` (47). The client bumps to epoch 2 and sends sequence 0 again, still before the epoch-1 batch is acked.
4. The primary dies. Fallback seal truncates to the epoch-0 commit point. Epoch 2 is the current list, epoch 1 is `prev_epoch_state`, and both sit above the commit point. Epoch 0 was overwritten and is gone.
5. The new primary has no entry for this producer. A retry of a committed epoch-0 batch with `base_sequence != 0` is `UNKNOWN_PRODUCER_ID`. The client bumps again and resends those records at sequence 0, which is `AcceptNew`.

`epoch_bump_and_truncation_rollback` covers a single bump. It does not cover a second bump before the first one is committed.

### Impact

Failover after two unacked epoch bumps re-appends records that already reached quorum. That is the case this feature is supposed to close. One bump still rolls back correctly.

### Fix

Keep every uncommitted epoch bump on a stack, or keep the last epoch whose batches satisfy `end_offset <= committed_end_offset` and do not replace it with a newer uncommitted epoch. Add a unit test: epoch 0 committed at offsets `[0, 5)`, epoch 1 at `[5, 7)`, epoch 2 at `[7, 9)`, `truncate_from_offset(5)` restores epoch 0 and still dedups the epoch-0 batches.

---

## IDP-002 — An empty or corrupt seal snapshot leaves the previous `producer_state` blob in place

**Severity:** Medium (the next epoch can hydrate a window that does not match the sealed log)

**Locations:**

- `components/common/src/producer_state.rs` — `truncate_producer_state_blob`
- `components/stream-manager/src/store.rs` — `resolve_committed_offset` (`build_primary_resolution` and the secondary-quorum path)
- `components/stream-manager/src/metadata.rs` — `bump_epoch_and_seal_allocate`, `seal_epoch_only`

### Root cause

`truncate_producer_state_blob` returns `None` for an empty input, a CRC or decode failure (`decode_snapshot(blob).ok()?`), and a table that truncates to zero batches.

Both resolution paths collapse that into "no snapshot":

```rust
// primary fast path
let producer_state = reply.producer_state.as_deref().and_then(|b| {
    common::producer_state::truncate_producer_state_blob(b, reply.end_offset)
});

// secondary quorum path
let producer_state = secondary_ps_candidates
    .into_iter()
    .filter(|(eo, _)| *eo >= committed)
    .max_by_key(|(eo, _)| *eo)
    .and_then(|(_, ps)| {
        common::producer_state::truncate_producer_state_blob(&ps, committed)
    });
```

The epoch bump writes the column only when that `Option` is `Some`:

```rust
if let Some(blob) = producer_state {
    let truncated =
        common::producer_state::truncate_producer_state_blob(blob, effective_end_offset);
    sqlx::query("UPDATE stream SET producer_state = ? WHERE stream_id = ?")
        .bind(truncated.as_deref())
        .bind(stream_id.0)
        // ...
}
```

`seal_epoch_only` has the same `if let Some(blob)` guard. A `Some` blob that truncates to empty does bind `NULL`. The resolution layer never passes that blob through: empty, corrupt, and "no replica sent state" are all `None`, and the `UPDATE` is skipped.

`get_stream_epoch_bootstrap` then loads whatever was checkpointed at the last extent rollover.

### Impact

A seal whose live window is entirely above the committed offset, or whose snapshot fails CRC, reuses an older 5-batch window. The new primary dedups against sequences and offsets that are not the tail of the sealed log. The next produce is `OUT_OF_ORDER_SEQUENCE_NUMBER`, or it is accepted as the next batch and the records are appended again.

A replica that sent no snapshot should be a different case from a snapshot that truncates to empty. Only the first one should preserve the previous checkpoint.

### Fix

Distinguish missing, empty, and corrupt. Persist `NULL` when a snapshot was present and truncation removes every batch. Fail the seal when the blob does not decode. Add a store test where the only candidate snapshot truncates to empty and the following `RegisterExtent` carries no batches.

---

## IDP-003 — A corrupt snapshot is logged and the new epoch comes up with an empty table

**Severity:** Medium (idempotence is off for the epoch, and registration still succeeds)

**Locations:**

- `components/extent-node/src/stream.rs` — `Stream::load_producer_state_snapshot`
- `components/extent-node/src/store/register.rs` — `handle_register_extent` (loads only when `!existed_at_same_epoch`)

### Root cause

Decode failure does not fail the RPC:

```rust
match crate::producer_state::ProducerStateTable::decode_snapshot(bytes) {
    Ok(table) => {
        *self.producer_state.lock() = table;
    }
    Err(e) => {
        log::warn!(
            "failed to decode producer_state snapshot for stream {}: {e}",
            self.id
        );
    }
}
```

The stream is left with the empty table it was created with. `RegisterExtent` still returns success, and `primary_ready` can flip.

### Impact

Every retry of a committed batch looks like a new producer (`base_sequence == 0`) or `UNKNOWN_PRODUCER_ID` (`base_sequence != 0`). The first of those appends the records again. A same-epoch `RegisterExtent` retry will not load a later good snapshot, because `existed_at_same_epoch` skips hydration.

### Fix

Return `RegisterExtent` failure on decode error so Stream Manager does not mark the epoch ready. Add a unit test with a flipped CRC byte.

---

## IDP-004 — Multi-entry duplicate replies assume a contiguous offset range, and the split path can commit a prefix then fail the batch

**Severity:** Medium (a multi-batch produce can report offsets the log does not have, or persist a prefix and return a fatal error)

**Locations:**

- `components/common/src/producer_state.rs` — `ProducerStateTable::plan_batch`
- `components/extent-node/src/store/append.rs` — `do_append_raw_batch_and_respond`, `append_split_raw_batch`

### Root cause

`plan_batch` treats every leading duplicate as one contiguous range. It records the first duplicate's `base_offset` and adds spans. It never checks that the next duplicate starts at `first_base_offset + span_so_far`:

```rust
if dup_count == 0 {
    first_dup_base_offset = meta.base_offset;
}
last_dup_offset = last_dup_offset.max(meta.last_offset());
dup_span = dup_span.saturating_add(meta.offset_span);
```

`AllDuplicate` / `PrefixDuplicate` then build `AppendBatchAck` as `[first_base_offset, first_base_offset + total_span)`. Another producer can write between two batches of this producer, so those batches are not adjacent in the log. The produce response still describes one contiguous range. The broker publishes that base offset to the client.

`append_split_raw_batch` has a second hole. It is used when a multi-entry batch does not fit in the active extent (`entry_count > 1`). Each entry is appended and recorded before the next one runs:

```rust
match stream.try_append_active(rec.clone(), span, effective_ts) {
    Ok((res, eid)) => {
        if seq.is_enabled() {
            stream.record_producer_committed(
                seq,
                res.offset.0,
                res.offset_span,
                res.timestamp_ms,
                now_ms,
                self.producer_id_expiration_ms,
            );
        }
        // ...
    }
}
```

A later `StorageError` other than a single `ExtentFull` retry returns `AppendAckError` for the whole batch. `InternalError` becomes Kafka `UNKNOWN_SERVER_ERROR` (-1). The Java producer does not retry that. The prefix is already in the log and in `ProducerStateTable`.

One record batch per partition, which is what the Java producer and librdkafka send, does not exercise either path. `handle_append_batch_inner` is also uninvolved: the RPC server only coalesces `VariableHeader::Append`, and idempotent produces are `AppendBatch`.

### Impact

A produce that contains several record batches can complete with a base offset and span that do not match the bytes a consumer reads. A split that fails on the second entry reports failure for data that was stored. A later application-level retry, using a new sequence after an epoch bump, appends that prefix again.

### Fix

Reject a duplicate prefix unless each duplicate's `base_offset` equals the running end of the previous one. On the split path, either append the suffix as its own successful range, or roll the recorded prefix out of `ProducerStateTable` before returning the error. Add a case where producer B writes between two batches of producer A, and a case where the second entry of a split returns `InternalError` and the first entry is not left committed under the failed batch's sequence.

---

## IDP-005 — The SST meta block is written and never loaded

**Severity:** Low (MySQL is the failover source of truth; a cold object does not carry a usable dedup window)

**Locations:**

- `components/extent-node/src/s3_codec.rs` — `ExtentFlushSnapshot::encode` writes `producer_state` into `meta_block_handle`
- `components/extent-node/src/s3_flusher.rs` — passes `encode_producer_state_snapshot` into the flush
- `components/extent-node/src/s3_reader.rs` — footer validation accepts a non-empty meta handle and does not decode it

### Root cause

The flush path stores the CRC-protected snapshot in the reserved meta block. No reader copies those bytes into `ProducerStateTable`. Epoch handoff uses `stream.producer_state` from MySQL, which IDP-002 can leave stale, and which a restore that only has SST objects does not have.

### Impact

The design note calls the meta block self-contained cold metadata. After a flush, the object contains the window and nothing applies it. Rebuilding a primary from S3 alone accepts the next idempotent retry as new data.

### Fix

On cold open, decode the meta block and pass it through the same truncation used at seal (`end_offset` of that object). Ignore a missing handle. Fail the open on a bad CRC if the handle is present. Round-trip it in the S3 codec tests.

---

## IDP-006 — Recovery, wraparound, expiration, and the Java client are not covered

**Severity:** Medium (the commit message claims checks the tree does not contain)

**Locations:**

- `components/common/src/producer_state.rs` — unit tests
- `components/extent-node/src/store/tests.rs` — `idempotent_append_batch_dedup_prefix_strip_atomic_reject_and_seal_handoff`, `idempotent_rf2_duplicate_ack_gates_on_quorum_watermark`
- `tests/kafka_integration/idempotent_producer.rs`
- `tests/kafka_integration/consumer_groups.rs` — VIP produce, RF=1

### What is covered

- Table: 5-batch eviction, one epoch-bump rollback, `i32::MAX → 0`, batch plan, snapshot CRC.
- Extent node: atomic rejection, prefix strip on a contiguous batch, RF=1 seal handoff, RF=2 duplicate ack waiting for the watermark.
- Integration: `InitProducerId` v0–v5, transactional rejection, cross-broker retry of an already-acked batch (same base offset and log-append time), errors 45 / 47 / 59 with `log_start_offset >= 0`, an injected epoch-1 sequence-0 produce, primary isolation, fetch of `0..14` with no extra records, and a default confluent-kafka producer. VIP mode retries sequence 0 and 1 across pods at RF=1.

### What the design note lists and the tests do not do

- A client-driven epoch bump. The integration test writes epoch 1, sequence 0 itself. It does not show librdkafka or the Java client recovering from 45, 47, or 59.
- Sequence wrap through `Produce`.
- `producer_id_expiration_ms` and the 65,536-producer cap.
- Two epoch bumps and a seal that must still dedup the last committed epoch (IDP-001).
- A truncate-to-empty snapshot clearing `stream.producer_state` (IDP-002).
- A corrupt snapshot failing `RegisterExtent` (IDP-003).
- S3 meta-block round trip (IDP-005).
- Broker process crash mid-produce. Cross-broker retry is of a batch that already returned success.
- The unmodified `kafka-clients` 3.7.1, 4.3.1, and 4.4.0 runs named in the commit message. Those runs are not in the tree.

`DUPLICATE_SEQUENCE_NUMBER` (46) is defined in `error_codes.rs` and never returned. Success with the original base offset is what the Java producer and librdkafka complete on. Keep that behavior and drop the unused code, or test a client that requires 46.

### Fix

Add the IDP-001..004 cases as unit tests first. Extend the integration test so a real producer, after `OUT_OF_ORDER_SEQUENCE_NUMBER`, bumps its epoch and the following fetch still has one copy of each record. Check in the Java client program, or stop citing it from the commit and the design note.

---

## IDP-007 — `producer_state` and `broker_producer_id_block` were edited into already-shipped V1 files

**Severity:** Low (fresh databases migrate; databases that already applied the previous V1 refuse to start)

**Locations:**

- `components/stream-manager/migrations/V1__initial_schema.sql` — `stream.producer_state MEDIUMBLOB NULL`
- `components/broker-core/migrations/V1__broker_initial_schema.sql` — `broker_producer_id_block`
- `components/stream-manager/src/metadata.rs` — Refinery runner
- `components/broker-core/src/metadata.rs` — Refinery runner

### Root cause

These repositories have a single migration each. Refinery records a checksum in `refinery_schema_history` / `broker_schema_history`. Changing V1 after it has been applied fails the next startup with a checksum mismatch. `ProducerIdAllocator` can insert the block row if it is missing, but nothing adds `stream.producer_state` to an old `stream` table.

### Impact

Any database created before this commit does not pick up the column or the block table through `migrate()`. Seal handoff cannot store producer state, and `InitProducerId` fails until the broker schema is repaired by hand.

### Fix

Leave V1 as it was on the previous release and add `V2__producer_state.sql` / `V2__broker_producer_id_block.sql`. On a database that has not shipped, rewriting V1 is enough if no environment has applied the old checksum.
