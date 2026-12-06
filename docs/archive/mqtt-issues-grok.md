# Review: Stateless Unified MQTT Broker

Commits reviewed (since `6da3ace54a23e618eedd60f47627a1af49884f76`):

- `36e9fb248558c921023ed4246c760df9a413d1ea` — docs(plan): add stateless unified MQTT broker design specification
- `b3d8278e546e3507d4975824aca20bc08a5a79f8` — feat(mqtt): implement stateless unified MQTT 3.1.1/5.0 broker over LakeStream

Scope: `components/protocol-mqtt`, `components/kv-store`, `AdaptiveTrieGeneralization` / `PublishRouter` / `BrokerMesh` / `ClusterSubRouter` in `components/broker-core`, the Kafka `Produce` hook, `src/bin/lake-broker.rs`, and `tests/mqtt`. Design note: `docs/plan/unified-broker-mqtt.md`.

The codec, `$`-prefix isolation, and the MySQL `FOR UPDATE` generalization path match the design. Cluster routing and live delivery can drop or mis-deliver QoS 1. Do not treat cross-broker QoS 1 as durable until MQTT-002 through MQTT-004 are fixed. `BrokerMesh` has no peer authentication; that is accepted because `lake-broker` runs on a trusted network.

Reviewed by reading `36e9fb2..b3d8278`. The suites cited in the commit message were not re-run.

## What holds up

- The MQTT codec rejects truncated frames, reserved-flag violations, and packets above `mqtt_max_packet_bytes` before the body is buffered. Remaining-length varints stop at 4 bytes. Unit tests cover malformed input.
- `TopicFilter`, `ClusterSubRouter`, `LocalSubTrie`, and `AdaptiveTrieGeneralization` keep `$` topics off filters whose first level is `+` or `#`. `dollar_namespace_isolation_enforced` locks the ATG case in.
- ATG cold path locks the parent with `SELECT ... FOR UPDATE`, prefers an existing exact branch, and commits the threshold exact child in the same transaction as `is_generalized = 1` and the `GeneralizedWildcard` branch. The in-memory model test checks exact-before-generalized ordering.
- Session takeover increments `session_epoch` on `sess/lease/{client_id}` inside a `KvTransaction`. Will fire and cursor flush both refuse a mismatched epoch.
- Retained overwrites delete the previous chunked payload. TiKV `try_one_pc()` falls back to 2PC when the prewrite spans more than one region (`tikv-client` 0.4 clears the flag when `response.len() != 1`).
- The commit message reports `cargo test --test mqtt` (5) and `cargo test --test kafka` (11). Those cover the rumqttc happy path across two brokers. They do not cover a full delivery channel, a stale incarnation, `no_local`, or the produce stream-id retry.

## Accepted assumptions

- `BrokerMesh` accepts any TCP connection and trusts the `broker_id` inside the frame. That is not treated as a defect. Deployment assumes the mesh port is reachable only by `lake-broker` processes on a trusted network.

## Summary

| ID | Severity | Area | Title |
|----|----------|------|-------|
| MQTT-002 | High | ClusterSubRouter | A different incarnation always replaces the live route set |
| MQTT-003 | High | Sub routes | A dropped delta or failed KV checkpoint is then written back as truth |
| MQTT-004 | High | StreamTailer | QoS 1/2 delivery is dropped after the offset is marked seen |
| MQTT-005 | Medium | CONNECT | Username and password are accepted and never checked |
| MQTT-006 | Medium | MQTT v5 | `no_local` and the client's Receive Maximum are stored and not applied |
| MQTT-007 | Medium | Kafka Produce | Stream-recreation retry wakes MQTT on the old stream id |
| MQTT-008 | Medium | Will | The will record is deleted before publish, and old chunks are orphaned |
| MQTT-009 | Medium | QoS 2 / retain | A failed dedup marker still returns success, and retain is stored before the append |
| MQTT-010 | Medium | Cursors / retained | A second subscription rewinds the shared stream cursor; `#` retained scans stop at 10,000 |

---

## MQTT-002 — A different incarnation always replaces the live route set

**Severity:** High (a late delta from the previous process wipes the current broker's filters)

**Locations:**

- `components/broker-core/src/sub_router.rs` — `RouterState::add_filter`, `replace_broker_routes`
- `components/broker-core/src/cluster.rs` — `generate_incarnation_id`
- `components/broker-core/src/lib.rs` — digest mismatch calls `replace_broker_routes`

### Root cause

`add_filter` treats inequality as "this incarnation is newer":

```rust
if self
    .latest_incarnation
    .get(&broker_id)
    .is_some_and(|&inc| inc != incarnation_id)
{
    let stale_inc = self.latest_incarnation[&broker_id];
    self.purge_broker_incarnation(broker_id, stale_inc);
}
self.latest_incarnation.insert(broker_id, incarnation_id);
```

The comment says this clears a stale incarnation. The comparison is `!=`, so an older id wins too. Ids are not ordered. A restart draws a new value from time XOR random:

```rust
fn generate_incarnation_id() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let rand_bits = Uuid::new_v4().as_u128() as u64;
    (nanos ^ rand_bits).max(1)
}
```

`replace_broker_routes` purges the named incarnation and then calls `add_filter`. A digest for an incarnation that is not the registry's current one still enters `add_filter` and purges whatever is latest.

### How it happens

1. Broker 2 is live at incarnation `A` and has published `sensors/#`.
2. Broker 2 restarts at incarnation `B`. Peers install `B`'s deltas.
3. A `SubRouteDelta` or `SubRouteDigest` still in the old TCP buffer arrives with incarnation `A`.
4. `A != B`, so the peer deletes every filter installed for `B` and installs `A`'s set.
5. The next digest mismatch reloads KV for `A` and repeats the purge.

### Impact

After a broker restart, cross-broker MQTT delivery follows a dead process's routes. Subscribers on the new process stop receiving remote publishes until some later delta happens to use `B` again.

### Fix

Accept route updates only when `(broker_id, incarnation_id)` equals the pair currently in `BrokerRegistry`. Ignore every other incarnation. Do not infer freshness from the numeric id. Add a unit test where a delta with a smaller incarnation arrives after a larger one and the live filter set is unchanged.

---

## MQTT-003 — A dropped delta or failed KV checkpoint is then written back as truth

**Severity:** High (one lost update permanently removes a filter from every other broker)

**Locations:**

- `components/protocol-mqtt/src/sub_trie.rs` — `flush_kv_route_deltas`
- `components/broker-core/src/mesh.rs` — `PeerSenderPool::try_send` (queue cap 4096)
- `components/broker-core/src/lib.rs` — `spawn_mesh_control_loop` digest branch

### Root cause

Subscribe broadcasts `SubRouteDelta` immediately, then queues the same filter for a 5 ms KV put. Both sides drop errors.

The checkpoint takes the pending vectors and does not put them back on failure:

```rust
let _ = self.ctx.kv.write_batch(ops).await;
```

Mesh sends are non-blocking:

```rust
fn try_send(&self, frame: Bytes) {
    let idx = self.rr.fetch_add(1, Ordering::Relaxed) % self.shards.len();
    let _ = self.shards[idx].try_send(frame);
}
```

Anti-entropy sends a CRC of the owner's in-memory set. On mismatch the peer does not ask the owner for the set. It scans KV and replaces memory:

```rust
if local_crc != crc32 {
    // scan broker_route_kv_prefix
    ctx.sub_router.replace_broker_routes(broker_id, incarnation_id, &filters);
}
```

`replace_broker_routes` purges the incarnation first, so a short KV scan overwrites a richer in-memory trie.

### How it happens

1. Client subscribes. The owner's `LocalSubTrie` refcount becomes 1. The mesh delta is `try_send`'d and dropped because the peer queue is full. The KV batch fails (conflict, timeout) and is discarded.
2. Five seconds later the owner's digest CRC includes the filter. The peer's CRC does not. The peer loads KV, which is missing the key, and `replace_broker_routes` installs the empty set.
3. The owner still has the filter in RAM, so every later digest mismatches, and every reload writes the same hole back. Nothing re-sends the full filter list.

A delta that did arrive is also undone later if KV never got the key and any subsequent digest mismatches.

### Impact

A broker can believe it is subscribed cluster-wide while every peer has dropped the filter. Remote MQTT and Kafka-to-MQTT fan-out skip that broker. Local delivery on the owner still works, so the gap shows up only across nodes.

### Fix

On KV write failure, push the batch back onto `pending_kv_adds` / `pending_kv_removes`. Treat mesh route messages as reliable (retry until ack, or sequence gaps that trigger a full resync from the owner, not from KV). Apply a digest repair only when the KV scan's CRC matches the digest. Add a test where `write_batch` fails once and the peer still converges.

---

## MQTT-004 — QoS 1/2 delivery is dropped after the offset is marked seen

**Severity:** High (a slow subscriber loses publishes for the life of the connection; a clean session loses them for good)

**Locations:**

- `components/protocol-mqtt/src/tailer.rs` — `fanout_record_batch`, `StreamOffsetWindow::mark_if_unseen`
- `components/protocol-mqtt/src/sub_trie.rs` — `fanout_local`, `deliver_shared_local`
- `components/protocol-mqtt/src/session.rs` — `DELIVERY_CHANNEL_CAP = 2048`
- `components/broker-core/src/publish.rs` — `MeshMsg::SharedDeliver` for every QoS

### Root cause

The tailer records the log offset before the session accepts the message:

```rust
let is_new = {
    let mut map = self.stream_windows.lock();
    map.entry(stream_id).or_default().mark_if_unseen(abs_offset)
};
if !is_new {
    continue;
}
self.local_subs.fanout_local(&topic, payload, &meta, Some((stream_id, abs_offset)), None);
```

`fanout_local` and `deliver_shared_local` both use `try_send` and ignore a full channel:

```rust
let _ = m.sub.tx.try_send(delivery);
```

`mark_if_unseen` also slides a hard floor:

```rust
if offset > self.max_seen {
    self.max_seen = offset;
    let new_floor = self.max_seen.saturating_sub(OFFSET_WINDOW_SPAN); // 8192
    if new_floor > self.floor {
        self.floor = new_floor;
        // offsets below floor return false forever
    }
}
```

Shared delivery never participates in this log. `publish_mqtt` emits `SharedDeliver` with the raw payload for every QoS, and `deliver_shared_local` sets `stream_origin: None`. `restore_persistent_session` skips filters that parse as `$share/...`, so reconnect does not replay them.

### How it happens

1. A QoS 1 publish is appended and `StreamAdvance` arrives.
2. The subscriber's 2048-slot channel is full. `try_send` fails. The global window already contains the offset.
3. A later advance for the same offset returns at `range_all_seen` / `mark_if_unseen` and is not tried again.
4. The cursor moves only on `PUBACK`, so this publish is not acked. A persistent session can still read it from the log on reconnect (`replay_stream_for_session` does not consult the global window). A clean session (`session_expiry_secs == 0`) has no cursor and no replay.

On a generalized ATG stream, broker A's advance at offset `N+9000` can arrive before broker B's advance at `N`. The floor jumps, and `N` is discarded for every local subscriber.

### Impact

Connected QoS 1/2 clients miss messages while they are online whenever the session task falls behind. Shared QoS 1/2 is at-most-once even when the channel accepts the send: there is no cursor, no inflight record tied to a stream offset, and no offline catch-up. That is weaker than the design's "rendezvous-coordinated QoS 1/2".

### Fix

Mark the offset seen only after `send` succeeds (await the channel, or leave the offset unmarked when `try_send` fails). Apply backpressure to `StreamAdvance` instead of dropping. Keep the dedup window for duplicates, and do not advance `floor` over offsets that were never delivered. For `$share`, persist the handoff (or the stream cursor of the chosen member) before `PUBACK` to the publisher, and replay on reconnect. Add a test that fills `DELIVERY_CHANNEL_CAP` and still observes one QoS 1 delivery after the consumer catches up.

---

## MQTT-005 — Username and password are accepted and never checked

**Severity:** Medium (clients that send credentials still receive CONNACK success; the broker is anonymous)

**Locations:**

- `components/protocol-mqtt/src/codec/decode.rs` — `decode_connect` reads `username` and `password`
- `components/protocol-mqtt/src/session.rs` — `serve_mqtt_connection` builds CONNACK after the lease, with `reason_code: SUCCESS`
- `components/protocol-mqtt/src/session/lifecycle.rs` — `acquire_session_lease` does not take the credentials

### Root cause

The codec stores the fields on `ConnectPacket`. The session actor never reads `connect.username` or `connect.password`. Lease acquisition and CONNACK depend only on the client id and `clean_start`.

MQTT 3.1.1 also requires the password flag to be 0 when the username flag is 0. `decode_connect` accepts that combination for v3.1.1.

### How it happens

1. A client connects with username `device` and password `secret`.
2. The broker assigns the session lease and returns success.
3. Any other client that presents the same client id takes the session over (epoch bump plus `KickSession`).

### Impact

Operators who point existing clients at this broker, with usernames already configured, get a silent open broker. Client-id takeover is the only access control.

### Fix

Until an authenticator exists, reject CONNECT packets that set the username or password flag with a CONNACK of "not authorized" / `0x05` (v3.1.1) or `0x87` (v5), and document anonymous mode. When auth is added, check it before `acquire_session_lease`. Reject v3.1.1 CONNECT when the password flag is set and the username flag is clear.

---

## MQTT-006 — `no_local` and the client's Receive Maximum are stored and not applied

**Severity:** Medium (MQTT 5 subscribers receive their own publishes; a client that asks for Receive Maximum 1 is sent an unbounded inflight window)

**Locations:**

- `components/protocol-mqtt/src/sub_trie.rs` — `fanout_local` (`all_no_local` check)
- `components/protocol-mqtt/src/tailer.rs` — `fanout_local(..., None)` and `DirectPublish` dispatch
- `components/protocol-mqtt/src/session.rs` — `SessionState` has no client receive-maximum field; CONNACK advertises the server maximum only
- `components/protocol-mqtt/src/session/handlers.rs` — `send_outbound_delivery` allocates a packet id with no inflight cap

### Root cause

`no_local` is copied onto `LocalSubscriber` and honored only when the fan-out passes the publisher's client id:

```rust
if m.all_no_local
    && publisher_client_id.is_some_and(|pub_cid| pub_cid == m.sub.client_id)
{
    continue;
}
```

Every call site passes `None`: `DirectPublish` handling, `fanout_record_batch`, and `deliver_shared_local`.

`ConnectPacket.receive_maximum` is decoded (0 is rejected) and then dropped. `send_outbound_delivery` inserts into `inflight_out` until `alloc_packet_id` wraps. The advertised server `receive_maximum` (default `65535`) limits how many publishes the client may have in flight toward the server; the client's own property limits the other direction.

### How it happens

1. A v5 client subscribes to `sensors/#` with `no_local = 1` and `receive_maximum = 1`.
2. It publishes `sensors/temp` at QoS 1. The tailer fans that record back to the same client.
3. The server keeps sending QoS 1 publishes while `inflight_out` grows. A conforming client disconnects with `RECEIVE_MAXIMUM_EXCEEDED` (`0x93`).

### Impact

Shared-subscription and bridge clients that set `no_local` loop their own traffic. Clients with a small receive maximum cannot stay connected under fan-out.

### Fix

Thread the publishing client id through `MqttPublishInput`, `DirectPublish`, and `fanout_local`. Skip delivery when every matching sub has `no_local` and the ids match. Store the peer's `receive_maximum` on `SessionState` and stop reading from the delivery channel while unacked QoS 1/2 publishes are at that cap. Add a v5 integration test for both.

---

## MQTT-007 — Stream-recreation retry wakes MQTT on the old stream id

**Severity:** Medium (the Kafka batch is durable on the new stream, and MQTT subscribers are pointed at the deleted one)

**Locations:**

- `components/protocol-kafka/src/handlers/produce.rs` — `execute_prepared_partition`
- `components/broker-core/src/publish.rs` — `PublishRouter::on_kafka_produce`

### Root cause

On `StorageError::UnknownStream` the handler invalidates the catalog and appends to `fresh_sid`. The success arm always notifies with the original id captured before the retry:

```rust
if let Ok(Some(fresh_topic)) = ctx.catalog.get_topic_fresh(&topic.name).await
    && let Some(fresh_sid) = fresh_topic.stream_id_for_partition(partition_index)
    && fresh_sid != stream_id
{
    append_res = ctx
        .log_manager
        .append_record_batches(fresh_sid, fresh_topic.timestamp_type, batches)
        .await;
}

match append_res {
    Ok(res) => {
        ctx.publish_router.on_kafka_produce(
            &topic.name,
            stream_id, // not fresh_sid
            res.base_offset as u64,
            res.next_offset as u64,
        );
```

`on_kafka_produce` emits `StreamAdvance { stream_id, base_offset, next_offset }`. The tailer reads that stream.

### How it happens

1. Broker A deletes and recreates a topic. Broker B still has the old `stream_id` cached.
2. A produce on B gets `UnknownStream`, retries, and commits on `fresh_sid` at base offset 0.
3. MQTT subscribers with a matching filter receive `StreamAdvance` for the old stream id and the new batch's offsets.
4. The read against the deleted stream fails or returns unrelated bytes. The records on `fresh_sid` have no advance, so live subscribers do not wake.

### Impact

Kafka-to-MQTT delivery misses the produce that hit the recreate path. Kafka clients still get a successful `ProduceResponse` for `fresh_sid`. The window is the catalog TTL plus one in-flight produce, which is the case KB-004 added the retry for.

### Fix

Remember the stream id that the successful append used (`fresh_sid` when the retry ran, otherwise `stream_id`) and pass that to `on_kafka_produce`. Add a test that deletes the stream, produces once, and observes the MQTT payload.

---

## MQTT-008 — The will record is deleted before publish, and old chunks are orphaned

**Severity:** Medium (a failed publish or a crash drops the will; large will payloads leak in TiKV)

**Locations:**

- `components/protocol-mqtt/src/will.rs` — `fire_will_if_epoch_matches`, `sweep_due_wills`, `dispatch_will_record`
- `components/protocol-mqtt/src/session/lifecycle.rs` — `acquire_session_lease`, `cleanup_disconnect`
- `components/protocol-mqtt/src/retained.rs` — `put_or_delete` (the path that does delete old chunks)

### Root cause

Firing commits the delete, then publishes:

```rust
txn.delete(&will_key).await?;
match txn.commit().await {
    Ok(()) => {
        self.dispatch_will_record(will).await?;
        return Ok(true);
    }
    // ...
}
```

`dispatch_will_record` loads the payload, deletes chunks, and calls `publish_mqtt`. If that returns an error, the will key is already gone. `sweep_due_wills` deletes the scheduler key even when fire fails:

```rust
let _ = self.fire_will_if_epoch_matches(client_id, expected_epoch).await;
let _ = self.ctx.kv.delete(&due_key).await;
```

`acquire_session_lease` `put`s a new `WillRecord` or deletes the key. It never calls `delete_chunked_payload` on the previous `PayloadRef`. `RetainedStore::put_or_delete` does that cleanup. `put_chunked_payload` also writes chunks before the lease transaction commits, so a failed lease leaves the new chunks behind with no metadata pointing at them.

`sweep_expired_sessions` calls `purge_session_keys`, which deletes `will/data` without publishing. A delayed will whose due key was lost, or whose delay was capped to session expiry and lost the race with GC, is discarded.

### How it happens

1. Client connects with a 200 KiB will. Chunks are written under `will/chunk/`. The lease txn stores `will/data`.
2. The client reconnects with a new will, or with no will. The old chunk keys are not in the delete batch.
3. The TCP session drops. `fire_will_if_epoch_matches` removes `will/data` and then `publish_mqtt` fails (ATG provision, append, KV). The sweeper removes `will/due/...`. Nothing retries the publish.

### Impact

Last-will delivery is best-effort after the delete. Operators see sessions end with no will publish and a growing `will/chunk/` prefix. Payloads above 64 KiB are the ones that leak; inline wills only lose the metadata row.

### Fix

Publish first only if the will row is still fenced, or write a `will/firing/{client_id}` marker in the same transaction as the delete and retry dispatch from that marker. Delete the due key only after `dispatch_will_record` returns `Ok`. On lease update, `delete_chunked_payload` for the previous ref inside the same transaction that replaces `will/data`. Session-expiry GC should fire a will whose delay has not been published, matching MQTT 5 (publish at session expiry if the delay has not elapsed).

---

## MQTT-009 — A failed dedup marker still returns success, and retain is stored before the append

**Severity:** Medium (QoS 2 retry appends a second copy; a rejected publish still changes the retained message)

**Locations:**

- `components/protocol-mqtt/src/session/handlers.rs` — `Packet::Publish` arm
- `components/broker-core/src/publish.rs` — `publish_mqtt` returns after the canonical append

### Root cause

QoS 2 checks the marker, appends, then ignores the marker write:

```rust
let already_stored = rt.ctx.kv.get(&q2_key).await.ok().flatten().is_some();
let rc = if already_stored {
    reason::SUCCESS
} else {
    match rt.ctx.publish_router.publish_mqtt(...).await {
        Ok(outcome) => {
            let _ = rt.ctx.kv.put(q2_key, marker.encode()).await;
            reason::SUCCESS
        }
        Err(e) => reason::UNSPECIFIED_ERROR,
    }
};
```

A `get` error is treated as "not stored" (`.ok().flatten()`), so a KV blip also takes the publish path. The marker put is not in a transaction with the append. The session task is single-threaded, so two PUBLISHes are not concurrent, but a retry after a failed put is.

Retain runs before the QoS match, for every QoS including a publish that later returns an error `PUBACK`:

```rust
if p.retain && let Err(e) = rt.retained.put_or_delete(&p.topic, p.payload.clone(), meta.clone()).await {
    warn!(...);
}
```

Empty payload deletes the retained message even when the subsequent append fails.

### How it happens

1. QoS 2 PUBLISH appends to the ATG or Kafka stream. `kv.put` of `sess/qos2_in/{client}/{packet_id}` fails. The server still sends `PUBREC` with success.
2. The client retransmits the same packet id. `get` finds no marker. `publish_mqtt` appends a second record. Subscribers see both.
3. Separately, a QoS 1 PUBLISH with `retain = 1` stores the retained value, then the append fails and the client receives `PUBACK` `0x80`. New subscribers still get the retained payload the server just rejected.

### Impact

QoS 2 exactly-once does not hold across a KV error on the marker. Retain does not follow the accept/reject result of the publish.

### Fix

Write the QoS 2 marker in the same transactional batch as any KV side effects, and send success `PUBREC` only after that commit. On marker failure, send `UNSPECIFIED_ERROR` and do not treat the packet id as done. Store or delete the retained message only after `publish_mqtt` returns `Ok` (QoS 0 can stay best-effort, and should still match a local accept). Add a test that fails the marker put and expects a single log record after the client retry.

---

## MQTT-010 — A second subscription rewinds the shared stream cursor; `#` retained scans stop at 10,000

**Severity:** Medium (reconnect replays a span that was already delivered, or a wildcard subscribe misses retained messages past the cap)

**Locations:**

- `components/protocol-mqtt/src/session/handlers.rs` — `handle_subscribe` cursor puts
- `components/protocol-mqtt/src/session/lifecycle.rs` — `record_cursor_advance`, `flush_pending_cursors`
- `components/protocol-mqtt/src/retained.rs` — `scan_prefix_hash`, `query_plus_wildcard` (`scan_prefix(..., 10_000)`)
- `components/protocol-mqtt/src/tailer.rs` — `replay_stream_for_session` starts at the stored cursor

### Root cause

On a new persistent filter the handler writes every overlapping stream's cursor to the current high watermark, including ATG streams shared with filters the client already has:

```rust
for (sid, _) in streams {
    if let Ok((_, hwm)) = rt.ctx.log_manager.partition_bounds(sid).await {
        kv_ops.push(KvWriteOp::Put {
            key: rt.ks.session_cursor(&state.client_id, sid),
            value: CursorState { ack_offset: hwm.max(0) as u64, updated_at_ms: now_ms }.encode(),
        });
    }
}
```

There is one cursor key per `(client_id, stream_id)`, not per filter. A later `PUBACK` goes through `pending_cursors`, which starts at 0 for that stream in this process and flushes `ack_offset` whenever `next_offset` is greater than the in-memory pending value. That flush can store an offset below the high watermark just written.

`#` retained lookup uses a single prefix scan:

```rust
let pairs = self.ctx.kv.scan_prefix(&prefix, 10_000).await?;
```

The `+` path scans the same cap only when the RAM index is empty. Neither loop continues from the last key.

### How it happens

1. A persistent session is subscribed to `sensors/dev-1/temp` on generalized stream `S`, cursor at offset 40, with an unacked publish at offset 40.
2. It subscribes to `sensors/dev-2/temp`, which resolves to the same `S`. The cursor becomes the high watermark, for example 1000.
3. `PUBACK` for offset 40 flushes cursor 41.
4. Reconnect replays `[41, hwm)`. The client receives duplicates of everything in between.
5. Independently, a subscribe to `#` with 10,001 retained topics returns the first 10,000 KV pairs and SUBACK success. The rest are invisible to that client.

### Impact

Generalized streams make the cursor collision normal: many concrete topics share one `StreamId` once a level passes `atg_generalize_thresholds`. Wildcard retained delivery is silently truncated. Both look like success on the wire.

### Fix

Keep the cursor monotonic: write `max(existing, hwm)` only for streams that had no cursor, and never flush a pending ack below the stored cursor. Track per-filter progress inside a shared stream (the replay path already filters with `TopicFilter::matches`) so a new filter does not move an older filter's ack point backward. Page `scan_prefix` until a short page, or maintain the retained index as the source of truth and batch-get in chunks without a 10,000 cutoff. Add a test with two filters on one ATG stream and a `#` retained set larger than the cap.

---

## Test gaps

These are the cases the current `tests/mqtt` suite does not lock in. They correspond to the issues above; they are not a separate defect.

- Broker restart where a delta with the previous incarnation arrives after the new one.
- `write_batch` failure on the route checkpoint, then a digest mismatch.
- Delivery channel at `DELIVERY_CHANNEL_CAP`, then one more QoS 1 publish.
- MQTT 5 `no_local` and `receive_maximum = 1`.
- Produce `UnknownStream` retry with an MQTT subscriber on the recreated topic.
- Will publish error after the will key delete, and a second CONNECT replacing a chunked will.
- QoS 2 `PUBLISH` retry after the marker put fails.
- Two persistent filters sharing one ATG stream, then reconnect.
