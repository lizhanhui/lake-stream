# MQTT QoS 2 Performance Optimization Plan

Analysis and implementation plan for the inbound/outbound QoS 2 publish path in `components/protocol-mqtt`. The primary bottleneck is **sequential KV round-trip amplification** (and single-range `NS_SESSION` hot-spotting for common-prefix ClientIDs), not CPU or record encoding.

## Baseline

From [profiling-mqtt.md](../testing/profiling-mqtt.md), 32-worker persistent 1 KiB publish (`session_expiry_interval = 3600`, **inbound-only, 0 subscribers**):

| Topology & Storage | Workload | ops/s | p50 / p95 / p99 (ms) |
| --- | --- | ---: | --- |
| 3-host `JournalS3` | `B3a` QoS 1 (32w) | 8,205.0 | 3.52 / 6.66 / 11.34 |
| 3-host `JournalS3` | `B3d` QoS 2 (32w) | 3,308.2 | 9.21 / 14.94 / 23.15 |
| 3-host `S3` | `B3a` QoS 1 (32w) | 42,216.6 | 0.72 / 1.19 / 1.67 |
| 3-host `S3` | `B3d` QoS 2 (32w) | 6,091.1 | 5.13 / 6.46 / 6.98 |
| 5-broker `S3` (post-opt, 4-range `NS_SESSION`) | `B3a` QoS 1 (32w) | 81,656.5 | 0.36 / — / 0.62 |
| 5-broker `S3` (post-opt, 4-range `NS_SESSION`) | `B3d` QoS 2 (32w) | 6,712.0 | — / — / max 13.4 |

> **Benchmark scope caveat:** `B3a–B3d` (`examples/mqtt_cluster_bench.rs:564-689`) have **no subscribers** and use persistent sessions (`session_expiry = 3600`). They exercise only the inbound path (`4` KV ops + `1` stream append), and because all worker IDs start with `b3-q2-w`, all 32 workers currently land on a **single `NS_SESSION` range** on one PartitionServer. Outbound optimizations (P1.1, P1.2, P2.1) require an end-to-end QoS 2 pub→sub benchmark (a QoS 2 counterpart to `B2`) to measure.

Part of the gap vs. QoS 1 is the protocol-inherent 4-way handshake (1 extra client RTT), but the server also executes far more sequential KV operations per message.

## Current Cost per QoS 2 Message

### Inbound publish (client -> broker), non-retained

`session/handlers.rs:415-717`:

1. `reserve_qos2_in` — KV write (`Check(b"s")` + `Put(Q)` `Reserved` when `Absent`) — `handlers.rs:437`
2. `publish_router.publish_mqtt` — LakeStream stream append — `handlers.rs:531`
3. `commit_qos2_in` — KV write (`Check(b"s")` + `Put(Q)` `Completed` + stream/offset) — `handlers.rs:554`
4. `PUBREL` -> `delete_qos2_in` — KV GET for row revision (`session_store/inflight.rs:530`) + KV write (`Check(b"s")` + `Delete(Q)`)

Subtotal: **4 KV ops** (3 durable writes + 1 GET) + 1 stream append.

**Retained inbound QoS 2** (`handlers.rs:581-677`, `handlers.rs:1608-1725`) replaces step 3 with `Published` and adds: `prepare_intent` (1 KV `multi_get` in `NS_NORMAL`), `apply_intent` (1 KV write in `NS_NORMAL`), and `complete_qos2_in` (1 KV GET + 1 KV write in `NS_SESSION`) — **+4 KV ops** over non-retained QoS 2 (total **8 KV ops** vs. retained QoS 1's 1 KV write, i.e. +7 KV ops across the full handshake).

### Outbound delivery (broker -> persistent QoS 2 subscriber)

`session/handlers.rs:1428-1583`, `handlers.rs:726-766`, `handlers.rs:939-993`:

1. `PUBLISH` -> `upsert_inflight_out(PublishSent)` — KV write (full payload duplicated into `NS_SESSION`, inline up to `MAX_WAL_FRAME_BYTES = 1 MiB`, then 512 KiB `K` chunks)
2. `PUBREC` -> `upsert_inflight_out(PubrelSent)` — `existing_inflight_chunk_count` KV GET (`session_store/inflight.rs:156`) + KV write
3. `PUBCOMP` -> `delete_inflight_out` — `existing_inflight_chunk_count` KV GET (`session_store/inflight.rs:325`) + KV write

Subtotal: **5 KV ops** (3 durable writes + 2 GETs). (Shared subscriptions add `upsert_share_cursor` on ack.)

**Existing bug on transient outbound QoS 2:** `send_outbound_delivery` (`handlers.rs:1539`) and `complete_outbound_ack` (`handlers.rs:945`) skip KV when `session_expiry_secs == 0 && !is_shared`, but `Packet::PubRec` (`handlers.rs:735-751`) omits this check — performing 2 wasted KV ops (GET + write) and leaking an orphaned `PubrelSent` `I` row per message.

One end-to-end persistent→persistent non-retained QoS 2 message therefore costs **9 sequential KV ops** (6 durable writes + 3 GETs) + 1 stream append. The session loop awaits each handler and each handler awaits every KV op serially (`session.rs:1244`).

---

## Phase 1 — Immediate, Low-Risk Optimizations (Implementing Now)

Ordered by value/effort.

### P1.1. Fix missing transient guard on outbound `PUBREC` (bug fix + win)

Guard `upsert_inflight_out(PubrelSent)` in `Packet::PubRec` with `if state.session_expiry_secs > 0 || is_shared`, matching `send_outbound_delivery` and `complete_outbound_ack`. Also clear in-memory `payload`, `topic`, and `sub_ids` on `PubrelSent` to release RAM immediately.

- **Impact:** Fixes an `NS_SESSION` row leak and removes 2 KV ops (1 GET + 1 write) per outbound QoS 2 message for transient subscribers.

### P1.2. Eliminate GET-before-write on outbound inflight (`PUBREC`, `PUBCOMP`, and QoS 1 `PUBACK`)

`existing_inflight_chunk_count` runs on every `PUBREC`, `PUBCOMP`, and persistent QoS 1 `PUBACK`, even though almost all payloads are inline (`0` chunks).

- Return the exact persisted `chunk_count: u32` from `SessionStore::upsert_inflight_out` (`inflight.rs:148, 206, 288`), propagate it through `MqttStateStore::upsert_inflight_out` (`store.rs:427`), and also return `chunk_count` from `list_inflight_out` (`inflight.rs:25-95`) so restored chunked inflights never leak `K` chunks after reconnect/failover.
- Carry `persisted_chunks: u32` alongside `InflightOut` in `SessionState` (reset to `0` after `PubrelSent` deletes any chunks) and pass `known_chunks: Option<u32>` into `upsert_inflight_out` and `delete_inflight_out` (falling back to `existing_inflight_chunk_count` only when `None`).
- Do **not** guess from `payload.len()`: inline vs. chunked depends on total encoded WAL frame size, and `PubrelSent` strips chunks while keeping the `InflightOut` entry until `PUBCOMP`.
- **Impact:** Saves 2 KV GETs per persistent outbound QoS 2 message and 1 KV GET per persistent outbound QoS 1 message.

### P1.3. Eliminate GET-before-write on inbound QoS 2 markers

`complete_qos2_in`, `update_qos2_retain_intent`, and `delete_qos2_in` currently re-read the `Q` row (`session_store/inflight.rs:441-555`) both to get its KV revision and (for `complete`/`update`) to preserve `stream_id`, `offset`, and `session_epoch`.

- Return the `Q` row revision from `reserve_qos2_in` (`Reserved { rev }` / `AlreadyExists { marker, rev }`), `commit_qos2_in` (`Option<u64>`), `update_qos2_retain_intent` (`Option<u64>`), and `complete_qos2_in` (`Option<u64>`).
- Track `HashMap<u16, InboundQos2Entry>` (storing `(InflightIn, Option<u64>)`) in `SessionState::inbound_qos2_inflight`.
- Pass `known: Option<(InflightIn, u64)>` to `complete_qos2_in` / `update_qos2_retain_intent` and `expected_rev: Option<u64>` to `delete_qos2_in`. On cache hit, issue the revision-fenced `write_batch` directly without a prior GET; on `None` or a stale-revision `Conflict { index: 1 }`, safely fall back to reading the current `Q` row.
- Also restore `KIND_QOS2_IN` rows + revisions in `restore_persistent_session` so post-reconnect `PUBREL` avoids the GET too and `server_receive_maximum` stays accurate across reconnects.
- **Impact:** Saves 1 KV GET per inbound `PUBREL`, 1 KV GET per retained `complete_qos2_in`, and 1 KV GET on append-error rollback.

### P1.4. Skip durable inbound markers for non-persistent sessions

When `state.session_expiry_secs == 0`, session state cannot survive disconnect (and MQTT 5.0 forbids raising expiry from 0 on `DISCONNECT`, enforced by `handlers.rs:71`).

- Keep inbound QoS 2 state strictly in `state.inbound_qos2_inflight` memory and skip all `NS_SESSION` KV reads/writes (`reserve`, `commit`, `delete`).
- Enforce `server_receive_maximum`, v5 `0x91 PACKET_IDENTIFIER_IN_USE` (`dup == 0`), and `PUBREL` `0x92 PACKET_IDENTIFIER_NOT_FOUND` identically in memory.
- **Retained sub-case:** Because a transient session cannot resume a failed QoS 2 handshake across disconnect/crash (v5 error `PUBREC` releases the packet ID; v3.1.1 closes abruptly), transient retained QoS 2 does not need durable `RetainedIntent` / `prepare_intent` / `apply_intent` CAS—call `rt.retained.put_or_delete` directly (matching QoS 1 retained).
- **Fencing note:** Skipping KV removes per-publish `Check(b"s", lease_rev)`, matching QoS 1's fencing model (`kick_rx` + `is_registered_alive()` + `next_owner_check`).
- **Impact:** Removes all 4 KV ops per transient non-retained inbound QoS 2 publish (and 7 of 8 KV ops for transient retained QoS 2).

### P1.5. Trim retained QoS 2 (and QoS 1) hot path

- Gate `topic`/`payload` clones behind `if p.retain` before `publish_mqtt` on **both** QoS 2 (`handlers.rs:527-529`) and QoS 1 (`handlers.rs:351-353`). On QoS 2, `p.properties` is not moved into `publish_mqtt`, so borrow `&p.properties` without cloning it.
- Overlap `rt.retained.prepare_intent` (`NS_NORMAL` read) with `rt.ctx.publish_router.publish_mqtt` (LakeStream append) via `tokio::join!` when `p.retain` is true on persistent QoS 2.
- Inside `complete_qos2_retained`, reuse the `NS_SESSION` `Q` marker revision returned by `commit_qos2_in` (or `update_qos2_retain_intent` / `AlreadyExists`)—**not** `apply_intent`'s `NS_NORMAL` revision—so `complete_qos2_in` skips its GET (via P1.3).
- **Impact:** Cuts 1 sequential read RTT (`prepare_intent`), 1 KV GET (`complete_qos2_in`), and eliminates wasted heap clones on every non-retained QoS 1 and QoS 2 publish.

### P1.6. Hash-prefix `NS_SESSION` `PartitionKey`

`session_partition` (`session_store/keys.rs:18-20`) currently uses raw `client_id` bytes as the `NS_SESSION` `PartitionKey`. Common-prefix ClientIDs (`b3-q2-w*`, `device-*`, `sensor-*`) therefore collapse onto a single KV range and a single PartitionServer WAL (`max_in_flight = 1`), defeating multi-range `NS_SESSION` sharding.

- Prepend a deterministic 2-byte lowercase hex hash prefix (`[0-9a-f]{2}`) to `NS_SESSION` partition keys (`session_store/keys.rs`), and decode `client_id` via `parse_session_partition_client_id` in `will/background/audit.rs` (the only full-namespace scan of `NS_SESSION`).
- Align range split keys in `examples/mqtt_cluster_bench.rs` (`"55"` / `"aa"` for 3-host; `"4"` / `"8"` / `"c"` already split `00..ff` into 4 exact quarters on 5-host) and `examples/mqtt_session_bench.rs` (`"8"` for 2-host).
- **Impact:** Unlocks linear horizontal scaling across all `NS_SESSION` ranges/PartitionServers for persistent QoS 2 workloads with real-world ClientID prefixes (including `B3c`/`B3d`).

---

## Phase 2 — Larger Architectural Optimizations

### P2.1. Stream-reference outbound inflight for QoS 1 payloads

`InflightOut` duplicates the full payload into `NS_SESSION` even when the record is already durable in LakeStream at `(stream_id, offset)`. Replacing **QoS 1** payloads (`>= 256 B`) with a 17-byte `StreamRef` cuts KV WAL write amplification (e.g., `B7` 768 KiB QoS 1), while keeping **QoS 2** self-contained (inline/chunked) in `NS_SESSION`.

```mermaid
flowchart TD
    delivery[Outbound Delivery] --> qosCheck{Granted QoS}
    qosCheck -->|"QoS 2"| qos2Store["NS_SESSION inline or K-chunked (self-contained)"]
    qos2Store --> pubrec["PUBREC received -> PubrelSent strips payload (~20 B)"]
    qosCheck -->|"QoS 1"| originCheck{"Has stream_origin and len >= 256 B?"}
    originCheck -->|"Yes"| qos1Ref["NS_SESSION StreamRef (17 B); hydrate from LakeStream on restore"]
    originCheck -->|"No (small or retained)"| qos1Inline["NS_SESSION inline or K-chunked"]
```

Design invariants (enforced in `InflightOutManifest::encode`/`decode` in `session_store/records.rs` and `resolve_inflight_stream_ref` in `session/handlers/outbound.rs`):
- **QoS 2 stays self-contained in `NS_SESSION`:** Once `PUBLISH(QoS 2, pid=P)` is sent, the client may hold `P` awaiting `PUBREL(P)` (`[MQTT-4.3.3-7]`, `[MQTT-4.4.0-1]`). If LakeStream trims `(stream_id, offset)` while offline, the server could not re-publish `P` and would leave the QoS 2 transaction incomplete / leak `P`. Keeping QoS 2 inline/chunked guarantees completion (and `PubrelSent` strips payload/chunks to ~20 B once `PUBREC` arrives). `InflightOutManifest` rejects `StreamRef` whenever `qos != 1`.
- **QoS 1 `StreamRef` + `trim_offset`:** Per `[MQTT-4.3.2-5]`, a QoS 1 receiver retains no Packet ID state after `PUBACK`, so discarding a retention-trimmed QoS 1 offset (`OFFSET_OUT_OF_RANGE`) on restore loses only the trimmed message without leaking client protocol state.
- **Non-stream sources:** Retained deliveries (`stream_origin: None`) remain inline/chunked.
- **Metadata & shared cursors:** Keep `topic`, `sub_ids`, and `retain` in the manifest (Kafka-produced records lack `TOPIC_HEADER_KEY`), and keep `StreamRef`'s `(stream_id, offset)` separate from `InflightOut.stream_id` (non-shared cursor tracking).

### P2.2. Intra-connection packet batching / pipelining

The connection loop awaits each packet serially (`session.rs:1244`). Two progressive steps:
1. **Buffered-batch `NS_SESSION` coalescing:** All `NS_SESSION` rows for one `ClientID` share one atomic group. When multiple packets are already buffered in `frame_reader` (e.g., `PUBREL(pid_prev)` + `PUBLISH(pid_next)`, or a pipelined burst within `Receive Maximum`), fold their `NS_SESSION` mutations into a single `write_batch` with one `Check(b"s")`.
2. **Pipelined concurrent appends:** Overlap stream appends for independent topics within `Receive Maximum`.

Invariants to preserve: MQTT §4.6 per-topic publish order, per-connection retained write order (`handlers.rs:304`), sequential `inbound_topic_aliases` mutation (`handlers.rs:178-190`), immediate stop on `DisconnectWithError`/`ClientDisconnect`, and upfront `inbound_qos2_inflight` reservation for `server_receive_maximum` and `0x91`.

### P2.3. Idempotent stream append (persistent QoS 2 ceiling)

After Phase 1, a single-in-flight persistent QoS 2 message still requires **3 durable KV writes** (`reserve`, `commit`, `delete`) + **1 stream append** inbound (and **3 durable KV writes** outbound). Collapsing `reserve -> append -> commit` into `append + single Completed write` requires moving `(client_id, generation, packet_id)` deduplication into the LakeStream append layer (`ExtentNode` / `StreamManager`).

---

## Expected KV Op Count (Before vs. After Phase 1)

| Path (1 KiB inline) | Before (Writes + GETs) | After Phase 1 (Writes + GETs) | Notes |
| --- | --- | --- | --- |
| Persistent inbound QoS 2 (non-retained, `B3d`) | 3W + 1G = **4** | 3W + 0G = **3** | + even multi-range `NS_SESSION` sharding (P1.6) |
| Persistent inbound QoS 2 (retained) | 5W + 3G = **8** | 5W + 1G* = **6** | *`prepare_intent` read overlapped with `publish_mqtt` |
| Persistent outbound QoS 2 (`PUB`+`PUBREC`+`PUBCOMP`) | 3W + 2G = **5** | 3W + 0G = **3** | Also saves 1 GET on persistent outbound QoS 1 |
| Persistent E2E QoS 2 (1 pub -> 1 sub, non-retained) | 6W + 3G = **9** | 6W + 0G = **6** | Removes all 3 GETs; 6 durable writes remain |
| Transient inbound QoS 2 (non-retained) | 3W + 1G = **4** | **0** | Pure in-memory dedup (P1.4) |
| Transient inbound QoS 2 (retained) | 5W + 3G = **8** | 1W + 0G = **1** | Direct `put_or_delete` (P1.4) |
| Transient outbound QoS 2 (`PUB`+`PUBREC`+`PUBCOMP`) | 1W + 1G = **2** (bug) | **0** | Fixes `PUBREC` leak (P1.1) |

## Constraints — Do Not Remove Casually

- The two durable inbound stages (`Reserved` before append, `Completed` after) and the retained `Published` + `RetainedIntent` marker prevent double-append or false `PUBREC` after a lost reply on persistent sessions (`handlers.rs:42-58`, `handlers.rs:425-433`).
- Removing GET-before-write (P1.2, P1.3), skipping KV for transient sessions (P1.4), overlapping `prepare_intent` (P1.5), and hash-sharding `NS_SESSION` (P1.6) all preserve these invariants.
- Removing `reserve -> append` ordering for persistent sessions is only safe once deduplication moves into the stream-append layer (P2.3).
