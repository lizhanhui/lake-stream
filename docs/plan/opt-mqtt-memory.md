# MQTT Per-Connection Memory Optimization Plan

Analysis and implementation plan to reduce per-connection memory consumption in `components/protocol-mqtt` so `lake-broker` scales efficiently to **millions of concurrent IoT devices**.

Related docs: [MQTT profiling report](../testing/profiling-mqtt.md) · [QoS 2 optimization plan](opt-mqtt.md) · [Zero-SQL MQTT metadata](mqtt-metadata.md)

---

## 1. Baseline & Scale Motivation

From [profiling-mqtt.md §2E](../testing/profiling-mqtt.md) (`emqx/emqtt-bench 0.6.4`, `200,000` live MQTT v5 connections across 5 brokers, `40,000` connections/broker, `RF=3` `S3`):

| Broker Host | Open FDs | RSS | RSS / Connection | CPU (`ps %CPU`) |
| --- | ---: | ---: | ---: | ---: |
| `en1..en5.cloud` | `40,058–40,065` | `1.79 GiB` (`1,877,920–1,881,360 KiB`) | **`~47.0 KiB`** | `43.7–48.2%` |

- This `~47.0 KiB/conn` figure is total broker process RSS divided by 40,000 connections (it includes embedded `PartitionServer`, SlateDB, and allocator overhead, and excludes kernel TCP socket memory).
- An earlier pass (§2B) already reduced RSS by `-44%` (from `74–83 KiB/conn` to `41–49 KiB/conn`) by lazily spawning `qos0_worker` / `retained_worker` and shrinking the idle `MqttFrameReader` buffer to `256 B`.

At `47 KiB/conn`, user-space broker memory alone scales poorly for multi-million-device fleets:

| Concurrent Devices | Current (`47 KiB`) | Phase 1 Target (`20 KiB`) | Phase 2 Target (`12 KiB`) |
| ---: | ---: | ---: | ---: |
| 100,000 | 4.48 GiB | 1.91 GiB | 1.14 GiB |
| 1,000,000 | 44.8 GiB | 19.1 GiB | 11.4 GiB |
| 5,000,000 | 224 GiB | 95.4 GiB | 57.2 GiB |
| 10,000,000 | 448 GiB | 190.7 GiB | 114.4 GiB |

*Linear sizing illustrations for broker user-space RSS; exclude kernel TCP socket memory, TLS session state, active traffic buffers, and operational headroom.*

**Targets (engineering goals, not yet benchmarked):**
- **First pass (Phase 1 / P0):** `15–20 KiB` per idle MQTT connection.
- **Follow-up (Phase 2 / P1–P2):** `8–12 KiB` per idle MQTT connection.

---

## 2. Root-Cause Measurements

All sizes below were collected from release-build Rust type-size diagnostics (`RUSTC_BOOTSTRAP=1 cargo rustc --release -p protocol-mqtt --lib -- -Zprint-type-sizes`, `rustc 1.101.0`), jemalloc `nallocx` queries (`tikv-jemallocator 0.8.0`), and a standalone 20,000-channel RSS probe against `tokio 1.55.1`.

### 2.1. Primary Cause: Oversized Async State Machines

The per-connection Tokio task future is **33,072 B** for plaintext TCP (and up to **35,456 B** for WSS/TLS), while `SessionState` itself is only **800 B**.

| Structure / Async Future | Release Size | jemalloc Class (`nallocx`) | Notes |
| --- | ---: | ---: | --- |
| Spawned TCP task (`server.rs:362`) | **33,072 B** | **36,864 B (36 KiB)** | Exceeds Tokio's `16,384 B` `BOX_FUTURE_THRESHOLD` -> auto-boxed |
| `serve_mqtt_stream<TcpStream>` | 32,800 B | 36,864 B | `TlsStream`: 33,984 B; `WsMqttStream<TlsStream>`: 34,080 B |
| `establish_connection` | 30,240 B | — | Nested inside `serve_mqtt_stream` (`Suspend0`) |
| `acquire_session_lease` | 28,240 B | — | Nested inside `establish_connection` |
| `serve_until_fenced` | 28,096 B | — | Nested inside `serve_mqtt_stream` (`Suspend1`); duplicates `serve` |
| `cleanup_disconnect` | 27,616 B | — | Nested inside `establish_connection`, `acquire_session_lease`, and `serve_mqtt_stream` (`Suspend2`) |
| `WillCoordinator::dispatch` | 27,104 B | — | Dominates `cleanup_disconnect` via `Attempt::while_claimed(publish_mqtt)` (`25,568 B`) |
| Main session `serve` loop (`session/mod.rs:275`) | 13,872 B | 14,336 B | Active loop future |
| `handle_inbound_batch` | 12,784 B | — | Nested inside `serve` (`try_handle_qos2_in_batch`: 12,688 B; `handle_inbound_packet`: 11,488 B) |
| `restore_persistent_session` | 9,056 B | — | Nested inside `serve` |
| `handle_subscribe` | 5,472 B | — | Nested inside `handle_inbound_packet` |
| `send_outbound_deliveries` | 4,136 B | — | Nested inside `serve` |
| `SessionState` | **800 B** | — | Actual session business state |
| `MqttFrameReader` | 64 B | — | Plus `256 B` idle `BytesMut` heap buffer |

*Async future sizes are nested (max across suspension variants + live locals), not additive.*

Because Rust compiles each `async fn` into an enum sized to its largest `.await` suspension point, **every idle connection reserves ~36 KiB in jemalloc** for cold paths (`WillCoordinator::dispatch`, `establish_connection`, `cleanup_disconnect`, persistent QoS 2 batching) that it rarely or never executes. Moreover, because `33,072 B > 16,384 B` (`tokio::runtime::BOX_FUTURE_THRESHOLD`), Tokio auto-boxes the spawned future in addition to the task header allocation.

### 2.2. Secondary Cause: Unconditional Delivery Queue Allocation

`serve_mqtt_stream` (`components/protocol-mqtt/src/session/mod.rs:266`) allocates an `mpsc::channel::<SessionDelivery>(DELIVERY_CHANNEL_CAP)` for every connection immediately after `CONNACK`, even for publisher-only clients that never subscribe:

- `SessionDelivery` = **368 B** (`MqttRecordMetadata` alone is `152 B`).
- Tokio `mpsc` allocates linked-list blocks of `BLOCK_CAP = 32` slots on 64-bit targets (`tokio::sync::mpsc::block::Block<T>`), starting with 1 initial block at channel creation regardless of configured capacity.
- `Block<SessionDelivery>` = **11,808 B** -> jemalloc class **12,288 B (12 KiB)**.

Standalone 20,000-empty-channel measurement (matching `tokio 1.55.1` + `tikv-jemallocator 0.8.0`):

| Empty Channel Configuration | Incremental Peak RSS / Channel |
| --- | ---: |
| 368 B slot, `cap = 2048` | **4.68 KiB** |
| 368 B slot, `cap = 16` | **4.68 KiB** |
| 8 B (`Box<T>`) slot, `cap = 2048` | **0.53 KiB** |

*(Peak RSS is lower than the 12 KiB virtual allocation because untouched pages in the initial 32-slot block are not faulted in until used.)*

**Key takeaway:** Lowering `DELIVERY_CHANNEL_CAP` does **not** reduce idle memory. Idle memory is governed by whether the channel exists and by `size_of::<T>()` inside the 32-slot `Block<T>`.

### 2.3. Tertiary Cause: Sticky Lazy Workers After First Use

`qos0_worker` and `retained_worker` (`components/protocol-mqtt/src/session/state.rs:209-276`) are lazy, so strictly idle connections avoid them. Once a device publishes a single QoS 0 message or subscribes to a retained wildcard, however, those workers and channels stay allocated until disconnect:

| Structure | Release Size | jemalloc Class |
| --- | ---: | ---: |
| `qos0_worker` async block (`state.rs:214`) | 8,320 B | ~8–10 KiB (with task `Cell`) |
| `Block<Qos0ForwardJob>` (`Qos0ForwardJob` = 208 B) | 6,688 B | 7,168 B (7 KiB) |
| `Block<RetainedStreamJob>` (`RetainedStreamJob` = 168 B) | 5,408 B | 6,144 B (6 KiB) |
| `Block<Result<SessionDelivery, BrokerError>>` | 11,808 B | 12,288 B (12 KiB) |

For IoT fleets that send periodic QoS 0 telemetry (e.g., 1 msg/min) over long-lived connections, this adds ~16+ KiB back to every active publisher after its very first packet.

---

## 3. Optimization Plan

### Phase 1 — P0: High-Impact, Low-Risk Wins (Target: `15–20 KiB/conn`)

#### P0.1. Isolate `WillCoordinator::dispatch` from the connection future

- **Where:** `components/protocol-mqtt/src/session/lifecycle.rs:679` (`cleanup_disconnect`).
- **Problem:** Awaiting `rt.will_coord.dispatch(client_id, id).await` inline pulls a `27,104 B` future into `cleanup_disconnect` (`27,616 B`), which transitively inflates `acquire_session_lease` (`28,240 B`), `establish_connection` (`30,240 B`), and `serve_mqtt_stream` (`32,800 B`).
- **Change:** Box the cold-path dispatch future at the boundary:
  ```rust
  Box::pin(rt.will_coord.dispatch(client_id, id)).await
  ```
  *(Also check `establish_connection` and `cleanup_disconnect` call sites in `serve_mqtt_stream`: boxing `establish_connection` and `cleanup_disconnect` themselves ensures handshake/teardown state never bloats the steady-state connection task.)*
- **Semantics:** Preserves exact execution ordering, Will durability, and fencing guarantees. Zero allocation unless a Will is actually dispatched.

#### P0.2. Eliminate duplicated `serve` future storage in `serve_until_fenced`

- **Where:** `components/protocol-mqtt/src/session/mod.rs:97-106`, `650-654`.
- **Problem:** `serve_until_fenced` takes `serve: impl Future` (`13,872 B`) by value and passes it into `tokio::select!`, resulting in a `28,096 B` future (2× the inner `serve` state machine). Verified in isolation: by-value `select!` measured `28,120 B` vs. `384 B` wrapper + `13,880 B` pinned inner future.
- **Change:** Pin `serve` locally (e.g., `tokio::pin!(serve);`) and pass `Pin<&mut F>` into `serve_until_fenced` (or inline the `select!` directly on `&mut serve`).
- **Coordination:** Implement **P0.1 and P0.2 together** — whichever branch inside `serve_mqtt_stream` remains largest dictates the outer task size.

#### P0.3. Separate cold / heavy packet handlers from the steady-state `serve` loop

- **Where:** `components/protocol-mqtt/src/session/mod.rs:275-646`, `session/handlers/batch.rs`, `session/handlers/mod.rs`, `session/handlers/publish.rs`, `session/handlers/subscribe.rs`, `session/lifecycle.rs`.
- **Problem:** Even after P0.1 + P0.2, the `serve` loop itself is `13,872 B` because it embeds:
  - `handle_inbound_batch` (`12,784 B`) -> `try_handle_qos2_in_batch` (`12,688 B`), `fallback_sequential` (`12,064 B`), `handle_inbound_packet` (`11,488 B`), `handle_inbound_publish` (`10,720 B`), `handle_subscribe` (`5,472 B`).
  - `restore_persistent_session` (`9,056 B`).
  - `send_outbound_deliveries` (`4,136 B`).
- **Change:**
  - Keep the ultra-hot, tiny branches inline (e.g., `PINGREQ -> PINGRESP`, `DISCONNECT`, QoS 0 enqueue) so steady-state keep-alive and QoS 0 do **not** heap-allocate per packet.
  - Box heavy/cold async boundaries (`Box::pin(...)`) such as:
    - `establish_connection` (runs once per connection) and `cleanup_disconnect` (runs once at teardown),
    - `restore_persistent_session` (runs once on persistent reconnect),
    - `try_handle_qos2_in_batch`, persistent QoS 2 publish (`handle_qos2_persistent`), `handle_subscribe`, and `handle_unsubscribe` (already perform multi-ms KV / network I/O, so a single small box allocation is negligible).
  - Re-run `-Zprint-type-sizes` after each step until the spawned TCP task future drops well below `16 KiB` (avoiding Tokio auto-boxing) and ideally below `6–8 KiB`.

#### P0.4. Lazy delivery channel initialization

- **Where:** `components/protocol-mqtt/src/session/mod.rs:266`, `session/state.rs`, `session/lifecycle.rs`, `session/handlers/subscribe.rs`.
- **Problem:** Every connection unconditionally creates `mpsc::channel::<SessionDelivery>(DELIVERY_CHANNEL_CAP)` (`12 KiB` jemalloc block, `4.68 KiB` idle RSS even when empty).
- **Change:**
  - Store `delivery_tx: Option<mpsc::Sender<SessionDelivery>>` and `delivery_rx: Option<mpsc::Receiver<SessionDelivery>>` lazily (mirroring `retained_rx`).
  - Initialize the channel only when a client executes `SUBSCRIBE` for the first time or when `restore_persistent_session` restores non-empty subscriptions.
  - Guard the `select!` delivery arm with `if can_recv_delivery && has_delivery_rx` (using an async helper that pends when `None`, matching `next_retained_delivery`).
- **Impact:** Eliminates the delivery channel entirely for publisher-only and `CONNECT`-only devices.

#### P0.5. Compact delivery queue entries for subscribers

- **Where:** `components/protocol-mqtt/src/sub_trie.rs:28-42` (`SessionDelivery`) and its send/receive sites in `sub_trie.rs` and `session/handlers/outbound.rs`.
- **Problem:** For subscribed connections, `SessionDelivery` is `368 B`, making every 32-slot Tokio MPSC `Block<SessionDelivery>` `11,808 B` (`12 KiB`). In addition, fan-out clones `topic: String`, `MqttRecordMetadata` (`152 B` including `Option<String>`/`Vec` fields), and `publisher_client_id` per subscriber.
- **Change:** Split shared immutable publication data behind an `Arc<SharedPublication>` and queue a compact per-subscriber envelope:
  ```rust
  pub struct SharedPublication {
      pub topic: String,
      pub payload: Bytes,
      pub meta: MqttRecordMetadata,
      pub publisher_client_id: Option<String>,
      pub stream_origin: Option<(StreamId, u64)>,
      pub share_group: Option<(String, String)>,
      pub preencoded_v5_qos0: Option<Bytes>,
  }

  pub struct DeliveryEnvelope {
      pub publication: Arc<SharedPublication>,
      pub granted_qos: QoS,
      pub retain_as_published: bool,
      pub sub_ids: SmallVec<[u32; 1]>, // or Option<Box<[u32]>> / u32 fast path
  }
  ```
- **Impact:** Shrinks slot size from `368 B` to `~24–40 B` (`Block` shrinks from `12 KiB` to `~1–1.5 KiB`), cuts per-subscriber heap clones during B10 broadcasts, and avoids per-delivery `Box<SessionDelivery>` allocation overhead. *(Benchmark B10a/B10b before finalizing `SmallVec` vs. `Option<Box<[u32]>>`.)*

---

### Phase 2 — P1 & P2: Fleet-Scale & Active-IoT Density (Target: `8–12 KiB/conn`)

#### P1.1. Eliminate permanent per-connection `qos0_worker` and `retained_worker` retention

- **Where:** `components/protocol-mqtt/src/session/state.rs:209-276`.
- **Problem:** Once a client sends one QoS 0 publish or runs one wildcard retained subscribe, its `qos0_worker` (`~8.3 KiB` task + `7 KiB` MPSC block) and/or `retained_worker` (`6 KiB` + `12 KiB` MPSC blocks) stay alive until disconnect.
- **Options:**
  1. **Idle worker retirement (simplest):** Exit `qos0_worker` after an idle timeout (e.g., 5–15 s with empty queue) and exit `retained_worker` immediately once all queued retained scans drain; clear the handles in `SessionState` so memory returns to jemalloc while preserving lazy re-spawn on next burst.
  2. **Shared sharded QoS 0 worker pool (best for periodic telemetry):** Hash `conn_id` onto a fixed pool of `N` broker-wide workers (e.g., `64–256`) or per-worker ordered queues so per-connection MQTT §4.6 ordering is preserved with **zero** per-connection Tokio task or MPSC block allocation.
  - Also shrink `Qos0ForwardJob` (box or share `MqttRecordMetadata`) and reuse the compact `DeliveryEnvelope` for `retained_rx`.

#### P1.2. Audit TLS and WebSocket transport overhead

- **Where:** `components/protocol-mqtt/src/server.rs`, `components/protocol-mqtt/src/transport.rs`.
- **Observation:** `WsMqttStream` preallocates `decoded_in: BytesMut::with_capacity(4096)` (`transport.rs:269`) and does not shrink when idle; `TlsStream` holds rustls read/write buffers per connection.
- **Change:** Shrink `WsMqttStream::decoded_in` on idle (matching `MqttFrameReader`'s `256 B` idle policy) and evaluate rustls buffer-size limits / `set_buffer_limit` for TLS/mTLS fleets.

#### P2.1. Split cold fields out of `SessionState`

- **Where:** `components/protocol-mqtt/src/session/state.rs:148-206`.
- **Problem:** `SessionState` is `800 B` and embeds 8 `HashMap`s, 2 `VecDeque`s, `OutboundTopicAliases`, and enhanced-auth fields directly inline even when unused.
- **Change:** Move rarely used groups into lazily allocated `Option<Box<...>>` sub-structs:
  - `Option<Box<PersistentSessionMaps>>` (inflight QoS 1/2, share metadata, stream cursors, offset windows) — `None` for transient QoS 0 clients.
  - `Option<Box<TopicAliasState>>` (inbound + outbound aliases) — `None` until first alias is used.
  - `Option<Box<EnhancedAuthState>>` (`auth_method` + `reauth_session`) — `None` for standard auth.
- **Priority:** Lower impact (`~400–550 B/conn` saved) compared to P0; pursue once task + channel memory are below `10 KiB`.

#### P2.2. Share `ClientID` ownership (`Arc<str>`) across registries and trie

- **Where:** `components/protocol-mqtt/src/session/mod.rs` (`ActiveSessions`), `components/protocol-mqtt/src/sub_trie.rs` (`LocalSubTrie` / `LocalSubscriber`), `components/protocol-mqtt/src/session/state.rs`.
- **Problem:** Each connected client's `client_id: String` is duplicated across `SessionState`, `ActiveSessions::entries`, `serve_mqtt_stream` local `client_id`, and every subscribed `LocalTrieNode` map key + `LocalSubscriber.client_id`.
- **Change:** Intern/wrap `client_id` as `Arc<str>` (or use a dense `u64` / `SocketId` key inside `LocalSubTrie` maps), eliminating redundant heap allocations per subscription and per connection.

---

## 4. Verification & Benchmarking Plan

### 4.1. Compile-Time Guardrails (Local)

After each P0 step, verify release future and block sizes directly with `rustc`:

```sh
RUSTC_BOOTSTRAP=1 cargo rustc --locked --offline --release -q -p protocol-mqtt --lib -- -Zprint-type-sizes
```

Target thresholds after Phase 1 (P0.1–P0.5):
- Plaintext TCP spawned task (`server.rs:362`): **`< 8,192 B`** (down from `33,072 B`, also below Tokio's `16,384 B` auto-box threshold).
- `serve_mqtt_stream<TcpStream>`: **`< 8,192 B`** (down from `32,800 B`).
- `Block<DeliveryEnvelope>`: **`< 2,048 B`** (down from `11,808 B`).
- `SessionDelivery` / `DeliveryEnvelope`: **`<= 48 B`** (down from `368 B`).

Consider adding a lightweight unit test asserting `size_of::<SessionState>()`, `size_of::<DeliveryEnvelope>()`, and `size_of::<MqttFrameReader>()` do not regress.

### 4.2. Dedicated Connection-Density Benchmark

Add a connection-density workload measuring incremental RSS slope across **idle baseline -> 10k -> 40k -> 100k -> 200k connections per broker**, covering five distinct device profiles:

1. **`CONNECT`-only idle clients** (validates base task + socket + registry footprint).
2. **Subscribed idle clients** (`CONNECT` + 2 `SUBSCRIBE`, validates P0.5 compact delivery channel + trie footprint).
3. **Periodic QoS 0 telemetry clients** (publish 1 QoS 0 message then stay idle, validates P1.1 worker retirement / shared pool).
4. **Persistent QoS 1/2 sessions** (`session_expiry_interval = 3600`, validates P0.3/P2.1).
5. **TLS/mTLS connections** (measured separately to isolate rustls buffer cost).

Metrics to record at each step:
- Incremental RSS slope (`(RSS_high - RSS_low) / (N_high - N_low)`), separating fixed broker/PartitionServer/SlateDB baseline from true per-connection cost.
- jemalloc `stats.allocated`, `stats.active`, and `stats.resident` (to separate fragmentation / dirty-page retention from live allocations).
- Linux kernel TCP socket memory (`/proc/net/sockstat` `TCP: mem`).

### 4.3. Regression Matrix

Verify zero regressions across existing suites:
- Unit & integration tests (`cargo test --locked -p protocol-mqtt`, `tests/mqtt/*`, `tests/mqtt_interop/*`).
- Cluster throughput & scale benchmarks (`B1–B7`, `Q1–Q6`, `B8–B11`, and `emqx/emqtt-bench` 200k live connections): preserve B8 ramp rate, B9b QoS 1 throughput, B10a/B10b fan-out latency, B11 reconnect wave (`0` errors), fencing semantics (`serve_until_fenced`), Will delivery durability, and MQTT 3.1.1 / 5.0 spec conformance.

---

## 5. Recommended Execution Order

1. **PR 1 (P0.1 + P0.2 + P0.3):** Box cold/heavy async boundaries (`WillCoordinator::dispatch`, `establish_connection`, `cleanup_disconnect`, `restore_persistent_session`, heavy QoS 2 / subscribe handlers) and fix `serve_until_fenced` future duplication. Verify `-Zprint-type-sizes` drops the TCP task future from `33 KiB` to `< 8 KiB`.
2. **PR 2 (P0.4 + P0.5):** Make the delivery channel lazy and introduce `Arc<SharedPublication>` + compact `DeliveryEnvelope`. Verify idle `CONNECT`-only and 2-sub RSS + B10a/B10b fan-out throughput.
3. **PR 3 (P1.1 + P1.2):** Retire idle `qos0_worker` / `retained_worker` (or move QoS 0 to a sharded pool) and bound idle WS/TLS buffers.
4. **PR 4 (P2.1 + P2.2):** Split cold `SessionState` maps and share `Arc<str>` ClientIDs, guided by jemalloc profiling after PR 1–3.

---

## 6. Design Rationale: `Box::pin` Allocation Trade-Off

Boxing async sub-futures trades **transient heap allocations on active I/O paths** for **permanent per-connection memory (`O(N_connections)`)**. For an MQTT broker targeting millions of mostly idle IoT devices, that trade-off is heavily asymmetric in our favor as long as boxing is applied selectively.

### 6.1. Memory Scaling: `O(N_connections)` vs. `O(in_flight_ops)`

Rust compiles every `async fn` into a single flat `enum` sized to its **largest `.await` state**, pinned for the **entire lifetime of the connection** (hours or days):

- **Without `Box::pin`:** Every idle connection permanently reserves `36 KiB` in jemalloc (`33,072 B` future) for cold or RPC-heavy paths (`WillCoordinator::dispatch` `27 KiB`, `establish_connection` `30 KiB`, `cleanup_disconnect` `27 KiB`, persistent QoS 2 batching `12.8 KiB`).
  - 1,000,000 idle devices × `36 KiB` = **`36 GiB`**.
- **With `Box::pin`:** Every idle connection holds **`6 KiB`** (`5,400 B` future), and the `8–10 KiB` RPC futures live on the heap only for the **~0.3–3 ms** an operation is in flight:
  - 1,000,000 devices × `6 KiB` + 10,000 concurrent RPCs × `10 KiB` = `6.0 GiB + 0.1 GiB` = **`6.1 GiB`**.

### 6.2. Where `Box::pin` Allocates vs. Stays Zero-Box

| Path | `Box::pin` Allocations | Rationale |
| --- | --- | --- |
| `PINGREQ -> PINGRESP` | **0** | Inline in `handle_inbound_packet` |
| QoS 0 non-retained publish (steady state) | **0** | Inline `enqueue_qos0` (only boxes on rare respawn after 15 s idle retirement) |
| QoS 0 broadcast fan-out (`preencoded_v5_qos0`, B10a/B10b) | **0** | Inline `writer.write_all` + `flush` |
| Transient outbound `PUBACK` / `PUBREC` / `PUBREL` / `PUBCOMP` | **0** | Only the `session_expiry_secs > 0 \|\| is_shared` KV branch is boxed |
| `CONNECT` / `restore` / `DISCONNECT` / Will dispatch | **1–2 per connection lifetime** | One-shot; shrinking the spawned TCP task below Tokio's `16 KiB` `BOX_FUTURE_THRESHOLD` (`33 KiB -> 5.4 KiB`) also eliminates Tokio's spawn-time auto-box |
| QoS 1 / QoS 2 inbound publish, `SUBSCRIBE`, `UNSUBSCRIBE`, persistent KV writes | **1 per packet / batch** | Already executing network, KV, or storage RPCs |

### 6.3. Allocation Cost vs. Underlying I/O

- **jemalloc cost:** For `4–12 KiB` transient futures, jemalloc serves alloc/free pairs out of the worker thread's lock-free `tcache` (default `tcache_max = 32 KiB`) in **`~50–150 ns`**.
- **Underlying RPC cost:** QoS 1 `publish_mqtt` (RF=3 replication) is **`340,000 ns` (`0.34 ms`)** p50 on `S3` and **`2,860,000 ns` (`2.86 ms`)** on `JournalS3`; QoS 2 / `SUBSCRIBE` KV mutations are **`1–15 ms`**. The box allocation is **< 0.05%** of RPC latency on paths that already allocate `String`/`BytesMut`/`Vec` for packet decode and FlatBuffers RPC framing.
- **CPU/cache upside:** Shrinking the per-connection task `6.1×` (`33 KiB -> 5.4 KiB`) improves L2/L3 cache and TLB locality across tens of thousands of sockets, validated on the 6-host cloud cluster (§2F of [profiling-mqtt.md](../testing/profiling-mqtt.md)):
  - 200k-connection CPU dropped (`43.7–48.2%` -> `40.6–42.1%`).
  - B8 100k `CONNECT + 2 SUB` ramp improved (`40,110 -> 41,612 conn/s`).
  - B9b QoS 1 p50/p99 latency improved (`0.36 / 0.62 ms` -> `0.34 / 0.61 ms`), and `emqtt-bench` C3 held steady `100,000 pub/s`.

### 6.4. Caveats & Future Improvement Direction

1. **Large-class churn under extreme QoS 1/2 RPS:** Allocations `> 4 KiB` (such as `handle_qos1_publish` at `9 KiB` and `handle_qos2_publish` at `10 KiB`) use jemalloc large extent-backed size classes rather than small slab bins. Under sustained multi-hundred-k RPS per broker across many Tokio worker threads, `tcache` and dirty-page decay (`dirty_decay_ms`) can hold extra transient RSS (bounded by in-flight concurrency, not total device count).
2. **Debug-build stack usage:** In `--release`, LLVM generally elides intermediate stack copies when constructing `Box::pin(fut)`, whereas in unoptimized `debug` builds a large boxed future may briefly materialize on the stack before moving to the heap.
3. **Long-term fix for `publish_mqtt`:** Boxing one-shot lifecycle boundaries (`establish_connection`, `cleanup_disconnect`, `WillCoordinator::dispatch`, `restore_persistent_session`) is a permanent win. Boxing `handle_qos1_publish` (`9 KiB`) was primarily necessary because `PublishRouter::publish_mqtt` itself has an ~8 KiB async state machine; if single-broker QoS 1/2 throughput ever becomes allocator-bound, the right long-term fix is shrinking `PublishRouter::publish_mqtt`'s own future (reducing live locals across `.await` points inside `broker-core`) rather than un-boxing it back into every idle connection.
