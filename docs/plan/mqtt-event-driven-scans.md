# Event-Driven Coalesced `NS_INDEX` Background Scans Plan

**Status: implemented (2026-12-30).** Replace high-frequency periodic polling and
30-shard broadcast notifications in `components/protocol-mqtt/src/will/background/`
with shard-targeted event signals (`ShardSignal`, `DeadlineSignal`), short
burst-coalescing windows, and longer periodic fallback sweeps.

[Zero-SQL MQTT metadata](mqtt-metadata.md) · [MQTT profiling report](../testing/profiling-mqtt.md)

---

## 1. Problem

After ClientID hash sharding (`INDEX_SHARD_COUNT = 30`, commit `4172305d`),
periodic sweeps were paced to `TIMER_SHARDS_PER_TICK = 5` at
`TIMER_SCAN_CONCURRENCY = 2`. Two structural inefficiencies remain:

1. **Event notifications still fan out across all 30 shards:**
   - `WillCoordinator::notify_purge()` (called on every `clean_start` takeover
     in `session/handshake.rs:532` and every disconnect in
     `session/lifecycle.rs:665,674`) and `self.background.ready.notify_one()`
     wake their loops with no shard context, triggering **30 `Scan::Range` RPCs**
     even when a single client mutated 1 shard.
   - Under a B11 10,000-client reconnect wave, continuous `notify_purge()`
     signals amplify into repeated 30-shard sweeps rather than batched scans of
     only the dirty shards.
2. **Periodic polling still drives `Cleanup`, `Waiting`, `Expiry`, and `Owners`:**
   - `WorkState::Cleanup`, `WorkState::Waiting`, and session `Expiry` (`NS_INDEX`
     `E`) have no local event triggers at all and depend entirely on timer ticks.
   - `reconcile_owners` already subscribes to `registry.subscribe_expired()` for
     instant dead-broker detection, yet still runs 30-shard `list_connected_owners`
     scans every `1 s` on the controller and `2 s` on every fallback broker.
   - Across a 5-broker cluster at rest, idle background loops still emit
     **~220 `Scan::Range` RPCs/s**.

---

## 2. Goals & Non-Goals

### Goals

- Target event-driven sweeps strictly to the mutated shard(s) (`1` RPC per dirty
  shard instead of `30` RPCs per notification).
- Merge/coalesce bursts of events targeting the same shard within a bounded
  window (`25–50 ms` for `Cleanup`/`Purge`, earliest-deadline merge for
  `Waiting`/`Expiry`) into a single paginated `Scan::Range` call.
- Lengthen idle periodic fallback cadences so cluster-wide idle `NS_INDEX` scan
  traffic drops from **~220 RPCs/s to ~25–35 RPCs/s** (~6–8× reduction; ~40×
  below the original ~1,440 RPCs/s).
- Preserve all zero-SQL crash/failover durability invariants, independent
  per-state worker budgets, and existing 15–20 s integration test timeouts.

### Non-Goals

- No new `BrokerMesh` broadcast message types for local background hints:
  each broker triggers its own local signals for sessions it mutates, while the
  periodic fallback covers crashed brokers and cross-broker drift.
- No change to `NS_INDEX` KV key layout, `INDEX_SHARD_COUNT = 30`, or
  fail-closed `list_connected_owners` semantics before
  `gc_incarnation_deaths_except`.

---

## 3. Design

```mermaid
flowchart LR
    HotPath["Session / Will Transitions"] -->|"Ready / Cleanup / Purge"| Bitmask["ShardSignal: AtomicU32 dirty_mask + Notify"]
    HotPath -->|"Waiting / Expiry due_ms"| Deadlines["DeadlineSignal: AtomicU64 x 30 + Notify"]
    Bitmask -->|"0 / 25 / 50 ms coalesce"| DirtyScan["Scan dirty shards only (1 RPC/shard)"]
    Deadlines -->|"sleep_until min(earliest_ms)"| DueScan["Scan due shards only (1 RPC/shard)"]
    Fallback["Longer Periodic Fallback (2s-4s ctrl / 8s-16s peer)"] -->|"5 shards/tick"| SafetyScan["Crash / failover safety sweep"]
    ExpiredEvt["BrokerRegistry::subscribe_expired"] -->|"instant"| OwnerRec["sweep_dead_broker"]
```

### 3.1 `ShardSignal` — Lock-Free 30-Bit Dirty-Shard Coalescer (`Ready`, `Cleanup`, `Purge`)

Add `components/protocol-mqtt/src/will/background/signals.rs` containing
`ShardSignal` (because `INDEX_SHARD_COUNT = 30 <= 32`, all shards fit in one
`AtomicU32`):

```rust
pub(super) struct ShardSignal {
    dirty_mask: AtomicU32,
    notify: Notify,
}

impl ShardSignal {
    pub(super) fn mark_shard(&self, shard: u8) {
        debug_assert!(shard < INDEX_SHARD_COUNT);
        self.dirty_mask.fetch_or(1u32 << shard, Ordering::Release);
        self.notify.notify_one();
    }

    pub(super) fn mark_client(&self, client_id: &str) {
        self.mark_shard(index_shard(client_id));
    }

    pub(super) fn take_mask(&self) -> u32 {
        self.dirty_mask.swap(0, Ordering::AcqRel)
    }

    pub(super) fn rearm_shard(&self, shard: u8) {
        self.dirty_mask.fetch_or(1u32 << shard, Ordering::Release);
        self.notify.notify_one();
    }
}
```

Coalescing and draining behavior:
- **Wake & merge:** When a worker wakes on `signal.notified()`, it sleeps a
  bounded coalescing window (`0 ms` for `Ready` to preserve minimum Will
  dispatch latency; `25 ms` for `Cleanup`; `50 ms` for `Purge`), then atomically
  drains `let mask = signal.take_mask()`.
- **Batching:** Hundreds of disconnects or clean-start takeovers hitting shard
  `s` inside the coalescing window collapse into a single bit (`1 << s`) and a
  single `list_*_in_shard(s, ..., PAGE)` RPC.
- **Drain-to-empty & error re-arm:** If a dirty shard returns a full page
  (`next.is_some()` / `rows.len() == limit`) or encounters a transient error,
  the worker re-arms that shard's bit (with a small retry backoff on error so a
  down range does not spin hot) instead of waiting for the fallback timer.

### 3.2 `DeadlineSignal` — Coalesced Per-Shard Earliest-Deadline Timer (`Waiting`, `Expiry`)

For future-scheduled queues (`NS_INDEX` `T/Waiting` and `E`), add
`DeadlineSignal` in `will/background/signals.rs`:

```rust
pub(super) struct DeadlineSignal {
    earliest_ms: [AtomicU64; INDEX_SHARD_COUNT as usize], // u64::MAX = unarmed
    notify: Notify,
}
```

- **Arm (`arm_client(client_id, due_at_ms)`):**
  - Computes `shard = index_shard(client_id)` and runs
    `let prev = self.earliest_ms[shard].fetch_min(due_at_ms, Ordering::AcqRel);`.
  - Calls `self.notify.notify_one()` **only when `due_at_ms < prev`**, so
    thousands of later deadlines on the same shard cause zero wake-ups.
- **Sleep & clock-skew safeguard:**
  - The loop computes `min_due = signal.next_earliest_ms()`.
  - If `min_due < u64::MAX`, it sleeps for
    `min_due.saturating_sub(local_unix_now_ms)` (clamped to the fallback tick
    bound), wakes on either the deadline sleep, `signal.notified()` (an even
    earlier deadline was armed), or `schedule.wait()`.
  - Before scanning due shards, it reads the authoritative cluster clock
    `now = self.store.will_now_ms().await?`. If `now < min_due` (minor
    MySQL-vs-local wall-clock skew), it leaves the shard armed and sleeps the
    remaining `min_due - now` without issuing wasted KV scans.
- **Due-shard drain (`take_due_shards(now)`):**
  - Atomically resets any shard with `earliest_ms[s] <= now` back to `u64::MAX`
    via `compare_exchange` (so a concurrently armed earlier deadline is never
    lost) and scans **only** those due shards.
  - If a scanned shard returns a full page (`next.is_some()`), re-arms it with
    `now` so the next page drains immediately.

### 3.3 Outcome Hints & Event Wiring (Zero Extra KV Reads)

Extend outcome structs in `components/protocol-mqtt/src/store/sessions.rs` so
callers already have every hint needed to fire `WillCoordinator` signals without
extra KV lookups or coupling `MqttStateStore` to background tasks:

- `LeaseAcquireOutcome`: add `cancelled_will: bool` (alongside existing
  `ready_will_id` and `purge_generation`).
- `DisconnectOutcome::Updated`: add `purge_enqueued: bool`,
  `cleanup_will: bool`, `waiting_due_at_ms: Option<u64>`,
  `session_expires_at_ms: Option<u64>`.
- `OrphanRecoveryOutcome`: add `purge_enqueued: bool`,
  `waiting_due_at_ms: Option<u64>`, `session_expires_at_ms: Option<u64>`.

`WillCoordinator` exposes concise shard-targeted signal helpers:
- `notify_ready(&self, client_id: &str)`
- `notify_cleanup(&self, client_id: &str)`
- `notify_purge(&self, client_id: &str)`
- `arm_waiting_will(&self, client_id: &str, due_at_ms: u64)`
- `arm_session_expiry(&self, client_id: &str, expires_at_ms: u64)`

Call-site wiring:
- `session/handshake.rs`: on `LeaseAcquireOutcome`, fire `notify_purge(&client_id)`
  if `purge_generation.is_some()`, `notify_cleanup(&client_id)` if
  `cancelled_will`.
- `session/lifecycle.rs` (`cleanup_disconnect`, `abort_staging`): on
  `DisconnectOutcome::Updated`, fire `notify_purge`, `notify_cleanup`,
  `arm_waiting_will`, `arm_session_expiry` (and `notify_ready` if inline
  `dispatch` fails/defers); on `abort_staging`, fire `notify_cleanup`.
- `will/coordinator.rs` (`dispatch_ready`): after `finish_will` returns
  `Ok(true)`, fire `notify_cleanup(client_id)`.
- `will/background/work.rs`: `retry_closes` wires all `DisconnectOutcome::Updated`
  hints; `process_work` fires `notify_cleanup(&work.client_id)` after
  `reap_will` returns `Ok(true)`, and `notify_ready(&work.client_id)` after
  `promote_waiting_will` returns `Ok(true)`.
- `will/background/gc.rs`: `expire_sessions` fires `notify_ready(&client_id)`
  (when Will released) and `notify_purge(&client_id)`.
- `will/background/owners.rs`: `recover_owner_page` fires targeted
  `notify_ready`, `notify_purge`, `notify_cleanup` (after `fence_and_abort_will`),
  `arm_waiting_will`, and `arm_session_expiry`.
- `will/background/audit.rs`: `audit_sessions` fires `notify_purge(client_id)`
  and `notify_ready`/`notify_cleanup` on reconciled drift.

### 3.4 Longer Periodic Fallback Cadences & Fast Error Retry

With local events handling normal operations, periodic ticks become a
crash/failover safety net (while comfortably satisfying all 15–20 s integration
test timeouts, including synthetic-injection tests that bypass local events):

| Loop | Event trigger | Fallback cadence (controller / peer) | Shards / fallback tick | Full fallback cycle (controller / peer) |
| --- | --- | --- | --- | --- |
| `Ready` | `ShardSignal` (`0 ms` debounce) | `1.5 s` / `2.5 s` (`primary: 6, fallback: 10`) | `6` | `7.5 s` / `12.5 s` |
| `Waiting` | `DeadlineSignal` (earliest `due_at_ms`/shard) | `1.5 s` / `2.5 s` (`primary: 6, fallback: 10`) | `6` | `7.5 s` / `12.5 s` |
| `Expiry` | `DeadlineSignal` (earliest `expires_at_ms`/shard) | `1.5 s` / `2.5 s` (`primary: 6, fallback: 10`) | `6` | `7.5 s` / `12.5 s` |
| `Cleanup` | `ShardSignal` (`25 ms` coalesce) | `2 s` / `3 s` (`primary: 8, fallback: 12`) | `6` | `10 s` / `15 s` |
| `Purge` | `ShardSignal` (`50 ms` coalesce) | `2 s` / `3 s` (`primary: 8, fallback: 12`) | `6` | `10 s` / `15 s` |
| `Staging` | `ShardSignal` continuation re-arm on full page (`STAGING_TIMEOUT_MS = 30 s`) | `1.5 s` / `2.5 s` (`primary: 6, fallback: 10`) | `6` | `7.5 s` / `12.5 s` |
| `Owners` | `registry.subscribe_expired()` (instant) + `500 ms` local retry on error / continuation | `3 s` / `6 s` (`primary: 12, fallback: 24`) | `30` (fail-closed) | `3 s` / `6 s` |

*Optional Phase 2 follow-up (if idle Will fallback RPCs ever need another 4×
cut):* issue a single 1-row presence probe on `[shard || b'T' .. shard || b'T'+1)`
before running per-state fallback scans on an idle shard, skipping all 4 state
scans when the shard has zero Will wake entries.

### 3.5 Expected RPC Impact (5-Broker Cluster, 30 Shards)

- **Burst / hot path (e.g., B11 10k reconnects):** Event-triggered `Purge` /
  `Cleanup` / `Ready` scans drop from **30 RPCs per trigger** to **1 RPC per
  dirty shard**, merged across 25–50 ms bursts.
- **Idle cluster scan rate:** drops from `~1,440 RPCs/s` (pre-`4172305d`) ->
  `~220 RPCs/s` (current) -> **`~25–35 RPCs/s`** (~6–8× further reduction,
  ~40× total reduction), while active Will/Purge/Expiry latency improves.

---

## 4. Implementation Plan

1. **Add `will/background/signals.rs` + unit tests**
   - Implement `ShardSignal` (30-bit `AtomicU32` bitmask + `Notify`, `mark_shard`,
     `mark_client`, `take_mask`, `rearm_shard`, `dirty_shards` iterator) and
     `DeadlineSignal` (`[AtomicU64; 30]` + `Notify`, `arm_shard`, `arm_client`,
     `next_earliest_ms`, `take_due_shards`).
   - Unit tests: multi-client burst coalescing on same shard, multi-shard
     bitmask drain, re-arm preservation, `DeadlineSignal` `fetch_min` ordering,
     no spurious wake on later deadline, and concurrent `compare_exchange`
     safety during `take_due_shards`.

2. **Extend store outcome hints & `WillCoordinator` signal methods**
   - Add hint fields to `LeaseAcquireOutcome`, `DisconnectOutcome::Updated`, and
     `OrphanRecoveryOutcome` in `components/protocol-mqtt/src/store/sessions.rs`.
   - Replace bare `ready: Notify` / `purge: Notify` in
     `components/protocol-mqtt/src/will/background/mod.rs` with `ShardSignal`
     (`ready`, `cleanup`, `purge`) and `DeadlineSignal` (`waiting`, `expiry`).
   - Wire all call sites (`session/handshake.rs`, `session/lifecycle.rs`,
     `will/coordinator.rs`, `will/background/{work,gc,owners,audit}.rs`).

3. **Refactor background loops to targeted shard lists & longer fallbacks**
   - Refactor `sweep_shards` (`work.rs`), `expire_sessions` & `sweep_due_purges`
     (`gc.rs`) to accept an explicit list/slice of shards (either the dirty/due
     shards from an event, the rotating 5-shard fallback slice, or all 30 shards
     for `sweep_due_wills()` / `sweep_due_purges()`).
   - Add the `25 ms` (`Cleanup`) and `50 ms` (`Purge`) coalescing sleep on
     event wakes, and re-arm dirty shards on full page or transient error (with
     bounded backoff on error).
   - Update `Cadence` constants in `will/background/mod.rs` per §3.4 and add
     `500 ms` fast local retry in `owners.rs` when `sweep_owners` returns `Err`
     or `page.sessions.is_some()`.

4. **Observability, docs & validation**
   - Update `docs/plan/mqtt-metadata.md` §6.4 / §7.1 with event-driven signal
     behavior and updated fallback cadences.
   - Verify `<= 1,000` lines per modified `.rs` file.
   - Run `cargo test -p protocol-mqtt --lib`, `tests/mqtt` (specifically
     `session_kv`, `will_semantics`, `review_regressions`, `unified_and_failover`),
     and `taskset -c 0-1 cargo test --test mqtt_interop rust_mbt_multi_broker_cluster -- --exact --ignored`.
   - Measure idle `lake_broker_kv_scan_pages_total` delta over 10 s on a 2-broker
     and 5-broker cluster to confirm the ~6–8× idle RPC reduction.
