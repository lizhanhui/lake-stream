# MQTT Will Module Layout Refactor Implementation Plan

**Goal:** Reorganize the four MQTT Will source files into a single `will/` module tree where each submodule owns one layer (records, storage, work queue, dispatch, background runtime) without changing wire formats, KV layouts, scheduling cadence, or runtime behavior.

**Architecture:** Keep the existing logic intact and move it in small compile-tested steps. `will/mod.rs` becomes the stable facade and owns the `WillCoordinator` struct; `will/record.rs` owns immutable/progress value types and codecs; `will/store/mod.rs` + `will/store/tests.rs` owns `NS_WILL` key/CRUD logic and storage tests; `will/work.rs` owns the `NS_INDEX` work/queue API; `will/coordinator.rs` owns the dispatch state machine; `will/faults.rs` consolidates all fault-injection hooks; `will/background/` splits the old 1,274-line recovery runtime into scheduler, work sweep, GC, owner reconciliation, and audit modules.

**Tech Stack:** Rust workspace (`protocol-mqtt`), `broker-kv`, `tokio`, existing unit/integration tests, and `cargo clippy --locked --workspace --all-targets -- -D warnings`.

---

## Current State

| Current file | Lines | Responsibility |
|---|---:|---|
| `components/protocol-mqtt/src/will.rs` | 520 | `WillCoordinator` dispatch, `Attempt` lease/publish state machine, fault hooks, unit tests |
| `components/protocol-mqtt/src/will_store.rs` | 972 | `NS_WILL` records/codecs, keys, `WillStore` stage/load/CAS/cleanup, tests |
| `components/protocol-mqtt/src/will_work.rs` | 336 | `NS_INDEX` work types and `MqttStateStore` queue wrappers, tests |
| `components/protocol-mqtt/src/will/recovery.rs` | 1274 | background loops, sweeps, session expiry, purge, owner recovery, audits, metrics |

## Target Layout

Every directory uses the `mod.rs` convention uniformly, and only large test suites (`> 200` lines, per `AGENTS.md`) are split into a `tests.rs` submodule; small inline test blocks stay beside the private helpers they exercise:

```text
components/protocol-mqtt/src/will/
  mod.rs                  // module docs, submodule declarations, public re-exports, WillCoordinator struct + new()
  record.rs               // WillBody, WillStep, WillClaim, WillProgress, WillPair + codecs/validation
  store/
    mod.rs                // NS_WILL keys, parse_row_key, covers_mqtt_objects, WillStore stage/load/cas/cleanup
    tests.rs              // moved from will_store.rs #[cfg(test)] mod tests (~355 lines)
  work.rs                 // WorkState, WillWork, WillWorkPage, PurgeWork + MqttStateStore queue API + inline tests
  coordinator.rs          // dispatch/dispatch_ready, acquire/remaining, publish_metadata, Attempt, failure + inline tests
  faults.rs               // all cfg(any(test, feature = "fault-injection")) interruption hooks
  background/
    mod.rs                // Background struct, WakePage, OwnerPage, Cadence, Schedule, spawn_background, supervised/join_worker + inline cadence/jitter tests
    work.rs               // retry_close/retry_closes, sweep_loop, sweep_due_wills, sweep_page, process_work, defer_work
    gc.rs                 // expire_sessions, purge_generations, sweep_due_purges
    owners.rs             // reconcile_owners, sweep_owners, sweep_dead_broker, recover_owner_page
    audit.rs              // sample_backlog, audit_sessions, audit_wills, audit_page, AuditScan, SessionAuditScan + inline AuditScan test
```

## Public API / Import Changes

Remove the top-level modules `will_store` and `will_work` from `lib.rs`. The new public facade is `protocol_mqtt::will::{...}` / `crate::will::{...}`:

- `WillCoordinator` stays defined in `will/mod.rs`.
- `WillBody`, `WillClaim`, `WillPair`, `WillProgress`, `WillStep` are re-exported from `will/mod.rs` (`record`).
- `NS_WILL`, `WillStore`, `parse_row_key` are re-exported from `will/mod.rs` (`store`).
- `covers_mqtt_objects` is re-exported `pub(crate)` from `will/mod.rs` (`store`).
- `PurgeWork`, `WorkState`, `WillWork`, `WillWorkPage` are re-exported from `will/mod.rs` (`work`).
- `STAGING_TIMEOUT_MS`, `ABORTED_TOMBSTONE_GRACE_MS` are re-exported `pub(crate)` from `will/mod.rs` (`work`).

Consumer files to update (verified via grep):

- `components/protocol-mqtt/src/lib.rs`
- `components/protocol-mqtt/src/server.rs`
- `components/protocol-mqtt/src/session.rs`
- `components/protocol-mqtt/src/session_store/mod.rs`
- `components/protocol-mqtt/src/index_store.rs`
- `components/protocol-mqtt/src/store/sessions.rs`
- `components/protocol-mqtt/src/will/...`
- `examples/mqtt_cluster_bench.rs`
- `tests/mqtt/helpers.rs`
- `tests/mqtt/retained_kv.rs`
- `tests/mqtt/spec_conformance.rs`

## Non-Goals

- Do not change claim timing, scheduling cadence, KV key layout, codecs, retry behavior, metrics names, or fault-injection semantics.
- Do not move the `WillWork`/`PurgeWork` KV codecs and `impl IndexStore` methods out of `index_store.rs` in this plan; that can be a follow-up after this layout refactor.
- Do not rename `PurgeWork` or change its semantics.
- Do not add compatibility shims for `will_store`/`will_work`; breaking changes are accepted in this repository.

## Verification Commands

Always check **both** default features and `--features fault-injection` (since `protocol-mqtt/Cargo.toml` leaves `fault-injection` off by default while the root workspace enables it):

```bash
cargo fmt --all -- --check
cargo check --locked -p protocol-mqtt --all-targets
cargo check --locked -p protocol-mqtt --all-targets --features fault-injection
cargo test --locked -p protocol-mqtt --lib
cargo clippy --locked --workspace --all-targets -- -D warnings
```

Baseline expected result: `cargo test --locked -p protocol-mqtt --lib` reports `test result: ok. 51 passed; 0 failed`.

---

### Task 1: Convert `will.rs` into `will/mod.rs` and Extract Coordinator + Faults

**Files:**
- Move: `components/protocol-mqtt/src/will.rs` → `components/protocol-mqtt/src/will/mod.rs`
- Create: `components/protocol-mqtt/src/will/coordinator.rs` (including the 61-line inline `#[cfg(test)] mod tests`)
- Create: `components/protocol-mqtt/src/will/faults.rs`
- Keep unchanged for now: `components/protocol-mqtt/src/will/recovery.rs`

**Steps:**
1. `git mv components/protocol-mqtt/src/will.rs components/protocol-mqtt/src/will/mod.rs`.
2. Slim `will/mod.rs` to module docs, submodule declarations (`mod coordinator; #[cfg(any(test, feature = "fault-injection"))] mod faults; mod recovery;`), `pub struct WillCoordinator`, and `WillCoordinator::new`.
3. Create `will/coordinator.rs` with the claim constants, `dispatch`/`dispatch_ready`, helpers, `Attempt`, `pub(super) fn failure`, and inline `#[cfg(test)] mod tests`. Qualify fault checks via `super::faults::check(...)`.
4. Create `will/faults.rs` with `pub(super) struct Interruptions`, `pub(super) fn check`, and the four `arm_fail_*` methods on `WillCoordinator`.
5. Verify with default and `--features fault-injection` checks + `cargo test --locked -p protocol-mqtt --lib`.

---

### Task 2: Split `will_store.rs` into `will/record.rs` + `will/store/{mod.rs,tests.rs}`

**Files:**
- Create: `components/protocol-mqtt/src/will/record.rs`
- Create: `components/protocol-mqtt/src/will/store/mod.rs`
- Create: `components/protocol-mqtt/src/will/store/tests.rs`
- Delete: `components/protocol-mqtt/src/will_store.rs`
- Update `will/mod.rs`, `lib.rs`, `server.rs`, `session.rs`, `session_store/mod.rs`, `will/coordinator.rs`, `will/recovery.rs`, `examples/mqtt_cluster_bench.rs`, `tests/mqtt/{helpers,retained_kv,spec_conformance}.rs`.

**Steps:**
1. Create `will/record.rs` with `WillBody`, `WillStep`, `WillClaim`, `WillProgress`, `WillPair`, and their codecs/validators (`pub(super)` for helpers shared with `will/store`: `MAX_PROGRESS_BYTES`, `invalid`, `check_size`, `validate_body`, `encode_body`, `decode_body`, `WillPair::will_id`, `WillProgress::{valid, can_advance_to, encode, decode}`).
2. Create `will/store/mod.rs` with `NS_WILL`, `parse_row_key`, `keys`, `two_put_bytes`, `covers_mqtt_objects`, `WillStore`, and `#[cfg(test)] mod tests;`.
3. Create `will/store/tests.rs` from `will_store.rs` lines 619–971, including `use broker_core::record_batch::MqttRecordMetadata;`, `use crate::retained::RetainedIntent;`, and `use super::super::record::{WillClaim, WillStep, decode_body, encode_body};`.
4. Re-export `WillBody`, `WillClaim`, `WillPair`, `WillProgress`, `WillStep`, `NS_WILL`, `WillStore`, `parse_row_key` (`pub`) and `covers_mqtt_objects` (`pub(crate)`) from `will/mod.rs`, remove `pub mod will_store;` from `lib.rs`, and update all consumer imports.
5. Delete `components/protocol-mqtt/src/will_store.rs` and verify with workspace check + library tests.

---

### Task 3: Move `will_work.rs` into `will/work.rs`

**Files:**
- Move: `components/protocol-mqtt/src/will_work.rs` → `components/protocol-mqtt/src/will/work.rs` (keeping its 76-line inline `#[cfg(test)] mod tests`)
- Update `will/mod.rs`, `lib.rs`, `index_store.rs`, `store/sessions.rs`, `will/coordinator.rs`, `will/recovery.rs`, `tests/mqtt/{helpers,retained_kv}.rs`.

**Steps:**
1. `git mv components/protocol-mqtt/src/will_work.rs components/protocol-mqtt/src/will/work.rs`.
2. Add `mod work;` and re-exports (`pub use work::{PurgeWork, WorkState, WillWork, WillWorkPage};` and `pub(crate) use work::{ABORTED_TOMBSTONE_GRACE_MS, STAGING_TIMEOUT_MS};`) in `will/mod.rs`.
3. Remove `pub mod will_work;` from `lib.rs` and update all consumer imports to `crate::will::{...}` / `protocol_mqtt::will::{...}`.
4. Verify with workspace check + library tests.

---

### Task 4: Rename `will/recovery.rs` to `will/background/mod.rs` and Split Submodules

**Files:**
- Move: `components/protocol-mqtt/src/will/recovery.rs` → `components/protocol-mqtt/src/will/background/mod.rs`
- Create: `components/protocol-mqtt/src/will/background/{work.rs,gc.rs,owners.rs,audit.rs}`
- Modify: `components/protocol-mqtt/src/will/mod.rs`, `components/protocol-mqtt/src/will/faults.rs`

**Steps:**
1. Move `will/recovery.rs` → `will/background/mod.rs`, rename `Recovery` → `Background` (marking `#[cfg(feature = "fault-injection")] pub(super) fail_after_cleanup`), update `self.recovery` → `self.background`, and update the module doc comment to reflect KV Will decisions instead of SQL.
2. Split `will/background/` into:
   - `background/mod.rs`: constants, `CloseRequest`, `Background`, `WakePage`, `OwnerPage`, `Cadence`, `Schedule`, `retry_delay_ms`, `serves_wills`, `notify_purge`, `spawn_background`, `supervised`, `join_worker`, and the two small cadence/jitter unit tests (~40 lines).
   - `background/work.rs`: `retry_close`, `retry_closes`, `sweep_loop`, `sweep_due_wills`, `sweep_page`, `process_work`, `defer_work`. Gate `#[cfg(feature = "fault-injection")] use std::sync::atomic::Ordering;` so both default and `fault-injection` builds are warning-free.
   - `background/gc.rs`: `expire_sessions`, `purge_generations`, `sweep_due_purges`.
   - `background/owners.rs`: `reconcile_owners`, `sweep_owners`, `sweep_dead_broker`, `recover_owner_page`.
   - `background/audit.rs`: `sample_backlog`, `audit_sessions`, `audit_wills`, `audit_page`, `AuditScan`, `SessionAuditScan`, and `stale_cursor_revisits_incomplete_client_without_skipping_generations` inline beside `AuditScan` (keeping `AuditScan` private).
3. Move `arm_fail_after_cleanup` from `background/work.rs` into `will/faults.rs` under `#[cfg(feature = "fault-injection")]` so all fault hooks live in one module.

---

### Task 5: Update Docs and Run Full Verification

**Files:**
- `docs/plan/mqtt-metadata.md`: update `will_store.rs` → `will/store/mod.rs`, `will_work.rs` → `will/work.rs`, `will.rs` → `will/mod.rs`, `will/recovery.rs` → `will/background/mod.rs` (including Section 6.1).
- `docs/plan/partition-layer.md`: update line 233 (`will.rs` → `will/mod.rs`) and line 563 (`will_store.rs` → `will/store/mod.rs`).
- `docs/plan/protocol-sqs.md`: update `will_work.rs` → `will/work.rs`, `will_store.rs` → `will/store/mod.rs`, and `will/recovery.rs` → `will/background/`.
- `docs/plan/unified-broker-mqtt.md`: update `will.rs` → `will/` in the directory tree.
- `docs/plan/unified-broker-mqtt-2.md`: update `will.rs` → `will/coordinator.rs`.

**Final Verification:**
- `cargo fmt --all -- --check`
- `cargo check --locked -p protocol-mqtt --all-targets`
- `cargo check --locked -p protocol-mqtt --all-targets --features fault-injection`
- `cargo clippy --locked --workspace --all-targets -- -D warnings`
- `cargo test --locked -p protocol-mqtt --lib` (51 passed)
- Confirm no remaining `.rs` references to `will_store`, `will_work`, or `will/recovery`, and all files under `components/protocol-mqtt/src/will/` are well under 1,000 lines.
