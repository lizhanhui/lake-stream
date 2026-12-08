# Fix `heartbeat_checker` Premature `SealedOnly` Stream Reopen

> **Status:** Implemented. Note: `ExtentState::{Active, Sealed, Flushed}` has since been renamed to `ExtentState::{Mutable, Immutable, Flushed}` (preserving DB integer codes `1`/`2`/`3`) to reserve "sealed" strictly for epochs (`stream.epoch_sealed`, `ErrorCode::EpochSealed`, `ErrorCode::SealRequired`).

## Root Cause

In `components/stream-manager/src/heartbeat_checker.rs` (`:424-463`), the replica-liveness guard for `SweepReason::ReopenSealedOnly` only ran when `has_sealed == true` (an unflushed `Immutable` S3 extent exists):

- During healthy Primary Stage 1 backpressure (`SealedOnly` + `deferred_successor`), the Primary sends `UpdateExtentImmutable(E1, new_extent_id = 0)` and then `UpdateExtentFlushed(E1)` ~500 ms later once the S3/COS `PUT` finishes.
- The moment `E1` flips from `Immutable` to `Flushed`, `has_sealed` becomes `false`.
- `heartbeat_checker` (running every 3 s) skips the replica-liveness guard and calls `seal_and_advance_epoch_planned` against the healthy Primary while `try_resume_deferred_successors_after_flush` / `UpdateExtentImmutable(E2)` is in flight — bumping the epoch, resetting extent capacity to `8 MiB`, and triggering MySQL `1213` deadlocks (`prune superseded non-flushed extents in sealed epoch`).

At the same time, `IsolateMode::Panic` (`seal_epoch_only`) followed by `UnisolateNode` on the same nodes (`tests/node_isolation/panic_isolation_and_lsctl.rs:341`, `tests/node_isolation/quorum_and_reexpand.rs:431`) also produces `has_sealed == false` with healthy replicas and **must** reopen immediately (`< 5 s`), because StreamManager explicitly fenced that epoch.

---

## Decision Flow

```mermaid
flowchart TD
    Query["get_streams_without_mutable_extent()"] --> Quorum{"cluster_alive_nodes >= rf_quorum?"}
    Quorum -->|No| Skip1["Skip"]
    Quorum -->|Yes| Fenced{"stream.epoch_sealed == 1? (SM seal_epoch_only)"}
    Fenced -->|Yes| ReopenNow["Queue ReopenSealedOnly immediately"]
    Fenced -->|No| Replicas{"primary_alive AND alive_count >= epoch_quorum?"}
    Replicas -->|"No (SIGTERM / crash)"| ReopenNow
    Replicas -->|"Yes (Healthy Primary)"| HasSealed{"has_immutable_s3?"}
    HasSealed -->|Yes| Skip2["Skip (flushing / CARBON-016)"]
    HasSealed -->|No| Age{"last_activity_age_secs >= 30s?"}
    Age -->|"No (< 30s grace)"| Skip3["Skip (Primary resuming deferred_successor)"]
    Age -->|"Yes (>= 30s safety net)"| ReopenNow
```

---

## Implementation Steps

### 1. Schema Update (`components/stream-manager/migrations/V1__initial_schema.sql`)
- Add `epoch_sealed TINYINT UNSIGNED NOT NULL DEFAULT 0` to `CREATE TABLE stream` right after `epoch`.

### 2. Maintain `stream.epoch_sealed` in Metadata Transitions
- **`components/stream-manager/src/metadata/extent_lifecycle.rs`** (`seal_epoch_only`):
  - Always set `epoch_sealed = 1` on `stream` within the `seal_epoch_only` transaction (whether or not `producer_state` is replaced).
- **`components/stream-manager/src/metadata/epoch_seal.rs`** (`bump_epoch_and_seal_allocate_inner`, `:231`):
  - Update `UPDATE stream SET epoch = ?, epoch_sealed = 0 WHERE stream_id = ? AND epoch = ?` so opening a new epoch atomically clears `epoch_sealed`.
- Autonomous `record_extent_sealed` (`UpdateExtentImmutable`) leaves `epoch_sealed = 0`.

### 3. Return `SealedOnlyStreamInfo` from `components/stream-manager/src/metadata/streams.rs`
- Replace the 4-tuple returned by `get_streams_without_mutable_extent` with a typed struct `SealedOnlyStreamInfo`:
  - `stream_id: StreamId`
  - `epoch: Epoch`
  - `replication_factor: u8`
  - `epoch_sealed: bool`
  - `has_immutable_s3: bool`
  - `last_activity_age_secs: i64` (computed via `TIMESTAMPDIFF(SECOND, COALESCE(MAX(GREATEST(COALESCE(e.immutable_at, e.created_at), COALESCE(e.flushed_at, e.created_at))), s.updated_at), NOW(3))`, compatible with both MySQL 8.4 and OceanBase CE).

### 4. Apply Guard Logic in `components/stream-manager/src/heartbeat_checker.rs`
- Add `const HEALTHY_BACKPRESSURE_REOPEN_GRACE_SECS: i64 = 30;` and a pure helper `should_reopen_sealed_only(info: &SealedOnlyStreamInfo, primary_alive: bool, alive_count: usize, epoch_quorum: usize) -> bool`.
- In `run_check_once` (`:424-468`):
  - Skip if `cluster_alive_nodes < rf_quorum`.
  - If `info.epoch_sealed` → queue `SweepReason::ReopenSealedOnly` immediately (no replica query needed; covers `Panic` isolation + `UnisolateNode`).
  - Otherwise query `get_replicas_with_liveness(stream_id, epoch)` and call `should_reopen_sealed_only`:
    - Unhealthy replicas (`!primary_alive || alive_count < epoch_quorum`) → queue immediately (covers `SIGTERM` `SealedOnly` + node crash).
    - Healthy replicas + `has_immutable_s3` → skip.
    - Healthy replicas + `!has_immutable_s3` + `last_activity_age_secs < 30` → skip (protects healthy Primary backpressure resume from premature epoch bumps and MySQL `1213` deadlocks).
    - Healthy replicas + `!has_immutable_s3` + `last_activity_age_secs >= 30` → queue as safety net.

---

## Verification
- Unit tests in `components/stream-manager/src/heartbeat_checker.rs` for `should_reopen_sealed_only` covering all 5 cases:
  1. `epoch_sealed = true` (Panic + unisolate with healthy replicas & `age = 0`) → reopen immediately.
  2. `epoch_sealed = false`, unhealthy replicas (`SIGTERM` / crash) → reopen immediately.
  3. `epoch_sealed = false`, healthy replicas, `has_immutable_s3 = true` → skip.
  4. `epoch_sealed = false`, healthy replicas, `has_immutable_s3 = false`, `age < 30s` (just-flushed Stage 1 backpressure) → skip.
  5. `epoch_sealed = false`, healthy replicas, `has_immutable_s3 = false`, `age >= 30s` (stale safety net) → reopen.
- Run `cargo fmt --all -- --check`, `cargo clippy --locked --workspace --all-targets -- -D warnings`, and `cargo test --locked --workspace --lib`.
