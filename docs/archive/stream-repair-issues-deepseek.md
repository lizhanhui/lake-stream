# Code Review Issues — commit `91a6ae2` (feature/stream-repair, deepseek)

Reviewed commit: `91a6ae2f3aeab4adf8cffb4558df14c62b348692`
(`feat(stream-manager,lsctl): add automatic all-UnknownStream recovery and `lsctl repair stream` force-seal`)

## 1. `lsctl repair stream` can time out before the server finishes, then retry bumps epoch again

- **Location:** `components/client/src/stream_client/admin.rs:386`, `src/bin/lsctl.rs:86`, `components/stream-manager/src/router.rs:261`
- **Severity:** High
- **Issue:** `StreamClient::repair_stream` uses `send_request` with the default client timeout (10s in `lsctl` via `--timeout-ms` default `10_000`), while the SM router explicitly budgets at least 30s for `Opcode::RepairStream`.
- **Failure scenario:** A ForceRepair that reaches the full-timeout Primary retry or a `--all` pass over several streams exceeds 10s. The CLI reports failure while the leader continues sealing; re-running `lsctl repair stream` then repairs the now-healthy stream at its new epoch, bumping the epoch again.
- **Suggested fix:** Use `send_request_with_timeout` with at least 30s in `StreamClient::repair_stream` (or pass an explicit timeout from `lsctl` for repair commands).

## 2. Manual survivor repair can skip the promised immediate DR S3 flush

- **Location:** `components/stream-manager/src/store/seal_resolution.rs:559-572`, `components/stream-manager/src/store/seal_advance.rs:561`
- **Severity:** Medium-High
- **Issue:** `primary_lost_state` evaluates to `false` when the Primary probe timed out but the node is still marked alive. `flush_sealed_epoch_on_primary_loss` is only called when `primary_lost_state && storage_class.uses_s3()`.
- **Failure scenario:** RF=3, Primary responds slower than the 100ms probe timeout, Secondary quorum is lost, operator runs `repair stream --accept-data-loss`. ForceRepair seals from a single surviving Secondary (`SealResolutionSource::ManualSurvivor`) and advances the epoch, but the old epoch's data remains only in that Secondary's memory and no immediate DR S3 flush is scheduled, contradicting the stated guarantee for `ManualSurvivor`.
- **Suggested fix:** For `SealResolutionSource::ManualSurvivor` (or any below-quorum data-loss survivor resolution), force the DR S3 flush regardless of `primary_lost_state`.

## 3. `HealthySkipped` is unreachable in non-dry-run mode; healthy streams are mutated

- **Location:** `components/stream-manager/src/store/repair_stream.rs:448` (and `repair_stream.rs:375`)
- **Severity:** Medium
- **Issue:** `execute_stream_repair` always calls `seal_and_advance_epoch_with_mode(..., SealMode::ForceRepair, ...)` without checking whether the stream is already healthy. `RepairOutcome::HealthySkipped` is only produced by `inspect_stream_for_repair` during dry-run.
- **Failure scenario:** `lsctl repair stream <healthy-id> --accept-data-loss` reports `HealthySkipped` in dry-run, but the real run fences the Primary and bumps the epoch. With `--all`, a stream repaired between `find_stuck_streams` and execution is also re-sealed unnecessarily.
- **Suggested fix:** Before invoking ForceRepair, perform the same healthy / metadata-reopen checks as `inspect_stream_for_repair` and return `HealthySkipped` (or the already-advanced result) when no repair is needed.

## 4. Metadata-floor recovery always reports `data_loss = true`, even when no unflushed extent was lost

- **Location:** `components/stream-manager/src/store/seal_resolution.rs:695`
- **Severity:** Medium-Low
- **Issue:** `resolve_durable_metadata_floor` hardcodes `data_loss: true`.
- **Failure scenario:** `ManualMetadataFloor` on a stream whose epoch extents are already `Flushed` (`lost_unflushed_extents == 0`) returns `RepairOutcome::RepairedFromMetadataFloor` with `data_loss = true`, prints `DATA_LOSS: yes`, and increments `sm_data_loss_seals_total`. The same happens for `AutoAllUnknownStream` when the active extent has no records.
- **Suggested fix:** Derive `data_loss` from `lost_unflushed_extents > 0` (or whether unflushed data was actually truncated), and only increment the data-loss counters when actual loss occurred.
