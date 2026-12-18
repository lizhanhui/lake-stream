# Code Review Issues (`fix/production-readiness-1`)

Reviewed commits since `69b99e30cf0f52de525d6e94122d3ca21d148d2c`:
- `31f8bc78c6137631864ad42732eaca11b1d177fa` — `test: cover staggered JournalS3 recovery and tighten readiness checks`
- `2b0ebce3ee9318087ef1404793f762793a7344ab` — `fix(journals3): preserve replayed extents across Raft elections and add readiness tests`

---

## High — CI Failures

### 1. Workspace Clippy (`-D warnings`) fails in default and `fault-injection` builds
Running `.github/workflows/rust.yml`'s lint check (`cargo clippy --locked --workspace --all-targets -- -D warnings`) fails on two sites:

- **`components/journal/src/portable_engine.rs:298-299` (`clippy::redundant-locals`):**
  When `not(lake_test_hooks)` (the default CI build), `common::fault_point!("journal.write", phys, u64::MAX)` expands to `phys`, producing `let phys = phys;`.
  - **Fix:** Inline `RING_DATA_OFFSET + (batch_lsn % ring_bytes)` directly as the normal-path argument to `common::fault_point!`.
- **`scripts/readiness/probe.rs:208,218` (`clippy::manual-is-multiple-of`):**
  `n%10==0` and `n%5==0` trigger `clippy::manual-is-multiple-of` in all `--all-targets` builds because `readiness_probe` has no `required-features`.
  - **Fix:** Replace with `n.is_multiple_of(10)` and `n.is_multiple_of(5)`.

---

## Medium — Correctness & Flakiness Risks

### 2. Non-monotonic per-secondary `replica.watermark` observation race in P0-4 RF=3
- **Locations:** `components/extent-node/src/ack_queue/consumer.rs:160`, `scripts/readiness/control.rs:46-75`
- **Issue:** `AckQueueConsumer::apply_watermark` emits `replica.watermark` for each secondary independently, `control.rs:observe` unconditionally overwrites the stored value, and `control.rs:execute` waits for exact equality (`!= Some(&condition.value)`). In RF=3, Secondary 0 can ACK `count` (waking the journal thread), and a lagging Secondary 1's ACK for `count - 1` can overwrite `replica.watermark` back to `count - 1` before the journal thread re-acquires `STATE`. Observing raw per-secondary updates also implicitly assumes `required_acks == 1`.
- **Fix:** Extract `secondary_quorum_offset()` in `AckQueueConsumer` and observe that monotonic quorum watermark in `apply_watermark`; update `control.rs:execute` to check `>= condition.value` (`is_none_or(|&v| v < condition.value)`).

### 3. Stale `baseline` in `P1-1` and `P1-2` weakens recovery checks and can flake `P1-2`
- **Location:** `scripts/test_harness/suites/readiness.py:412-428`
- **Issue:** `baseline = self.progress(active)` is captured once before fault injection / node kill.
  - In `P1-2`, the 5 ms traffic driver advances progress between capturing `baseline` and `self.down([primary])` completing, so `self.advance_all(active, baseline)` can return immediately on pre-kill progress, racing `self.call('route', ...)` before failover completes.
  - In `P1-1`, `baseline` predates the 12-second `observe()` window, so `advance_all` after `clear()` can pass on pre-clear progress.
- **Fix:** Capture fresh progress snapshots immediately after `self.clear(...)` in `P1-1` and after `self.down([primary])` in `P1-2`.

### 4. `P1-1` polls `s3.upload` hit only on the initial primary
- **Location:** `scripts/test_harness/suites/readiness.py:416`
- **Issue:** `P1-1` calls `self.hit(primary, 's3.upload')` against the initial stream owner across both fault phases (`delay_ms=750` and `fail=True`). If the stream fails over to another ExtentNode during the first phase, the second phase polls the old owner and times out even though uploads are failing on the active primary.
- **Fix:** Wait for the `s3.upload` hit on any node in `self.nodes` (`hit_any`).

### 5. SSH `ControlPath` length guard underestimates actual socket filename
- **Location:** `scripts/test_harness/ssh.py:83-95`
- **Issue:** `__init__` checks `len(bytes(self._control_dir / "cm-ffffffff")) + 17 >= 108` (an 11-byte filename), while `_control_socket` creates `f"cm-{host.name}-{host.ssh_port}.sock"` (17 bytes for `tx1:36000` and 28+ bytes for longer hostnames). Temp directories around 65–79 bytes pass the check yet still overflow Linux's 108-byte `sun_path` limit when OpenSSH appends its 17-byte temporary suffix.
- **Fix:** Use a fixed-length SHA-256 prefix in `_control_socket` (`cm-<12 hex>.sock`, 20 bytes) and check that exact filename length in `__init__`.

### 6. Potential underflow panic on empty `latencies` in `readiness_probe`
- **Location:** `scripts/readiness/probe.rs:235-236`
- **Issue:** `latencies[(latencies.len() - 1) * 99 / 100]` panics with `usize` underflow if `stop` arrives before any append succeeds.
- **Fix:** Guard `latencies.is_empty()` and return `0.0` when empty.

---

## Low — Style & Maintainability

### 7. Unformatted `traffic()` body in `scripts/readiness/probe.rs:181-239`
- **Issue:** Lines inside `jobs.spawn(async move { ... })` omit spaces around operators (`let client=...`, `errors+=1;`, `previous_epoch!=0`). `cargo fmt --all -- --check` passed only because `rustfmt` bails out when inner lines exceed `max_width`.
- **Fix:** Break long lines and format cleanly with `cargo fmt` per the Google Rust Style Guide.

### 8. `P1-3` does not verify traffic progress while the stopped node is down
- **Location:** `scripts/test_harness/suites/readiness.py:431-438`
- **Issue:** `self.advance_all(active, previous)` runs only after `self.up([node])`, rather than proving failover and continued appends while `node` is stopped.
- **Fix:** Sample progress and verify `advance_all` both after `self.down([node], sig='TERM')` and after `self.up([node])`.

### 9. `driver_signal(..., enabled=False)` writes `"0"` while `probe.rs` checks `.exists()`
- **Location:** `scripts/test_harness/suites/readiness.py:101-104`, `scripts/readiness/probe.rs:196,208`
- **Issue:** Passing `enabled=False` writes `"0"` to the signal file, which still satisfies `dir.join(name).exists()` in `probe.rs`.
- **Fix:** Remove the remote file when `enabled=False`.

### 10. Peak metric aggregation sums instead of taking `max`
- **Location:** `scripts/test_harness/suites/readiness.py:551-552`
- **Issue:** `ReadinessSuite.run_case` sums all `trial.metrics` across variants, which would sum `peak_rss_bytes` / `peak_pending` instead of taking `max` if a P1 case ever gains multiple variants.
- **Fix:** Use `max` for `peak_*` metric keys and sum for counters.
