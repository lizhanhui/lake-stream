# JournalS3 RPO suite issues — DeepSeek

**Reviewed:** 2026-12-17 · uncommitted working tree on `develop` at `5eaf479` · `J1`–`J3` harness and bench changes in `scripts/test_harness/suites/sla.py`, `examples/failover_bench.rs`, and docs.

**Verification baseline:** `cargo check --example failover_bench`, `python3 -m unittest discover -s scripts/test_harness/tests`, and the `J1,J2,J3` `--dry-run` all pass. The issues below are from code inspection.

## Findings from code inspection

### 01 · P2 · Harness timeout is shorter than the bench's worst-case failure path

**Source:** `scripts/test_harness/suites/sla.py:601-608`, `examples/failover_bench.rs:1009`, `examples/failover_bench.rs:1045`.

After `RESTART_START`, the harness kills the bench after 180 s. The bench can spend up to `3 × 45 s` in `seal_initial_epoch` (three streams, 45 s deadline each) or, when all seals succeed, up to `3 × 60 s` in `wait_prekill_extent_flushed`, plus post-recovery append retries and verification. A genuine flush failure can therefore be turned into a harness timeout `ERROR` instead of a parsed `FAIL`. The timeout path raises before writing `driver_log_local` (line 607-608), so the report loses the parsed `VERIFY_SUMMARY` diagnostics.

**Fix and acceptance test:** Make the harness deadline exceed the sum of the bench's internal deadlines (or derive it from them), and copy the remote bench log before killing/raising. Test with a forced flush timeout and assert the result is a `FAIL` with parsed invariants, not an `ERROR`.

### 02 · P3 · `JOURNAL_RPO` metrics are synthetic, not observed

**Source:** `examples/failover_bench.rs:1191-1196`.

`pre_kill_acked` and `post_recovery_appends` are computed from configuration rather than from actual acked/append results. `post_recovery_appends` still prints the full configured count when `append_ok == false` because post-recovery appends failed. The reported metrics do not match what was actually ACKed.

**Fix and acceptance test:** Capture the pre-kill `acked` count before the outage and count successful post-recovery appends. Test a failed post-recovery append and assert the printed metric reflects the actual count.

### 03 · P3 · Post-recovery offsets overwrite pre-kill expectations in the verify map

**Source:** `examples/failover_bench.rs:1118`, `examples/failover_bench.rs:1186`, `examples/failover_bench.rs:391-470`.

Both pre-kill and post-recovery appends insert into `rt.acked` keyed by offset. If recovery reuses an offset from the pre-kill range, the post-recovery payload replaces the expected pre-kill seq, and `verify_all_streams` can report `missing_acked = 0` for that offset. The current `wait_prekill_extent_flushed(..., record_count)` check guards the prefix-loss case, but the oracle is fragile for an RPO test.

**Fix and acceptance test:** Keep pre-kill expectations separate from post-recovery append results, or assert new offsets do not collide, and verify both sets explicitly. Inject an offset-reuse recovery and assert the bench fails.
