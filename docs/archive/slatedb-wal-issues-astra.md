# SlateDB WAL review — Astra

**Reviewed:** `feat/slatedb` at `f65888e`, against `origin/develop` at `db708a5` (2026-12-23).
The original 17 tests passed. The review reproduced two additional failure modes and found a
coverage gap. Neither reproduction showed loss of a previously acknowledged write.

## A1 · High — a late enqueue can cancel a retry drain

Location: `components/slatedb-wal/src/writer.rs`, `drain`.

1. R1 is waiting for its ACK. R2 gets `OutOfOrderSequence`. R3 starts but delays its FIFO signal.
2. R1 succeeds. The worker retries R2 in order and sets `blocked` to drain outstanding work.
3. R3 reports successful enqueue but has not completed. Assigning `blocked = sent.is_err()`
   clears the drain flag, allowing R4 to start early.

Delaying R3's enqueue by 8 ms reproduced the failure of the original drain assertion. This is an
ordering and availability bug. An enqueue is not proof of durability. Latch the drain flag until
all outstanding requests retire. Exercise the signal and the ACK independently in a regression.

## A2 · Medium — an idle producer can expire under a live writer

Locations: `components/common/src/producer_state.rs`, `components/common/src/config.rs`,
`components/slatedb-wal/src/writer.rs`.

Extent nodes expire idle producer state after seven days by default. The next nonzero sequence
fails with `UnknownProducerId`, which terminates the WAL. A disposable RF3 `JournalS3` cluster
reproduced this with a 1,000 ms expiry, one confirmed write, 1,500 ms idle and a second write.
The same workload succeeded with expiry disabled. One outstanding request suffices to trigger it.

WAL and business streams share nodes. Keep node-wide expiry unchanged. A new producer ID would
start a separate deduplication and fencing history. An unknown producer does not prove an earlier
request never committed. Do not submit ambiguous operations under a new identity. If state is lost,
isolate the prior writer, reopen under a fenced epoch and reconcile the recovered prefix.

## A3 · Low — the main CI test job omits the WAL package

Location: `.github/workflows/rust.yml`. The root package is the sole default member according to
`cargo metadata`. Plain `cargo test --locked` does not execute `slatedb-wal` tests. Workspace
Clippy and the separate coverage job are not substitutes for a required test invocation. Add an
explicit `cargo test --locked -p slatedb-wal` to the main build job.

## Resolution and verification

- **A1 fixed:** the drain flag stays set until the ordered queue empties. The paused-clock
  regression `late_enqueue_does_not_cancel_retry_drain` separates R3 enqueue from its ACK.
  It failed before the fix and passed afterward. The original early-enqueue case remains covered.
- **A2 fixed for normal idle periods:** use `Config::producer_keepalive` (default 24 hours)
  well below the shortest node expiry. The writer appends empty WAL records with the next native
  sequence and unchanged identity. They advance the WAL position but not the user sequence.
  A long suspension can still require recovery. The shared-node harness used a 200 ms keepalive
  and a 1,000 ms expiry. After 1,500 ms of application inactivity the WAL write succeeded while
  the producer on an ordinary stream on the same nodes expired as expected. See the
  [deployment instructions](../../components/slatedb-wal/README.md#use-and-deployment-requirements).
- **A3 fixed:** the main Rust job explicitly invokes the locked WAL package tests. The command
  passed locally (19 tests), as did strict Clippy. The hosted CI run is separate.
- **Restart check:** with five in-flight requests, RF1, RF2 and RF3 each recovered all 128
  acknowledged two-key batches after extent-process kills with journals retained. Each accepted
  writes immediately after restart and again after a 1,500 ms idle interval. No physical power
  cut was performed.
