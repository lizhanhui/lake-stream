# journal

Standalone high-QD Linux `io_uring` circular ring-buffer journal crate for
`StorageClass::JournalS3`, with a portable `pwrite` + `fdatasync` fallback.

## Benchmarking against `fio`

`benches/journal_fio.rs` verifies that the journal can sustain most of the
disk's write IOPS, comparable to `fio` configured with the same `io_depth` and
block size:

```sh
# single configuration (default: io_depth=64, block_size=128 KiB, 10 s)
cargo bench -p journal --bench journal_fio

# opt-in comparison matrix: io-depth (1, 4, 8, 16, 32, 64) x
# block-size (8, 16, 32, 64, 128 KiB), 5 s/cell
BENCH_MATRIX=1 cargo bench -p journal --bench journal_fio
```

Both sides issue 4 KiB-aligned `O_DIRECT` + `RWF_DSYNC` writes at the same
queue depth: `fio --ioengine=io_uring --direct=1 --fdatasync=1 --rw=write`
with `--iodepth` / `--bs`, and `JournalConfig` with matching `io_depth` and
`max_batch_bytes = block_size`. Producers are gated closed-loop on
`CompletionSink::on_stream_durable`; the benchmark asserts every submitted
record became durable and compares journal durable batch IOPS and MB/s against
`BENCH_MIN_FIO_RATIO` (default `0.80`).

1 KiB and 4 KiB cells are skipped in matrix mode because `JournalConfig`
clamps `max_batch_bytes` to `max(BLOCK_SIZE * 2)` = 8 KiB.

### Why some cells outperform `fio` by 200%+, while others fall below 80%

These are two distinct effects, neither a counting error in the benchmark.

#### 1. SQE batching enables block-layer write merging at small block sizes

At `block_size = 8 KiB` and `io_depth = 64`, the journal reports 2–3x `fio`'s
IOPS **and** 2–3x its actual disk throughput. `/proc/diskstats` confirms this
is real coalescing rather than inflated accounting:

| @ bs=8 KiB, QD=64 | reported | disk writes/s | `writes_merged/s` | disk MB/s |
|---|---|---|---|---|
| `fio --ioengine=io_uring` | 6,031 IOPS / 47 MB/s | 6,031 | **0** | 47.1 |
| journal `WriteFixed` | 17,077 batches/s / 132.7 MB/s | **3,243** | **14,044** | 121.7 |

`strace -e trace=io_uring_enter` shows the cause:

- **`fio`'s io_uring engine submits one SQE per syscall** — 21,002 calls with
  `to_submit=1` for ~21k SQEs in 2 s. Each 8 KiB bio is dispatched before the
  next arrives, so the block layer never merges adjacent writes; the disk is
  capped at ~6k unmerged 8 KiB requests/s (~47 MB/s). Adding
  `--fixedbufs=1 --registerfiles=1`, `--sync=dsync`, `--fdatasync=1`, or
  switching to `--ioengine=libaio` all produce the same ~0 merges / ~47 MB/s.
- **The journal reactor batches ~30–34 contiguous `WriteFixed` SQEs per
  `io_uring_enter`** (`src/uring_engine.rs`, `submit_and_wait`; the `to_submit=1`
  calls are the `PollAdd` eventfd arm). With a full QD wave of adjacent ring
  offsets resident in the queue at once, the kernel merges ~4–5 adjacent
  8 KiB SQEs into ~38 KiB bios, roughly halving device requests and pushing
  115–135 MB/s.

This is a genuine advantage of the journal's contiguous ring + batched
submission design, but note that at small block sizes `fio`'s io_uring engine
is a weak baseline: it does not exercise the same SQE batching pattern even
when `io_depth` and `bs` match.

#### 2. Larger block sizes hit steady-state disk bandwidth, while short `fio` runs catch bursts

The cells that dip below 80% are concentrated at `block_size = 32 KiB` with
`io_depth = 16`/`32` (occasionally 64/128 KiB as well):

- Journal throughput is flat at ~140–148 MB/s across all cells, and is **not
  CPU-bound**: per-thread `/proc/<pid>/task/*/stat` sampling during the capped
  cell showed `en-journal-uring` at ~10% of one core and all producer threads
  idle. ~145 MB/s is this virtual disk's steady-state bandwidth net of
  `RWF_DSYNC`, superblock checkpoints, and reclaim overhead.
- `fio` is bursty on short runs: at `bs=32 KiB, QD=32` it measured 214 MB/s
  (3 s), 181 MB/s (5 s), 162 MB/s (10 s), and 165 MB/s (12 s), while the
  journal measured 141–148 MB/s in every run. Because `fio` always runs
  *before* the journal in each cell, `fio` consumes the initial write-back
  burst budget and the journal is measured immediately after in steady state.
  Extending the same cell to 12 s converges to 90.5% IOPS / 89.1% MB/s.

#### Interpretation

In steady state the journal delivers ~90–98% of `fio`'s throughput, i.e. most
of the disk's IOPS; the 200%+ figures come from SQE coalescing at small block
sizes, and the sub-80% figures come from short-run `fio` bursts ahead of a
steady-state journal measurement. For a less burst-sensitive comparison, use
a longer `BENCH_DURATION_SECS` and/or `BENCH_MIN_FIO_RATIO` tuned to the
target disk's burst behavior.
