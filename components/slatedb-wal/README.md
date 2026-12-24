# SlateDB WAL on Lake Stream

`slatedb-wal` is a Lake Stream workspace member. It uses the native Rust client and the same
idempotent producer machinery as Kafka, without the broker or Kafka wire protocol. SlateDB is
pinned to the Git revision exposing its custom WAL traits. Use the `slatedb_wal::slatedb`
re-export to avoid mixing types from different builds. See the [design review](../../docs/plan/slatedb-wal.md).

## Use and deployment requirements

**One externally serialized writer, one dedicated stream per fresh database generation.**
Use `Config::new(name, nonzero_generation)` with a unique 128-bit generation. Set
`replication_factor` and `storage_class` before provisioning. Default: RF3 `JournalS3`.
`S3` and `Memory` require `allow_volatile = true`: a successful wait in those modes can mean
replicated RAM only. Never select them for a power-loss guarantee. `Memory` eviction can also
remove the header, preventing reopen.

**Shared extent nodes:** keep the normal node-wide producer expiry. Only the WAL stream must be
exclusive. Set `Config::producer_keepalive` well below the shortest expiry on any eligible node,
including replacements. The default is 24 hours against Lake Stream's seven-day default. Allow
margin for scheduler pauses, network delays and failover. The native client cannot discover this
setting. An idle writer appends one 52-byte empty frame per interval, plus transport and storage
overhead. It uses the same producer ID and epoch, consumes a producer sequence and WAL position,
and does not advance the SlateDB user sequence. Active traffic suppresses keepalives.

A long suspension or state loss can still cause `UnknownProducerId`. This is **not** proof that
prior attempts were absent. The writer fails closed: isolate the old owner, reopen the same WAL
under a new manifest epoch and reconcile unknown results before retrying. Never replay requests
under a fresh producer ID or reset sequences in the current epoch. Neither preserves deduplication
and fencing across the change.

1. Create an `Arc<ClusterClient>` and call `LakeWal::create(client, config)` once. Persist the
   exact config, returned `stream_id()`, cluster and SlateDB database path as one binding before
   accepting requests. Recover partial provisioning explicitly; never replace a missing stream.
2. After isolating the prior owner and resolving any interrupted Lake Stream epoch, use
   `LakeWal::open(client, config, id)` on restart. This verifies the name, numeric ID, generation,
   declared RF and class against the original stream header. It does not independently attest
   current physical replica placement. Protect the binding from administrative changes.
3. Install `Db::builder(path, store).with_wal_writer(Box::new(wal.clone()))`. Keep WAL enabled.
   Supply `Arc::new(wal.clone())` to `with_wal_reader` on independent readers and `with_wal_gc`
   on the GC builder. Use the same backend on every open. Clone and deletion via `WalAdmin` are
   unsupported; do not let default object-store WAL tools manage the database.
4. Await `WriteHandle::await_durable()` before reporting success. On an unknown outcome, recover
   before issuing new work. Application retries across sessions still need operation IDs. Close
   cleanly when possible. See [the runnable example](examples/wal_probe.rs).

## Format and safety limits

- Offset 0 is a permanent binding, not a WAL file. Positive stream offsets equal WAL file IDs.
  Unlike the initial plan, each writer opens with an empty fence file. Data frames each encode
  one SlateDB sequence and all its rows, with generation, epoch, ID, timestamps, tags and CRC32.
  **Validate batch sizes before `Db::write`.** An oversized frame fails `WalWriter::append` and
  terminates the current SlateDB instance, not just the offending write. Reopen after resolving
  outstanding writes. For a conservative estimate, allow 52 bytes per frame plus 26 bytes per row
  and all key/value bytes. Stay within `MAX_FRAME_BYTES` (1 MiB) and the native RPC/journal limits.
- Empty fences use the offset assigned by Lake Stream. The decoder accepts earlier empty fences
  with stale lower-bound positions, but data positions must match exactly. **Upgrade every reader
  before the first new writer opens.** Older readers reject the zero position in new fences.
- With pipelining, client retries can arrive out of order after a disconnect or primary change.
  For an explicit `OutOfOrderSequence`, the adapter retries the identical request once after
  all predecessors succeed. Repeated rejection, fencing or an unresolved error closes the writer.
  No later success can advance durability across that failure. Reconcile outcomes before retrying.
- A 16 MiB, 4,096-slot FIFO groups entries into RPCs. `Config::max_in_flight` sets a runtime
  RPC limit from 1 (default) to 5. The producer retains five **sequenced entries**, not five
  arbitrary groups: all outstanding requests combined may use at most five entries. A group of
  three leaves two credits. FIFO enqueue permits the next send, never a durability notification.
  Only contiguous, validated ACKs return credits and advance the durable prefix. A failed request
  closes the writer without reporting later successes; those writes can still appear on recovery.
  Producer ID 1 is reserved on this private stream. Epoch 0 creates the header. The SlateDB writer
  epoch becomes a checked signed 16-bit producer epoch. Sequence 0 fences; data starts at 1.
  Reopen before signed 32-bit sequence exhaustion. Migrate before epoch 32,768. The native retry
  window is finite and producer state can expire. Epoch checks do not fence the manifest and WAL
  atomically. Do not enable automatic writer takeover or allow alternate producers.
- Recovery snapshots an active primary's committed tail, appends the fence and verifies the new
  tail. It streams complete frames from `replay_after_wal_id + 1` through the fence. Reads are
  primary-bounded on mutable extents. Gaps, foreign frames and sequence regressions fail closed.
- Retention relies on dirty-only periodic L0 memtable flushes (`HostConfig::l0_flush_interval_secs`,
  default 300s) combined with StreamManager's standard age-based retention (`metadata_retention_secs`).
  `LakeWal::fence_and_init` replays from `manifest.replay_after_wal_id + 1`, tolerates `trim_offset > 0`
  once old extents have aged out after L0 flush, and fails closed with `WalError::WalTruncated` if
  `trim_offset` ever exceeds `replay_after_wal_id + 1` or any pinned checkpoint range. Keep
  `metadata_retention_secs` well above `l0_flush_interval_secs` plus the maximum offline recovery
  window. Local journal ring reuse after extent upload is independent of logical WAL retention.

## Verification

Run from the repository root with `flatc` on PATH. The local harness needs Linux journal support,
Python 3, temporary disk space and the two release server binaries. It creates isolated loopback
processes, a single-node Raft SM, temporary journal files and a filesystem object store.

```sh
cargo test --locked -p slatedb-wal
cargo build --release --locked --bin stream-manager --bin extent-node
cargo build --release --locked -p slatedb-wal --example wal_probe
for rf in 1 2 3; do
  python3 components/slatedb-wal/tests/local_cluster.py --rf "$rf" --samples 2000
done
```

Use `--bench-only --storage-class s3` or `memory` to test weaker modes. For non-default Cargo
target directories override `--probe` and `--servers`. The harness intentionally kills only its
own extent-node processes. The `recover` probe explicitly seals the old epoch. Run it only on
these disposable streams, never against an existing shared database.

## Observed local results (2026-12-23)

One release-mode run per RF, all processes on one host. The seed process submitted groups of 16
writes and awaited all 128 two-key batches. Retrying the last five entries returned their original
positions. An older producer epoch was rejected. Neither changed the tail. The writer exited without
closing while the extent was mutable. The harness checked that there were no local SlateDB SSTs,
killed all extent-node processes, preserved their journals and restarted them. All 384 acknowledged
batches across the three runs were recovered and all three new writers obtained a post-restart ACK.
This simulation keeps SM running. It does not test a physical power cut or destroyed disks.

The separate timing phase used 2,000 sequential one-key writes per RF, each with a 1 KiB value,
from `Db::write` submission through `await_durable`. No broker, remote network or external S3.

| JournalS3 RF | writes/s | p50 ms | p95 ms | p99 ms | p99.9 ms |
|---|---:|---:|---:|---:|---:|
| 1 | 1299.1 | 0.720 | 1.040 | 1.350 | 5.761 |
| 2 | 1263.1 | 0.734 | 1.063 | 1.629 | 7.004 |
| 3 | 1264.6 | 0.727 | 1.082 | 1.802 | 7.128 |

These are smoke measurements, not production SLOs. The p99.9 estimate has very few samples.
RF2 `S3` and `Memory` also completed 100 benchmark-only writes each; these are weaker ACKs.

## Pipelining experiment

Set `config.max_in_flight = 5` to overlap RPCs on a shard. The default stays at 1. To reproduce
one case after building the probe, run `python3 components/slatedb-wal/tests/local_cluster.py
--rf 3 --depth 5 --in-flight 5 --samples 4000`. `--depth` is the number of independent application
writes (each awaits durability); `--in-flight` limits native RPCs per WAL. An RPC may carry multiple
writes. These are limits, not measurements of simultaneous requests. The seed phase uses depth 16.

One local release run per cell, RF3 JournalS3, 4,000 sequentially numbered 1 KiB values per case,
closed-loop load, latency from submission to successful durability wait:

| Application depth | RPC limit | writes/s | p50 ms | p99 ms |
|---:|---:|---:|---:|---:|
| 1 | 1 | 1299.8 | 0.716 | 1.461 |
| 1 | 5 | 1275.2 | 0.734 | 1.464 |
| 5 | 1 | 4110.0 | 1.250 | 2.268 |
| 5 | 2 | 4246.3 | 1.032 | 2.580 |
| 5 | 5 | 6388.8 | 0.735 | 1.364 |
| 16 | 1 | 6329.8 | 2.349 | 4.787 |
| 16 | 5 | 6274.0 | 2.348 | 5.365 |

At depth 5, overlap reduced waiting behind an earlier journal sync. At depth 1 there was no such
wait. At depth 16, full groups can already use the entire retry window. Do not assume that a higher
RPC limit always reduces tail latency. With five allowed RPCs the RF3 restart scenario also checked
retry deduplication, stale epoch rejection, 128 recovered two-key batches and a post-restart write.
