# Broker key-value state with SlateDB and a Lake Stream WAL

**Motivation.** A broker needs to answer “which messages follow this offset?” and “what is the
current state of this client, message or delivery?” Lake Stream handles the first question well.
An MQTT reconnect needs a session and pending exchanges by client ID. An SQS-style receive must
claim a visible message and reject obsolete receipt handles. An AMQP broker tracks unsettled
deliveries. Replaying a message stream on every lookup or maintaining a private RAM map per broker
cannot provide these semantics across restarts and different front ends.

**Proposal.** Give broker protocols a shared, durable key-value (KV) service backed by embedded
SlateDB shards. Keep message bodies in Lake Stream. Use separate Lake Stream streams as the
write-ahead logs (WALs) for those shards. The WAL is a means to provide fast state transitions,
not the broker-facing API. Evaluate against the existing SQL implementation, not only SlateDB's
built-in WAL. Start with MQTT; SQS and AMQP below are prospective workloads, not shipped features.

**Decision: prototype a single broker-state shard and the native Rust adapter. Do not enable
automatic writer takeover or replace production SQL state yet.**

A SlateDB writer can acknowledge durable writes without waiting for an object-store PUT.
Use one dedicated Lake Stream `JournalS3` stream per database generation, with replication factor
(RF) 3. Wait for the primary's synchronized journal and the replication quorum. Leave the LSM tree,
transaction validation, MemTable flush, compaction and manifest publication in SlateDB.

This moves the cost of a synchronous object upload off the normal commit path. It does not make
RAM persistent, provide three on-disk copies, or remove object storage from recovery and sustained
operation. The expected latency improvement and the combined system's power-loss behavior need
measurement. The hardest correctness problem is ownership across two independently writable stores.

| Review baseline | Scope |
|---|---|
| 2026-12-23 | Source evaluation and proposed design. No adapter, new measurements or power-cut results in this review. |
| Lake Stream `0.28.0`, `db708a5` | This repository. Links below refer to the reviewed tree. |
| SlateDB `slatedb-main`, workspace version `0.18.1` | Local source snapshot without Git metadata. Paths prefixed `slatedb/` are relative to its workspace. Pin the actual source revision before building; do not assume the published crate has these hooks. |
| Initial deployment | Fresh database, one externally isolated writer, private stream, retained disks, durable StreamManager metadata, no automatic trim. |
| Production blockers | Cross-store fencing, verified recovery under the required failure model, bounded retention and a measured durable-write SLO. |

## Contents

- [Broker state model and first use case](#broker-state-model-and-first-use-case)
- [1. What counts as a durable write](#1-what-counts-as-a-durable-write)
- [2. Architecture and alternatives](#2-architecture-and-alternatives)
- [3. SlateDB integration points](#3-slatedb-integration-points)
- [4. Lake Stream durability and evidence](#4-lake-stream-durability-and-evidence)
- [5. Record format and numbering](#5-record-format-and-numbering)
- [6. Append, group commit and flush](#6-append-group-commit-and-flush)
- [7. Writer fencing and retry semantics](#7-writer-fencing-and-retry-semantics)
- [8. Recovery and independent readers](#8-recovery-and-independent-readers)
- [9. Retention, checkpoints and administration](#9-retention-checkpoints-and-administration)
- [10. Latency, throughput and sizing](#10-latency-throughput-and-sizing)
- [11. Failure matrix and verification](#11-failure-matrix-and-verification)
- [12. Operations, migration and rollout](#12-operations-migration-and-rollout)
- [13. Implementation milestones and open decisions](#13-implementation-milestones-and-open-decisions)

## Broker state model and first use case

### Where KV belongs

> **Historical context:** This design note reflects the pre-cutover baseline when
> `MqttStateStore` used MySQL/OceanBase. All MQTT metadata (`NS 1..=6`: retained,
> Wills, sessions, shared cursors, and discovery indexes) has since moved to
> zero-SQL Partition KV; see [`mqtt-metadata.md`](mqtt-metadata.md).

Today [BrokerContext](../../components/broker-core/src/lib.rs#L61) combines a partition log manager,
SQL metadata, routing, membership and coordination. `MqttStateStore` originally
used the MySQL/OceanBase pool while [RetainedStore](../../components/protocol-mqtt/src/retained/store.rs)
also maintains a topic index. The [earlier metadata design](mqtt-metadata.md) deliberately removed
TiKV and a generic KV layer. Reintroducing a database is justified only if it improves the broker's
state workload enough to pay for ownership, recovery, compaction and the additional network hop.
It is not a claim that SQL cannot provide these semantics.

```text
      MQTT today       SQS-style API / AMQP in future
          |                        |
          +----- broker-core typed state client -----+
          |                                         |
          | payload append / fetch              route by logical shard
          v                                         v
    Lake Stream data streams               current state owner (one per shard)
    durable payload references             embedded SlateDB + operation executor
                                                 |                 |
                                    dedicated JournalS3 WAL      L0 + manifest

    Existing SQL / control plane: membership, shard directory, catalog, routing
    Lake Stream SM metadata: independently recoverable, never stored in this KV
```

Use a bounded number of logical shards, not a database per connection, topic or queue. Start with
one owner process. Later, a broker or dedicated worker can host several owners. Stateless front ends
route commands to the owner through a proposed RPC, not a local writable `Db` per broker. Use a
stable virtual-shard map and a monotonically versioned directory. Reject old routes and retry with
the original request identity. Serve ownership-sensitive reads at the current owner, not a lagging
`DbReader`. A cached route is not proof of authority. The owner must stop serving if it loses authority.

Keep SQL membership, ATG, catalog, security, producer allocation and cross-broker route checkpoints
unchanged initially. Never make Lake Stream start, locate its journal or discover its primary through
SlateDB backed by that same stream. Use native storage RPCs, not a broker topic whose creation or
authorization depends on the KV layer. This avoids circular startup and failure dependencies.

### Protocol requirements and key placement

The layouts below are illustrative. Prefix every key with schema version, tenant and domain. Use
unambiguous length-delimited or escaped key parts, ordered byte encodings for time and offsets,
and non-reusable resource generations. Do not concatenate raw topic names with `/` as a delimiter.

| Workload | Candidate keys and placement | Atomic operation and invariant |
|---|---|---|
| MQTT session | `session/client`, `sub/client/gen/filter`, `cursor/client/gen/stream`, `floor/client/gen/filter` on the client shard | Acquire or resume a session, fence the old connection, preserve monotonic cursors. Clean Start changes the state generation; normal reconnect must retain eligible children. |
| MQTT QoS | `out/client/gen/packet`, `in2/client/gen/packet` | Validate session epoch, packet phase and packet-ID reuse. Persist the next handshake state before a reply that depends on it. |
| MQTT retained | `retained/topic` by tenant and topic range | Replace or delete the current value. Preserve metadata, expiry and wildcard semantics. Topic-range placement favors prefix queries; `+` and `#` still need matching and may span shards. |
| MQTT Wills | `will/client/gen` and `due/time/client/gen` on the same shard | Authoritative claim checks epoch, cancellation and lease. A due-index hit alone cannot authorize a publish. |
| SQS-style queue | `msg/queue/id`, `ready/queue/time/id`, `leased/queue/deadline/id`, `dedup/queue/id` | Atomically move ready to leased, increment delivery generation and persist receipt state before responding. Check the latest receipt on delete or extension. Requeue expired leases conditionally. |
| SQS-style FIFO | `head/queue/group`, `member/queue/group/seq` | Keep each group under one owner. Do not claim later members before the head permits progress. Specify the deduplication horizon. |
| AMQP | `delivery/queue/generation/id`, `unsettled/link/gen/tag`, queue retry indexes | Settle or requeue once per valid delivery incarnation. Map channel/link scope and acknowledgment ranges for the chosen AMQP version. Do not treat every transient channel as durable. |

### First slice: retained state, then a fenced cursor

Start with a shadow of retained put, get, delete, batch get and bounded prefix scan. Compare results
with [the SQL operations](../../components/protocol-mqtt/src/store.rs#L1684) using the same logical
read time. Test empty-payload deletion, expiry, wildcard filtering, system topics and concurrent
replacements. Keep the existing matcher and cache as derived state. Rebuild after restart and reject
stale invalidations by revision. Retained topics are a good first slice because the primary lookup
is a single key. They do not establish that session transactions are correct.

Next port [monotonic cursor updates](../../components/protocol-mqtt/src/store.rs#L1061) together
with the authoritative session lease for a test tenant. The SQL implementation locks and verifies
the [parent session epoch](../../components/protocol-mqtt/src/store.rs#L1974). An SQL lease check
followed by an unrelated KV write is not equivalent. Keep both in one authority or stay on SQL.

Example: client C moves from broker A to B. Session epoch changes from 8 to 9 while A still has a
pending cursor flush. At the owner, serialize the following commands or use transactions with an
explicit read/write conflict on the authoritative session record:

1. Acquire the session at epoch 9 and persist the resulting generation, owner and request result.
2. Reject A's later `AdvanceCursor(C, epoch=8, offset=120)` even when the stored offset is 100.
3. Accept B's `AdvanceCursor(C, epoch=9, offset=110)` and store `max(old, 110)` with its request ID.
4. After durable success, retry the same command through a different broker. Return the recorded
   result without advancing again. A read of the recovered state must return 110, not 120.

A `WriteBatch` provides atomic mutations, not a compare-and-swap on a prior unlocked read. Start
with a per-shard serialized executor. Do not release conflicting reads or effects before durability.
For transactional writes, `slatedb/src/db_transaction.rs:577` returns `Option<WriteHandle>`; wait
on the handle for a real mutation. Do not infer serializable range locking from key conflicts.
For scans followed by a claim, recheck the candidate and a shared guard under the owner. Replace
SQL cascades with generation changes and safe asynchronous cleanup. Maintain expiry and owner
indexes in the same batch as their primary records. TTL alone does not trigger a Will or redelivery.

### Two logs do not form one transaction

A message append and a KV commit are independent even on the same Lake Stream cluster. For a
queue send that needs both, give the operation a stable ID and a single assigned shard:

1. Persist an intent and deduplication key. Append the payload to a private data stream with a
   recoverable identity. Do not expose this raw stream as a queue of already-committed sends.
2. With the durable payload reference, atomically install the ready index, message record and final
   result, and clear the pending intent. Wait for KV durability before confirming the operation.
3. On restart, reconcile pending intents. Resolve unknown payload results by ID or a durable index;
   never invent a new send on timeout. A crash after the final commit must return the saved result.
   Without durable lookup or deduplication, exactly-once publication is not established.
4. Pin the data until the last reference, redelivery and restore window end. The message stream's
   retention is independent of the state WAL. A durable pointer to a truncated message is data loss.

This path costs two KV barriers and a data append. For small retained values, storing the value
inline removes the cross-log write at the cost of more WAL and LSM bytes. Start there. For Wills
or fan-out, commit an outbox item with state and require idempotent downstream handling. Avoid
publishing from the shadow backend. Define the protocol ACK point separately for every QoS phase.
No custom WAL can make arbitrary broker side effects atomic by itself.

## 1. What counts as a durable write

Consider `put(A)`, `put(B)`, a successful WAL flush, `put(C)` and a sudden loss of the SlateDB
host. No MemTable has reached L0. The WAL can restore A and B. If C was only in the process, it is
lost. A WAL that has been uploaded but not yet incorporated into L0 is different from an unflushed
in-memory WAL buffer. Only the former survives the loss of that memory.

In this SlateDB snapshot, `put`, `write` and `delete` return a `WriteHandle`. With the proposed
buffered adapter, success at that point means local admission, not remote durability. Define the
application contract explicitly:

```rust
let handle = db.put(b"account/7", b"updated").await?;
handle.await_durable().await?;
// Only now may the service report durable success to its caller.
```

- **Safety objective:** after any covered fault, recovery preserves every acknowledged batch in
  commit order. Later overwrites, deletes and TTLs still apply. A batch never becomes partially visible.
- **Unknown outcome:** an unacknowledged operation may have committed. A timeout is not a rollback.
  Reconcile its identity before resubmitting a non-idempotent operation such as a merge.
- **Visibility:** `DurabilityLevel::Memory` is the default. It can expose accepted but unflushed rows.
  Use `durability_filter: DurabilityLevel::Remote` for reads that must exclude those rows. Verify
  reads and scans in the adapter tests. Here the durable frontier means Lake Stream commit, not proof
  that an S3 object already exists. Describe this change to users of the database.
- **Availability:** when the committed prefix cannot be established, stop or wait. Serving an older
  database as current is a loss of acknowledged state even when the missing bytes still exist.

This proposal does not add multi-writer transactions, guarantee exactly-once client requests, or
promise zero recovery time. It does not cover permanent destruction of all durable copies.

See [SlateDB writes](https://slatedb.io/docs/design/writes/), `slatedb/src/db.rs:2130–2210` and
`slatedb/src/config.rs:248–279`.

## 2. Architecture and alternatives

```text
                    Application (wait for durable success)
                                      |
             SlateDB serial write task: validate and assign sequence
                                      |
                 +--------------------+---------------------+
                 | 1. accept whole batch                    | 2. apply locally
                 v                                          v
           LakeStreamWalWriter                          MemTable
           bounded, ordered queue                           |
                 | native append_entries                    | freeze, upload L0
                 v                                          v
       Lake Stream primary ExtentNode                 SlateDB object store
                 |                                  SSTs, manifests, compaction
         +-------+---------+                               ^
         v                 v                               |
    journal sync       secondary quorum             publish only through
         |                 |                       durable SlateDB sequence
         +-------+---------+                               |
                 v                                         |
         durable prefix ACK ---> WalFlushed --> SlateDB oracle + waiters

     Independently: sealed Lake Stream extents --> object storage --> ring reuse
```

SlateDB remains the authority for transaction order, MVCC, merges, timestamps, compaction and
logical database snapshots. Lake Stream orders opaque batches and supplies durable storage for the
unmaterialized suffix. StreamManager (SM) controls extent placement, sealing and recovery. The
adapter translates positions and durability events. It must not implement a second transaction layer.

| Option | Advantage | Drawback and decision |
|---|---|---|
| Tune the built-in WAL | No extra cluster, one recovery system. | Smaller timers increase PUT demand. An object PUT remains on the path. Keep as baseline and prefer it if it meets the SLO. |
| `with_wal_object_store` | Reuses SlateDB's SST WAL format. | An object-store implementation must reproduce object naming, listing, conditional creation and range reads. It retains SST construction and flush scheduling. Not the native stream interface. |
| External log before SlateDB with `WriteOptions::seqnum` | Useful when a business event log is already authoritative. | Must account for rejected transactions, retries, order, TTL and merges outside SlateDB. The raw request may differ from the validated row batch. |
| Disable WAL and await L0 | Simple recovery from manifests. | Requires flushing data and publishing a manifest for the durability barrier. Poor fit for sparse, latency-sensitive writes. |
| Lake Stream via Kafka | Standard clients and existing load tests. | Adds broker scheduling, protocol and producer configuration. Does not remove the ownership or replay requirements. |
| **Native custom WAL** | Consumes SlateDB's validated rows, reuses its replay loop and avoids per-commit object PUTs. | Operate an additional storage service and implement a correct adapter. Recommended experiment. |

Do not dual-write independent logs and report success on the first response. Lost responses and
partial success would leave two histories without an authoritative reconciliation rule.

## 3. SlateDB integration points

`rfcs/0030-pluggable-wal.md` is marked Draft, but the reviewed checkout already exports `wal`,
`RowEntry` and `ValueDeletable`. `slatedb/tests/custom_wal.rs` uses the public API outside the
library. Start with a separate crate, provisionally `slatedb-lake-stream`. A prototype should not
require changes to SlateDB. Production fencing may require coordination changes in either project.

| API or path | Responsibility of the adapter |
|---|---|
| `DbBuilder::with_wal_writer` | Install the initializer, not an object-store shim. Keep WAL enabled. If disabled, the builder closes the initialized writer. |
| `WriterInit::fence_and_init(&mut WriterManifest)` | Validate database binding, establish exclusive ownership, resolve the durable tail, return `WriterInitResult { replay_iterator, wal_writer }`. |
| `WalWriter::append` | Accept one atomic batch. Preserve every row, sequence and timestamp. Reject permanently oversized input before reserving an ID. |
| `flush`, `request_flush`, `should_flush_memtable` | Expose precise barriers. Trigger background progress and optionally bound the replay backlog. |
| `WalObserver::status`, `subscribe` | Expose a coherent snapshot and publish `WalFlushed` or terminal `WalClosed`. Track estimated bytes and buffered entries for backpressure. |
| `WalIterator::next` | Emit ordered `WalRows` with a conservative complete-file watermark. Never split a sequence. |
| `WalReader` | Implement bounded ranges, unbounded tailing and last-file discovery for `DbReader`. |
| `WalGc`, `WalAdmin` | Respect retained manifest ranges, support dry runs and implement or explicitly reject unsupported administrative operations. |

### Wiring and source map

Illustrative registration, not a compiled adapter. `lake_init` is the proposed implementation.
Use the test settings for an isolated experiment; in production configure compaction, readers and
GC deliberately. Do not turn off the WAL to install this backend.

```rust
let db = Db::builder(path, object_store)
    .with_settings(settings)
    .with_wal_writer(Box::new(lake_init))
    .build()
    .await?;
```

| File in the SlateDB checkout | What to verify during implementation |
|---|---|
| `slatedb/src/lib.rs:80–98`, `types.rs:18–29,166–174` under the same directory | Exported row, value and WAL types. No need to parse the default SST format. |
| `slatedb/src/db/builder.rs:285–291, 675–698, 873` | Initializer injection, enabled/disabled handling and startup replay. |
| `slatedb/src/fence.rs:94–125`, `slatedb/src/wal/mod.rs:135–164` | Manifest claim precedes custom WAL initialization. Read the cross-store exclusion rules before implementing takeover. |
| `slatedb/src/batch_write.rs:250–354, 391–433` | Sequence assignment, transaction checks, row construction, atomic append, MemTable insert, write handle, freeze and checkpoint cutoffs. |
| `slatedb/src/wal/mod.rs:168–399` | Status events, flush ID contract, iterator, reader, GC and admin traits. |
| `slatedb/src/db.rs:459–544, 2196–2210`, `slatedb/src/oracle.rs:61–64` | Restore and advance the durable sequence. A high notification cannot be undone by a later lower one. |
| `slatedb/src/wal_replay.rs:79–163` | Replay only rows above the manifest L0 sequence. Split replay tables between complete batches. |
| `slatedb/src/memtable_flusher/manifest_writer.rs:463–475, 522, 703–717, 855–864` | Bound L0 publication by durability. Persist replay progress, L0 sequence and next WAL ID. |
| `slatedb/tests/custom_wal.rs:347–500` | Adapt the basic recovery, independent reader, GC and clone tests. Their in-memory backend is not a distributed ownership protocol. |

## 4. Lake Stream durability and evidence

### 4.1 Choosing a storage class

| Class | Successful append means | Consequence for this use |
|---|---|---|
| `Memory` | Volatile replication according to RF; data can expire. | Reject. Not a persistent log. |
| `S3` | Replicated RAM before asynchronous upload. | Can tolerate loss of the SlateDB host while the service survives. All-replica RAM loss before upload can discard the tail. Reject for a shared power-loss requirement. |
| `JournalS3` | Primary disk durability plus required secondary acknowledgments. Sealed extents upload later. | Select. Verify the journal volume and actual class at startup. Never downgrade on an error. |

For RF greater than one, [the ACK queue](../../components/extent-node/src/ack_queue/consumer.rs#L90)
computes the lower of the primary's journal offset and the replication quorum offset. Neither alone
suffices. At RF1 only the journal is required. Internally distinguish inclusive assigned positions
from the exclusive high watermark returned to the client. Do not add one twice.

| RF | Required for normal `JournalS3` ACK | Ordinary secondary fallback when primary cannot answer |
|---|---|---|
| 1 | Primary disk | No independent secondary. Recover the retained journal or previously durable data. |
| 2 | Primary disk + 1 of 1 secondary in RAM | Need the remaining secondary. |
| 3 | Primary disk + 1 of 2 secondaries in RAM | Can write past one slow secondary. Normally need both secondaries to resolve an unavailable primary. |

The fallback quorum must intersect every possible prior write quorum. It is not the number of
secondary ACKs needed on the write path. See [replica ACK count](../../components/extent-node/src/store/types.rs#L114)
and [fallback seal quorum](../../components/stream-manager/src/store.rs#L610).

### 4.2 Persistence path and restart

1. The primary assigns ordered offsets. The [batch path](../../components/extent-node/src/store/append/raw_batch.rs#L338)
   reserves journal space and initializes the ACK queue before asynchronous journal completion.
   A one-entry request follows the [single-entry path](../../components/client/src/stream_client/data.rs#L211).
   Test both. Do not infer the behavior of one from the other.
2. On Linux the [journal reactor](../../components/journal/src/uring_engine.rs) uses fixed writes
   with `RWF_DSYNC` or a linked data sync. Direct I/O is not itself a durability barrier.
   Require storage that honors successful sync through the filesystem, hypervisor and device cache.
3. The primary waits for both independent frontiers. Only a successful RPC response is a candidate
   durability event. A queued frame, an assigned position or a secondary read is not one.
4. On startup [journal replay](../../components/extent-node/src/store/journal_replay.rs#L71)
   reconstructs and fences old primary epochs before accepting traffic. SM reconciles these with
   authoritative extent metadata. A secondary quorum can constrain a restarted primary's local tail.
   When every secondary reports `UnknownStream`, [seal resolution](../../components/stream-manager/src/store/seal_resolution.rs#L385)
   can use the journal-recovered primary. Unreachable does not mean `UnknownStream`.
5. Missing journal evidence is not proof of an empty stream. The automatic all-unknown truncation
   path [excludes journal streams](../../components/stream-manager/src/store/seal_resolution.rs#L459).
   Never invoke a data-loss repair automatically. The [eager initialization design](eager-journal-initialization.md)
   explains why even an unwritten successor matters during a second outage.

### 4.3 Evidence and its limits

The [J1–J3 results](../testing/sla.md#L74) report 384 acknowledged pre-kill records per case,
three replication factors and two metadata backends (MySQL and Raft): **2,304 pre-kill ACKs,
zero missing, corrupt or gapped records**. Each run then verified 15 new appends. The 90 new
appends are not part of the pre-crash count. Raft J3 observed three of four sealed extents flushed
at the snapshot, not complete convergence.

This is a process-kill campaign with retained disks and no pre-kill extent upload, not a hardware
power cut or a SlateDB test. [Integration tests](../../tests/journal_s3_durability.rs) also cover
restart order, missing successor evidence, unreported rollovers, primary failover and ring wrap.
Use the [RPO suite](journal-s3-rpo.md) as a template, not as a substitute for broker tests.

## 5. Record format and numbering

### 5.1 Bind the database to its WAL

Provision an immutable binding before the first write: database UUID, tenant/shard generation,
object prefix, Lake Stream cluster and numeric stream ID, expected RF and class, format version and
WAL ID base. Store the binding durably outside the volatile owner. Make creation conditional and
reconcile partial provisioning. Refuse concurrent creation or mismatched configuration. The
[client open helper](../../components/client/src/cluster/mod.rs#L512) can create a missing stream;
that is not an appropriate recovery policy. Reopen by verified identity. Forbid direct access by
ordinary producers. Prevent tools from silently opening the default SlateDB WAL on this prefix.

### 5.2 One atomic batch per logical entry

For version 1 use `offset_span = 1`, one SlateDB write batch per Lake Stream entry. An RPC may
carry multiple entries. No other producer, control record or foreign payload may occupy an offset.
A fence should not consume a data offset in this mapping. If it does, change the mapping explicitly.

| Symbol | Definition |
|---|---|
| `B` | Immutable WAL ID base. Zero for the initial database. |
| `o` | Zero-based logical Lake Stream entry offset. Not a byte offset, epoch or extent ID. |
| `W` | SlateDB WAL ID `B + o + 1`. ID zero means no prior WAL in a fresh database. |
| `H` | Authoritative exclusive committed tail. Last committed WAL ID is `B + H` for an untrimmed generation, with base as the empty boundary. |
| `R` | Manifest `replay_after_wal_id`: last file known to be fully covered. Start at offset `R - B` when `R >= B`. |
| `S` | Manifest `last_l0_seq`: highest SlateDB commit sequence covered by the LSM. |
| `seq` | Original SlateDB commit sequence. Strictly increasing across committed batches, not necessarily dense. Never derive it from `o`. |

Check additions and subtractions for overflow and validate the generation before using any
position. A generation switch with older referenced ranges requires a generation map, not simple
subtraction. Keep stream routing epoch, SlateDB writer epoch, producer epoch, MQTT session epoch
and delivery generation separate. None can silently substitute for another.

### 5.3 Proposed codec, not an existing wire format

- Envelope: magic, format version, flags, database UUID, generation, writer epoch, immutable batch
  identity, SlateDB sequence, row count, encoded length and checksum over header and body.
- Body: length-prefixed key, value tag (`Value`, `Merge`, `Tombstone`), optional value bytes and
  explicitly tagged `create_ts` and `expire_ts`. Preserve signed timestamps exactly. Empty values
  are not tombstones. Do not recalculate expiry at replay time or store merge results instead of operands.
- Specify byte order and maximum decoded lengths. Validate all bounds before allocating. Reject
  unknown required flags, invalid tags, empty batches, damaged records and mixed sequence numbers.
  Freeze golden vectors for each codec version. A checksum detects damage; it does not authenticate a writer.
- Bound the encoded entry by the smallest applicable RPC, fresh extent, journal-record and read
  limit. Include framing and producer metadata. The default journal batch setting is 1 MiB + 4 KiB,
  not a guaranteed usable payload limit. Check chunking and one-entry behavior separately. Reject an
  oversized logical batch before admission; do not silently split it. Large broker bodies belong in
  data streams with a retention contract.

## 6. Append, group commit and flush

### Fast path

Begin with one outstanding append RPC per shard. The serialized SlateDB write task should not
wait for one full network round trip per `append`. Own the batch bytes before returning and use a
byte-bounded FIFO. Send immediately when idle. When a request completes, combine available whole
entries up to the negotiated limit. This gives group commit under load without a fixed extra delay
for an isolated write. The implementation must flush a quiet stream even without another call.

```text
admit(batch):
    validate and encode all rows; acquire byte budget or fail before admission
    under the writer lock: require OPEN; reserve next ID; enqueue complete immutable batch
    wake worker; return local success

flush():
    under the same lock: capture last reserved ID; close the current group at that cutoff
    wake worker; return cutoff and future resolved when durable_id >= cutoff

worker():
    select the next consecutive group, respecting size and barrier boundaries
    send append_entries with immutable per-entry retry metadata
    check the result's stream context, count, base_offset and offset_span
    if success covers the next expected prefix: advance durable_id and durable_seq together
    publish WalFlushed, finish covered barriers, release budget
    on unresolved failure: stop admitting work, publish terminal error, fail pending barriers
```

`flush` returns an ID before upload completes. Preassigning IDs works only with exclusive ownership,
unit stride, a known starting tail and strict ordering. A returned offset mismatch is a consistency
failure, not permission to renumber already advertised checkpoints. `request_flush` can reuse the
completion future. An empty flush returns the last cutoff and still waits if it is not durable yet.
Dropping the future must not cancel the worker. Never create an empty data entry to satisfy a flush.

### Example with a rejected transaction

| Event | WAL ID | SlateDB seq | What the waiter may conclude |
|---|---:|---:|---|
| Batch A admitted | 41 | 810 | No durable result yet. |
| Transaction rejected | — | 811 | A gap in sequences consumes no WAL ID. |
| Batch B admitted, flush requested | 42 | 812 | Barrier is 42. |
| Batch C admitted later | 43 | 813 | Not required for that barrier. |
| A and B return one valid ACK | 42 | 812 | Notify through 812; A and B may complete. |
| C times out | 43 | 813 | Do not advance to 813. Resolve by identity or close and reopen. |

Report `estimated_bytes` and `buffered_wal_entries_count` including in-flight entries. Bound worker
memory separately from SlateDB MemTables. Reserve no unfillable ID on cancellation. Publish ordered
status snapshots without invoking arbitrary listener code under queue locks. Eliminate the race
between subscription and the first completion. A clean close stops admissions, drains accepted
writes and publishes `WalClosed` with `Closed`; a failed close preserves the original error and last
safe prefix. Ensure no durability waiter can hang after termination.

A later pipeline can keep more than one request outstanding only after proving enqueue order,
retry ordering and hole handling. Never publish the largest observed ACK without the preceding
prefix. Do not use [the FIFO enqueue notification](../../components/client/src/cluster/append.rs#L293)
as an ACK. To benefit from grouping, allow multiple independent broker operations to reach the
writer or combine them in an ordered microbatch. A broker that waits for every command before
accepting the next cannot exploit concurrency just because the WAL is asynchronous.

## 7. Writer fencing and retry semantics

### The takeover race

SlateDB requires that once a new epoch writes either store, an older epoch cannot continue writing
the manifest **or** the WAL. All earlier rows not represented in L0 must be replayed. The builder
claims the manifest epoch before calling the custom initializer. Consider an old broker A and a new
owner B:

1. A loses contact with the ownership directory but can still append to Lake Stream.
2. B claims the SlateDB manifest and reads a reported tail of 400.
3. A's delayed request commits at offset 400. B starts replay using the earlier tail.
4. B misses an acknowledged change, or two owners allocate the same sequence for different rows.

Reading the tail twice narrows the race but does not close it. A Lake Stream primary epoch only
routes writes to a current extent node. An old client can refresh its route. The MQTT session lease
protects a client, not the database writer. A timed lease without enforcement on each resource
cannot stop delayed requests.

### Minimum prototype and production contract

**Prototype:** manually isolate the previous writer and drain or resolve all in-flight appends before
opening the replacement. No competing opens, watchdog promotion or force repair. Test on disposable
state or an isolated shadow. An old process that merely stopped sending heartbeats is not isolated.

**Production proposal, not an existing API:** use one monotonic shard ownership token and a
handoff protocol validated by both stores. A candidate sequence is:

1. Serialize transitions in an independent directory. Reserve a new epoch and prevent ordinary
   opens outside the protocol. Move the shard to `FENCING`; stop reads, GC and external side effects.
2. Before a new manifest claim, block old WAL admission on the storage side and resolve the old
   prefix. Return an authoritative exclusive `H`. This is a prepare barrier, not the new writer's
   first data append. Persist it across extent movement, SM election and full reboot.
3. Claim the manifest conditionally with the expected epoch and refresh. Ensure earlier manifest
   writes are rejected. Verify the final manifest bounds against `H`. Only then authorize new WAL
   data with the matching epoch and replay before serving. The owner also needs a valid read lease
   or equivalent read barrier to avoid serving stale data when fenced.
4. Resume any interrupted handoff by inspecting persisted phases. Never roll back to a lower token.
   A newer claimant must supersede incomplete older attempts. Enforce the same token on every append
   and block alternate producer APIs on the private stream.

The prepare barrier may require a wrapper around `Db::builder`, an earlier SlateDB hook or a shared
coordinator. Calling a new fence RPC only inside `fence_and_init` does not by itself prove the
manifest-first interval safe. Model every interleaving before enabling unattended takeover.

### Retry rules

Plain [client appends](../../components/client/src/cluster/append.rs#L28) can duplicate a request
when an ACK is lost. Use `append_entries` with immutable bytes, a stable producer ID and consecutive
[EntrySequence](../../components/common/src/types.rs#L834) metadata. Retry an identical request,
not a fresh sequence. The server's [producer table](../../components/common/src/producer_state.rs#L383)
checks a limited history of sequence ranges. Do not assume it compares payloads. The producer epoch
is signed 16-bit, the base sequence signed 32-bit and the historical window five batches. The
[default idle expiry](../../components/common/src/config.rs#L126) is seven days. State can also
be evicted. These properties are not permanent writer fencing.

For the prototype cap a request at five sequenced entries and keep only one RPC outstanding until
tests verify the precise retry window across batching and rollover. Reuse the same metadata after
transport failure. Verify the returned base position against the reserved prefix. Stop on an expired
identity, conflicting duplicate, unexpected position or unresolved retry. Define a deliberate producer
rotation protocol before wraparound. Never narrow a 64-bit epoch to fit the producer fields.

Distinguish broker operation deduplication from transport deduplication. A client retry may reach a
different broker with a new producer sequence. Persist the operation ID, request fingerprint and
result in the same state transition for the protocol's retry horizon. MQTT packet IDs can be reused;
include their session and exchange context. Receipt handles need delivery generations.

## 8. Recovery and independent readers

### Reopen a shard

1. Mark the shard unavailable for owner reads and commands. Validate the binding and establish the
   ownership barrier. Wait for SM to resolve the old epoch. Capture an authoritative fixed exclusive
   `H`. [query_primary_offset](../../components/client/src/cluster/admin.rs#L161) can fall back to
   SM; it is not by itself a fence or proof of a fully reconciled tail.
2. Refresh the owned manifest. Read `R`, `S` and `next_wal_sst_id`. For a single generation, require
   `B <= R <= B + H` and `next_wal_sst_id <= B + H + 1`. Treat the manifest as a lower bound, not
   the latest WAL tail. If `stream_trim_offset > R - B`, a required entry may be gone. Abort rather
   than jumping to the next available offset. A newly created empty stream cannot replace a lost one.
3. Iterate `[R - B, H)` with `seek_extent` and [read_extent_bounded](../../components/client/src/cluster/read.rs#L181).
   Bound every response by `H`. On mutable extents, ordinary [read and read_bytes](../../components/client/src/cluster/read.rs#L15)
   can hedge to a secondary ahead of the journal or quorum. Do not use them to decide commitment.
   Refresh locations on seal or rollover. A short or empty page before `H` is not end of log.
4. Verify expected offsets, unit stride, codec, batch identity, ordering and checksum. Reject holes,
   contradictory duplicates and regressions. Reconstruct all entries for one `seq` together. Emit
   `WalRows` with `last_consumed_wal_file_id` only through the last complete entry returned.
5. SlateDB filters rows with `seq <= S`, rebuilds tables and advances the oracle. Do not resubmit via
   public `put`: it would assign new sequences, recompute times and log the data again. Initialize
   the observer to the verified tail and recovered sequence, not the largest observed transport ID.
6. Verify ownership again, rebuild derived broker indexes, reconcile expired leases, pending intents
   and outboxes, then publish readiness. Keep workers that publish Wills or deliver messages stopped
   until their claims can be revalidated. A replayed record is not a command to repeat an effect.

**Worked example:** `B=0`, `R=40`, `S=810`, `H=43`. Replay offsets 40, 41, 42, corresponding to WAL
IDs 41, 42, 43 and sequences 810, 812, 813. The first row is already in L0; skip it. Keep the next
two. Sequence 811 need not exist. Next offset is 43 and next WAL ID is 44. A recovered record at
813 may have lost its response. Do not require the recovered state to equal exactly the set of
client-observed successes. It must be consistent with all successes and possible unknown outcomes.

### Separate readers

Install `with_wal_reader` on `DbReaderBuilder`. Translate inclusive/exclusive `WalFileRange`
bounds carefully. An unbounded upper end tails later committed writes; do not confuse this with the
fixed reopen range. Use the API's explicit truncation errors and test reader refresh across GC.
Record read lag. A reader can serve historical snapshots or analytics, not authorize a new lease,
release a message, settle a delivery or validate read-after-write unless it proves the needed state.

## 9. Retention, checkpoints and administration

Four lifetimes are independent:

| Resource | Safe release condition |
|---|---|
| Journal ring space | Lake Stream has the required durable evidence and has authorized reclamation. See [proactive reclaim](journal-proactive-reclaim.md). |
| Logical WAL offsets and extent metadata | No current or protected SlateDB recovery range references them. Uploaded WAL extents still matter after local journal reuse. |
| SlateDB SSTs and manifests | SlateDB snapshot, checkpoint and compaction retention rules permit removal. An uploaded but unpublished SST is not a recovery barrier. |
| Message bodies | No live state, lease, redelivery, pending operation, checkpoint or restore policy needs the body. Do not use the WAL cutoff as the message cutoff. |

For the isolated prototype, keep cluster-wide `metadata_retention_secs = 0` and disable bucket
lifecycle expiration for dependencies. Confirm the actual configuration, not just [defaults](../../components/common/src/config.rs#L116).
Use dedicated resources rather than changing unrelated tenants. Age-based [metadata pruning](../../components/stream-manager/src/metadata/mysql/progress_flush_and_gc.rs#L415)
can advance the trim offset even for a quiet shard whose MemTable is still needed. With pruning off,
set a cost limit and stop the experiment before storage or metadata grows without bound.

Implement `WalGc::collect` via `with_wal_gc` and `with_gc_builder`. Normalize referenced ranges,
including older checkpoints and open-ended ranges. Trim only a contiguous prefix proven unreferenced,
old enough and protected against a concurrent checkpoint or clone. Respect `dry_run` and minimum age.
If a checkpoint needs WAL 20 through 35 while the latest manifest starts at 101, trimming through
100 destroys the checkpoint. Do not reclaim a partly referenced extent. Validate the generation and
monotonic cutoff at the server. Preserve the producer and ownership evidence needed at the new floor.

The reviewed [client](../../components/client/src/cluster/admin.rs#L140) exposes a trim-offset
query, not an obvious caller-controlled safe prefix trim API. Plan either a guarded trim operation
with SM metadata parity or generation rotation with pinned old streams. Neither is implemented by
this document. Never delete an entire stream as a substitute for trimming.

Supply `with_wal_admin` before allowing clone or deletion. A clone needs an isolated writable tail,
consistent WAL ranges at the checkpoint and independent lifetime tracking. A restore must not send
old Wills or deliveries into a live tenant. Disable unsupported commands explicitly. Test restoring
both data and state from the same logical point, not just the ability to open a SlateDB manifest.

## 10. Latency, throughput and sizing

### What is known

The built-in SlateDB WAL has a default 100 ms `flush_interval` (`slatedb/src/config.rs:1116`).
For uniformly timed sparse writes with periodic flushing alone, the mean wait to the next tick is
about 50 ms. A size threshold, explicit flush or a different timer changes this. It is not a
measurement of durable write latency.

The [Lake Stream profiling matrix](../testing/profiling-kafka-throughput.md#L103) reports `journal_s3-rf3-t1-p1`:
105,271 records/s, 102.80 MiB/s and 15.5 ms produce p99. This is Kafka, 1 KiB payloads, four
producers, pipeline 256, `acks=all`, `linger.ms=5`, with concurrent consumption. Neither the p99
nor throughput predicts native per-shard KV performance. Do not subtract producer linger from p99.

### What to measure

```text
Built-in durable write ≈ batch wait + WAL SST encoding + object PUT + notification
Custom durable write   ≈ admission + encoding + queue + RPC + max(sync, quorum) + notification
Broker operation       ≈ front-end routing + state reads + validation + durable transitions
                         + any payload appends + response
```

The maximum assumes overlap; instrument actual overlap. Cold reads, retries, queue contention, L0
stalls and cross-zone placement may dominate. Avoid adding percentiles of individual stages as if
they were an end-to-end percentile. Sparse writes primarily test isolated sync latency. Saturated
runs test batching and queueing. A hot queue serialized at 2 ms per command can do only about 500
commands/s without grouping, even if a multi-producer benchmark reports over 100,000 records/s.

| Experiment | Purpose |
|---|---|
| Existing MQTT SQL path, same schemas and acknowledgment semantics | Business baseline. Include session acquisition, monotonic cursor, QoS transition and retained query latency. |
| Native Lake Stream RF3 `JournalS3` | Measure append-only floor with identical encoded entries. Test a single entry and a full group, including dedup metadata. |
| Built-in SlateDB WAL | Compare default timer, tuned timer and explicit barriers. Record object PUTs and cost, not just latency. |
| SlateDB custom WAL | Measure submission through successful durability wait; include observer and MemTable costs. |
| Broker owner local vs remote | Measure client-visible command latency, request routing, scans and hot-key contention. Include payload-plus-state operations separately. |

Use 128 B, 1 KiB and 16 KiB records plus maximum legal batches. Sweep concurrency 1, 8 and 64,
open-loop rates below and above saturation, idle bursts, uniform traffic and hot tenants. Include
multiple shards, slow disks, cold starts, sustained compaction and one delayed secondary. Run long
enough to roll extents and wrap the ring. Report offered vs achieved throughput, success/error counts,
p50/p95/p99/p99.9, queue depth, write amplification, disk sync, RPC retries, CPU, RAM and restore time.
Record hardware, placement, software revisions, storage configuration and repeated-run variance.

Treat **p50 below 2 ms and p99 below 5 ms** as provisional hypotheses for a healthy RF3, 1 KiB,
single-shard durable KV write, not an achieved SLO. Record the offered load and topology with the
result. Set a separate product budget for each protocol command. Reject an apparent speedup obtained
by acknowledging at enqueue, relaxing replication or omitting the broker hop.

### Capacity planning

- Journal runway in seconds is approximately usable unpinned journal bytes divided by aggregate
  encoded primary bytes/s when upload stops. At 50 MiB/s, 8 GiB usable buys about 164 seconds,
  not hours. Subtract reservations, pinned extents and reclaim headroom. The reviewed configuration
  defaults to an empty journal path and a 10 GiB ring size setting. Explicitly provision a persistent
  path; do not infer enabled journaling from the size alone.
- Replay budget: for a 2 GiB suffix at a sustained 100 MiB/s, transfer alone takes about 20.5 s.
  Add ownership resolution, object reads, decoding, MemTable rebuild and broker index restoration.
  Trigger a MemTable flush by suffix bytes or age as well as size. Track the last published replay
  boundary, not just the most recent flush request. Alert before the recovery budget is exceeded.
- Cost includes RF network traffic, one synchronous journal, sealed extent uploads, SlateDB SSTs,
  compaction, metadata, backups, state-owner capacity and SQL that remains. Compare total cost per
  million completed commands at the target latency. A lower PUT rate need not mean lower total cost.

## 11. Failure matrix and verification

| Injected failure | Required behavior or explicit limit |
|---|---|
| Broker or SlateDB process dies before enqueue | No durable success. Caller may retry using the original operation ID. |
| Host dies after admission but before sync | Buffered rows may vanish. Do not base irreversible effects on them. |
| Lost RPC reply after commit | Recover the committed batch; deduplicate retry. Include merge operands and multi-key transitions. |
| Crash after application ACK but before L0 | Replay all acknowledged state from the WAL. Test while the WAL extent is still mutable. |
| L0 uploaded, manifest publication fails | Reopen from the older manifest and WAL. Never skip data because an SST exists. |
| Manifest published, WAL GC not started | Filter overlapping sequences; no second increment, duplicate claim or resurrected tombstone. |
| Primary fails but surviving nodes can resolve the seal | Resolve the prefix, re-establish durable protection and resume. Exercise a second outage before DR upload. |
| Every extent process dies with disks retained | Replay and reconcile journals. Delay the old primary and alternate restart order. Do not assume an empty tail. |
| Physical power cut with disks retained | Validate on deployment hardware with the journal and SM metadata recovered. This is a release gate, not evidence already obtained. |
| Primary disk destroyed and all volatile replicas lost before upload | Outside the guarantee. Require another independent synchronous durable copy or a completed durable upload if this is in scope. |
| SM unavailable, journal I/O error, out of space, corrupt record or missing range | Fail closed, preserve evidence and alert. Do not silently recreate the stream or fall back to `S3`. |
| Object storage outage | Existing healthy writers may progress within budgets. Bound queues and stop admission before exhaustion. Opening or claiming a manifest may already be impossible. |
| Stale writer, SM election, handoff interruption | No lower-token success after takeover. Exercise every durable transition, including a delayed old append and stale reader. |
| Shard recovers after message retention or checkpoint expiry | Reject broken references explicitly. Restore the correct generation; never silently return an empty queue. |

### Test oracle

Use a separate, durable driver ledger outside the fault domain. Record request IDs and expected
state before sending, and record observed responses independently. Wait for a known set of confirmed
successes before scheduled failures. Preserve concurrent unknown outcomes rather than counting them
as failures. Compare recovered state against a serial reference model, including overwritten keys,
expiry at a controlled clock, non-commutative updates and a unique marker in each atomic batch.
Check that all successes are reflected, batches never split and a repeated operation cannot create a
second logical effect. Validate both recovery and new writes after recovery.

Run the four SlateDB custom WAL scenarios, the Lake Stream J suites, then the combined tests. Add
boundary cases: zero offset, empty flush, multiple waiters, cancellation, seal during retry, truncated
range, reader lag, mismatched binding, old producer after expiry, sequence wrap, oversized batch,
concurrent checkpoint and trim, and idle shards pinning a shared ring. Include real restart tests
without calling `Db::close`. Model-check the fencing state machine separately from load testing.

Broker-specific acceptance scenarios:

- **MQTT:** reconnect on another broker, competing session acquisition, Clean Start vs resume,
  subscriptions and cursor floors, QoS 2 retries before and after each phase, stale Will owner,
  retained expiry and wildcard scans after cache rebuild. Compare with the current SQL behavior.
- **SQS-style:** two receivers race, visibility expires while deleting, stale receipt arrives after
  redelivery, FIFO group head blocks, duplicate send straddles owner migration. Respect the intended
  at-least-once delivery contract; do not confuse redelivery with duplicated state mutation.
- **AMQP:** consumer disconnects with unsettled deliveries, settlement races requeue and a delayed
  acknowledgment arrives after tag reuse. Test multi-delivery acknowledgment scope for the selected
  protocol version. Keep these as requirements until the relevant protocol adapter exists.

## 12. Operations, migration and rollout

### Readiness and observability

Expose per-shard state (`opening`, `recovering`, `ready`, `draining`, `fenced`, `failed`), generation,
owner token, reserved vs durable IDs, sequence frontier, replay start, committed tail, oldest protected
range and trim floor. Instrument queue bytes, oldest pending age, batch size, sync and replication
waits, ownership conflicts, retries, compaction debt, ring pressure, oldest unuploaded extent and
full replay time. Count stale session writes, outstanding outbox actions, lease conflicts, reference
failures and shadow mismatches. Use bounded-cardinality labels, not raw client IDs or payloads.

- On a gap, generation mismatch or lost fence: take the shard out of service, stop publishers,
  preserve manifests and journal evidence, and compare the protected floor with SM's resolved tail.
- On pressure: throttle the affected shard and tenant before queues fill. Avoid one busy tenant
  consuming the ring needed for an idle shard. Inspect the slowest disk, replica and upload backlog.
- On stale membership: refresh routing, require the authoritative owner token and retry the same
  request ID. Do not return an old snapshot as a successful current read.
- On restore: verify the binding, codec, checkpoints and payload references in isolation. Validate
  the new owner before resuming timers, queue delivery or external effects.

### SQL to SlateDB

1. Add typed broker state interfaces with an SQL implementation preserving current behavior.
   Do not expose raw key writes to protocol handlers. Keep the authoritative store explicit for each
   domain and generation. Do not move foreign-key children independently of their parent checks.
2. Run a read-only comparison or consume an ordered change feed into a shadow shard. Capture a
   consistent snapshot and change position; replay intervening changes including deletes. If no
   reliable change feed exists, quiesce a small test tenant during export. Do not rely on best-effort
   dual writes. Keep SQL authoritative and suppress all shadow side effects.
3. Compare point lookups, prefix scans, expiry, decoded values and protocol traces at a common
   revision. Drill crash recovery, then stop affected writes, drain the source, verify parity and
   atomically change the routing generation. Reject old-generation mutations on both paths.
4. Canary one tenant, then one domain. Before cutover rollback means dropping the shadow route.
   After cutover, freeze the KV owner, transfer confirmed changes and pending effects back to SQL,
   verify a common boundary and change the route again. Never point users at stale SQL state.

### Switching an existing SlateDB WAL

This is separate from SQL migration. Prefer a new database generation for the first experiment.
For an existing database, quiesce writers, force data into L0 and verify manifest publication.
Preserve referenced old WALs for checkpoints. Record the new generation and a base above all ID
collisions, verify the new binding and test recovery before serving. An object-store WAL reader
cannot read Lake Stream IDs by accident. Switching back requires an equivalent drain and a tested
mapping or export into a fresh database. Reverting a feature flag alone is not a migration.

## 13. Implementation milestones and open decisions

| Milestone | Deliverable | Exit condition |
|---|---|---|
| A. Broker workload | SQL-backed typed retained-store API, reference traces and business latency budget | Agreed semantics, state sizes and baseline costs. |
| B. Native storage proof | Pin both source trees. Use the `client` and `common` packages directly. Measure RF3 journal ACKs and bounded reads. | Single-entry and grouped retry, seal and restart tests pass. No Kafka dependency. |
| C. Single-writer adapter | Separate codec, binding, initializer, worker, observer and replay modules. Manually isolate the writer. | All acknowledged batches recover after abrupt exit. No event advances past a gap. |
| D. Broker shadow | MQTT retained state, then session lease and monotonic cursor as one unit. | SQL parity, no duplicate effects, useful end-to-end latency and cost at target load. |
| E. Production ownership | Persistent fencing, routed owner RPCs, reader validation and restartable handoff. | No stale success in model and fault tests. Physical power-loss and repeated-failure assumptions verified. |
| F. Lifecycle and rollout | Safe trim, GC, clone/restore support, capacity controls, metrics, canary and rollback rehearsal. | Bounded storage, tested recovery budget and no dangling payload references. |

**Questions to settle before production:**

1. Is retained-disk reboot the required fault model, or must the system also survive destruction of
   the primary volume during a fleet outage? The latter changes the commit protocol.
2. Which state transitions must be atomic, and which can use a durable outbox? Can all guarded keys
   fit in one shard without creating an unacceptable hot queue or session?
3. Can the owner protocol enforce exclusion before the manifest claim, or must SlateDB expose an
   earlier hook? How does the service reject stale reads during partitions?
4. What retention and restore window do payloads, WALs, request results and checkpoints share?
   Who can authorize prefix trim, and how is that decision protected from concurrent clones?
5. Does the system improve real broker latency or cost enough to justify a state owner tier in
   addition to existing SQL? If not, keep the typed API and retain SQL as the backend.

**Recommendation:** build the retained-message comparison and the native WAL proof together. The
business result is a reusable broker KV capability with correct delivery semantics. The WAL benchmark
is necessary evidence, not the success criterion by itself.
