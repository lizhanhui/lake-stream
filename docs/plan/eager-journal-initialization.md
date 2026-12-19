# Eager `InitExtent` & Safe Ring-Buffer Reclamation for `StorageClass::JournalS3`

## Overview

An ExtentNode (EN) hosting a `JournalS3` primary must be able to recover an extent **before its first append**. The durable evidence is an `InitExtent` record for the assigned stream, epoch, extent and start offset. When an idle extent holds the oldest block in the ring, the reactor copies that evidence forward instead of deleting it or forcing a logical rollover.

These two changes belong together. Eager initialization alone can let one empty stream stall every writer on the device. Reclamation without a durable replacement can make an acknowledged registration impossible to recover.

**Scope:** this is the module design for the implementation in `06489cf`. It refines the [JournalS3 storage design](storage-class-journal-s3.md) and replaces the first-append initialization policy of [proactive tail reclamation](journal-proactive-reclaim.md). See also the [system design](../design.md), [epoch state machine](explicit-epoch-state-machine.md) and [JournalS3 RPO suites](journal-s3-rpo.md).

| Design question | Where to look |
|---|---|
| What proves an empty extent exists? | [Motivation](#1-motivation--design-decisions) · [Invariants](#2-architecture--target-invariants) · [Format](#3-persistent-format--in-memory-state) |
| When may a primary reply or publish a successor? | [Creation](#4-primary-creation--publication-protocol) · [Append](#5-append-ordering--ackqueue) |
| How does a hot stream keep writing past an idle pin? | [Admission](#6-ring-admission-pressure--backpressure) · [Relocation](#7-safe-marker-relocation) · [Checkpointing](#8-data-reclamation-checkpointing--backend-parity) |
| What happens after a crash or metadata election? | [Replay](#9-startup-replay--reconciliation) · [Seal resolution](#10-seal-resolution-producer-state--retirement-authority) · [Crash windows](#11-crash-windows--safety-argument) |
| How do we operate and verify it? | [Operations](#12-configuration-cost-model--observability) · [Rollout](#13-compatibility-deployment--rollback) · [Source map](#14-file-by-file-implementation-map) · [Tests](#15-verification--testing-plan) |

---

## 1. Motivation & Design Decisions

### 1.1 P0-1: a second outage before the first write

Consider stream `S` with a committed prefix `[0, 32)`. The StreamManager (SM) seals epoch `E` after an outage. It allocates a successor at offset `32` in epoch `E+1`. Registration succeeds. No client has written to the successor when the cluster loses power again.

| Step | Lazy initialization | Eager initialization |
|---|---|---|
| Register successor | RAM writer only | Reserve and enqueue `InitExtent(S, E+1, N, 32, …)` |
| SM observes a successful registration | No local record required | Primary marker is already in the contiguous durable prefix |
| Second outage | All volatile copies may disappear | Primary can reconstruct the extent from its own journal |
| Prepare after restart | `UnknownStream` cannot distinguish idle from lost storage | A valid marker with no subsequent data reconstructs `[32, 32)` |
| Resume | Existing objects may be readable while the stream cannot advance | After normal seal resolution and activation, the next append starts at `32` |

The negative control writes and acknowledges offset `32` in the successor, then replaces its primary journal before restart. The same SM boundary can now hide a real ACK. A new file, a matching address, or another epoch's records cannot establish that `N` was empty. If no independent quorum can resolve the seal, automatic recovery must stop. This is different from successfully reading older S3 objects.

### 1.2 Why an idle marker is a storage problem

Stream A registers once and stays empty. Stream B continuously appends, seals and flushes. Even if every old B extent has reached `Flushed`, a circular log cannot overwrite the oldest live batch for A. A periodic flush does not solve this: A has no object to upload, and `flush_interval_secs` may be `0`.

A marker is special because, until another record for that extent is serialized, **the marker is its entire journal history**. Moving it is sufficient. Moving only the initializer of a data-bearing extent could put the initializer after its payload or allow the payload to be overwritten.

### 1.3 Alternatives

| Alternative | Why it is not the design |
|---|---|
| Defer initialization until the first append | Leaves the second-outage window open and puts initialization logic in every append variant. |
| Infer emptiness from the previous journal owner | Process continuity is not per-extent evidence. It also couples boot checkpoints, wire replies and SM recovery to one inference. |
| Unpin when the EN observes `bytes_written() == 0` | Loses the only recovery record and races the first append. |
| Seal all idle extents under pressure | Creates logical extents and SM traffic solely to move physical bytes; an empty successor immediately needs another marker. |
| Copy live payloads as well as markers | Requires a different compaction protocol for offsets, sequences, snapshots and large records. Data already has a seal-and-flush path. |
| Block the append writer on `flush_sync()` | Serializes unrelated work behind a global barrier. A per-extent receipt and the existing append watermark are sufficient. |

**Non-goals:** journaling secondaries; changing write quorum or replica placement; adding a second metadata log; making a lost device recoverable without replica evidence; migrating markerless legacy epochs; guaranteeing continued admission when live data fills the ring.

---

## 2. Architecture & Target Invariants

```mermaid
flowchart LR
    SM["StreamManager"] -->|RegisterExtent| W["EN single stream writer"]
    C["Client"] -->|Append| W
    W -->|"InitExtent, AppendEntries, SealExtent"| Q["Reservation + command queue"]
    W -->|ForwardBatch| R["RAM secondaries"]
    Q --> J["Journal reactor"]
    J --> D["Aligned ring + two superblocks"]
    D -->|"contiguous durable prefix"| J
    J -->|on_init_durable| I["Pending initialization receipts"]
    I -->|"registration and successor gates"| SM
    J -->|on_stream_durable| A["AckQueue"]
    R -->|"cumulative ACKs"| A
    A -->|"committed offset"| C
    J --> P["ExtentPinTracker"]
    P -->|"idle markers: copy at head"| J
    P -->|"data pins: bounded notification"| F["EN reclaim worker"]
    F -->|"seal and authorize"| SM
    F -->|"authorized flush"| O["S3 flusher"]
    O -->|UpdateExtentFlushed| SM
    SM -->|"confirmed retirement via EN"| P
```

### 2.1 Logical identity, physical identity and positions

| Name | Identity / unit | Owner | Meaning |
|---|---|---|---|
| Logical extent | `(stream_id, epoch, extent_id)` | SM and EN | Assignment, seal authority and initialization receipt. Replay groups by this triple. |
| Physical pin | `(stream_id, extent_id)` | One journal reactor | Earliest required **batch** for that extent on this device. Not a replica-ownership proof. |
| Log position | Monotonic byte LSN | One journal device | Wrap changes physical address, not LSN or stream offset. |
| Stream position | Logical offset or offset span | Stream writer / `AckQueue` | A range is `[start, end)`; the ACK frontier is inclusive. An empty marker consumes no stream offset. |

The pin index has no epoch field. It relies on the stream's extent-ID lifecycle: two independently live histories for the same `(stream_id, extent_id)` cannot be retired separately. Any change to permit that reuse must first change the tracker, unpin commands and recovery reconciliation together.

### 2.2 Safety invariants

1. **Initialization before external success.** A successful JournalS3 primary registration, or an SM update advertising a new successor, must not outrun durable initialization. Local allocation and `StreamView` publication alone are not external success.
2. **Initialization before payload.** The same stream writer queues the marker before later data. The first append can share a batch with it, but must not precede it in log order.
3. **Independent ACK conditions.** An initializer does not advance `journal_offset`, satisfy a data ACK or establish a replicated seal. A secondary ACK does not establish local durability.
4. **Continuous recovery evidence.** A live idle extent retains its old pin until the replacement joins the contiguous durable prefix. Once data or a seal is serialized, the reactor cannot select that history for a new marker-only move.
5. **Checkpoint before reuse.** Moving or removing a pin changes the logical tail. Only a completed superblock checkpoint increases the physical space available to ordinary writers.
6. **No resurrection.** An obsolete extent cannot regain a pin through queued work or a late relocation completion. A duplicate initializer must never reset a populated writer.
7. **Fenced replay.** Recovery reconstructs evidence for SM; it does not reopen the recovered epoch. Local immutability does not imply a quorum seal, SM authorization or successful upload.

### 2.3 Ownership and synchronization

| Component | Owns | Must not do |
|---|---|---|
| `StreamWriterState` under the leader token | Writer allocation, active extent, producer table, deferred successor | Await disk or SM while holding the stream token. |
| `ExtentNodeStore` | Admission, receipt map, epoch fences, reclaim handoff | Treat a submitted record as durable or a missing RAM writer as authorization to discard disk history. |
| Journal reactor | Physical order, batch packing, pin indexes, durable frontier, checkpoint submission | Await SM, perform S3 uploads or acquire a stream writer to decide whether an idle marker is movable. |
| `AckQueue` | Cumulative replication and disk watermarks, deferred ACKs, seal barriers | Convert an empty marker into a data offset. |
| Ordered SM update task | Send and retry lifecycle updates, including deferred successors | Bypass the receipt check just because a notification came from reconciliation. |
| StreamManager | Authoritative extent ranges, epoch transitions and flush confirmation | Deduce an empty primary extent from a process incarnation or a timeout. |

---

## 3. Persistent Format & In-Memory State

### 3.1 Ring geometry

[Journal format](../../components/journal/src/format.rs) uses little-endian integers. Let `B = 4096`, `C = ring_data_bytes` and `L` be a monotonic byte LSN. The physical address of `L` is `8192 + (L mod C)`.

```text
file offset       0               4096             8192                     8192 + C
                  | superblock A  | superblock B  | circular batch region ... |
slot selection    seq even        seq odd          LSN 0 maps here
```

- **Superblock v1:** bytes `[0, 8)` magic `LSJRNL01`; `[8, 12)` version; `[12, 16)` block size; `[16, 24)` data-region offset; `[24, 32)` ring capacity; `[32, 40)` sequence; `[40, 48)` tail LSN; `[48, 52)` CRC32C of the first 48 bytes. No owner incarnation is needed.
- **32-byte batch header:** magic at `0`, batch LSN at `4`, payload bytes at `12`, aligned bytes at `16`, record count at `20`, payload CRC32C at `24`, header CRC32C at `28`. The payload checksum excludes alignment padding. The header checksum covers bytes `[0, 28)`.
- **Physical wrap:** records never straddle the end of the data region. A `PadWrap` header advances the scan exactly to the boundary. The next batch starts at physical offset `8192` with the next logical LSN, not LSN `0`.

### 3.2 `JournalRecord::InitExtent`

The cleaner writes the **same encoded record** as the creator. There is no relocation opcode, forwarding pointer, extra S3 object or special replay-only schema. The tag identifies initialization; byte-for-byte equivalent logical fields make a repeated prefix idempotent.

| Byte range | Field | Encoding / recovery use |
|---|---|---|
| `[0, 1)` | `REC_INIT_EXTENT` | `u8`, tag `1` |
| `[1, 5)` | `stream_id` | `u32`, owning stream |
| `[5, 9)` | `epoch` | `u32`, assignment and fence |
| `[9, 13)` | `extent_id` | `u32`, identity within stream |
| `[13, 21)` | `start_offset` | `u64`, empty end and first possible append offset |
| `[21, 25)` | `extent_capacity` | `u32`, actual capacity at creation, including adaptive rollovers |
| `[25, 26)` | `replication_factor` | `u8`, preserved even when replay has no peer addresses |
| `[26, 27)` | `timestamp_type` | `u8`, timestamp policy |
| `[27, 29)` | `policy.cache` | `u16`, extent-cache policy |
| `[29, 33)` | `policy.min_capacity` | `u32`, lower capacity bound |
| `[33, 37)` | `policy.max_capacity` | `u32`, upper capacity bound |
| `[37, 38)` | `policy.scale_factor` | `u8`, growth factor |
| `[38, 39)` | `policy.enable_extent_pool` | `u8`, pool flag |

`INIT_EXTENT_ENCODED_LEN = 39`. One marker alone occupies one aligned 4 KiB batch, not 39 bytes of device I/O. A single block can hold `floor((4096 - 32) / 39) = 104` markers, with 8 bytes left. The normal packer also caps the number of initializers per physical batch at `MARKERS_PER_BLOCK`. This is a **reclaimability constraint**, not just a batching preference.

| Other record | Encoded length | Relevance to relocation |
|---|---|---|
| `AppendEntries` (tag `2`) | `53 + 14 × sequence_count + raw_entries.len()` | Carries logical and byte positions, entry count, span, sequences and stamped bytes. Its presence ends marker-only eligibility. |
| `SealExtent` (tag `3`) | `49 + producer_snapshot_bytes` | Records sealed range, timestamps and optional producer snapshot. Also ends marker-only eligibility. Not a substitute for SM commit. |

### 3.3 Volatile indexes and receipts

| Structure | Contents | Lifetime / invariant |
|---|---|---|
| `pending_inits` | Mutex-protected map from the logical triple to `watch::Sender<bool>` | Cold-path rendezvous for an admitted creation. Waiters subscribe under the lock and await outside it. Not persisted. |
| `PendingInit` | Store reference, key, optional `JournalReservation` | Dropping an unsubmitted ticket removes its pending entry and releases reserved bytes. Submission transfers the reservation to the engine. |
| `pins` | `Key → PinEntry { first_lsn, last_lsn, last_reclaim_notified }` | Earliest required batch and eligibility/cooldown bookkeeping. A second record never moves `first_lsn` forward by itself. |
| `by_first_lsn` | Ordered `(first_lsn, stream_id, extent_id)` set | Determines the minimum pin and groups all live pins sharing a batch. |
| `by_stream` | Stream ID → extent IDs | Supports whole-stream retirement without scanning unrelated pins. |
| `idle` | Pin key → cloned `InitExtent` | Only for histories with no later append or seal. Holds no arena entry payloads. |
| `initializations` | Ordered completion thresholds and logical keys | Emits `on_init_durable` for original submissions only. Cleaner copies must not complete a registration. |
| `moves` | FIFO of `PendingMove { end, new, old, key }` | A conditional pin move, not a second logical extent. No new cleaning wave while moves remain outstanding. |

The [pin tracker](../../components/journal/src/tracker.rs) is reactor-local. `track_submission` uses `batch_lsn + B` as a completion threshold while packing; it does **not** guess a multi-block batch's final size. This is sound only because the durable frontier never advances through a partial batch. Physical replay already knows each batch's real `end_lsn`.

---

## 4. Primary Creation & Publication Protocol

### 4.1 `RegisterExtent`: reserve, install, submit, await

[Registration](../../components/extent-node/src/store/register.rs) separates `handle_register_extent` (the async reply boundary) from `register_extent` and `execute_register_extent_on_stream` (dispatch and single-writer mutation). Fresh streams, inline leaders and enqueued `StreamOps::RegisterExtent` converge on the same creation logic.

```mermaid
sequenceDiagram
    participant SM as StreamManager
    participant EN as ExtentNodeStore
    participant W as Stream writer
    participant J as Journal engine and reactor
    participant D as Local disk
    SM->>EN: RegisterExtent(S, E, N, start, role, policy)
    EN->>W: Validate epoch, role, policy and request
    alt New JournalS3 primary extent
        W->>EN: reserve_init(S, E, N)
        EN->>J: Reserve queue budget
        EN->>EN: Install pending receipt
        W->>W: Allocate writer and publish local view
        W->>J: Submit InitExtent using reserved bytes
    else Existing extent on same primary and epoch
        W->>W: Reuse extent without reinitializing payload
    end
    W-->>EN: Finish stream operation and release writer
    par Async reply path
        EN->>EN: Subscribe if marker is still pending
    and Physical completion
        J->>D: Group commit batch containing marker
        D-->>J: Write and durability completion
        J->>J: Advance contiguous durable prefix
        J-->>EN: on_init_durable(S, E, N)
    end
    EN->>EN: Check receipt, journal health and epoch fence
    EN-->>SM: RegisterExtentAck or explicit failure
```

1. Decode policy and producer state. Reject stale/sealed epochs and a JournalS3 primary on a node without a usable journal. Keep the existing older-registration retry handling; do not recreate a predecessor behind an already advanced assignment.
2. For a new primary extent, reserve `39` encoded bytes before installing the extent. `reserve_init` installs a pending sender keyed by `(S, E, N)`. A duplicate for an already installed primary extent in the same epoch skips marker submission, **not** the outer reply gate.
3. Install the writer under the leader token. Construct the marker from the installed extent and effective view, not raw policy defaults. In particular, a rollover may have chosen a different capacity from `min_capacity`.
4. Transfer the reservation via `submit_journal_reserved` before releasing the single writer. Allocation failure drops the ticket. Submission failure after installation fences the stream and store epoch, removes the receipt and returns an error.
5. On contiguous durability, `ExtentNodeJournalSink::on_init_durable` removes the sender and publishes `true`. `wait_init` subscribes if the key is present. Completion before subscription needs no replay of a notification: the pending entry is already gone. A subscriber already holding a receiver observes the changed value.
6. A closed receiver without `true`, a wait exceeding `replication_timeout`, or an impaired journal fails the wait. The registration wrapper also checks the epoch fence before returning success. A timeout is not evidence that the write failed to reach disk; retry the logical registration rather than manufacturing another extent.

**Scope of the receipt:** absence from `pending_inits` is not a general proof that an arbitrary extent exists. The fast path assumes the caller has already established a valid local assignment or a successfully installed extent. Replay never infers a marker from this volatile map. Retirement removes matching waiters; fatal I/O clears the map, fences local JournalS3 primaries, fails pending ACKs and wakes the SM client to withdraw journal eligibility.

### 4.2 Normal and deferred rollover

[Store rollover](../../components/extent-node/src/store/append/rollover.rs) reserves against `view.next_extent_id`. [Stream lifecycle](../../components/extent-node/src/stream/lifecycle_and_seal.rs) retains responsibility for capacity selection, producer snapshotting, pool reuse, eviction and sealing. The store passes `allow_successor`; the stream layer does not submit disk I/O.

| Situation | Writer action | What SM can learn |
|---|---|---|
| Healthy admission and arena available | Seal predecessor, create `N+1`, submit its marker, then dispatch `RolledOver`. | Advertise the successor only through the durable update gate. |
| Admission fails on `ExtentFull` or `JournalReclaim` | Allow predecessor sealing without allocating a successor; record `DeferredSuccessor`. | `SealedOnly` may publish the closed range with no successor (`new_extent_id = 0`). |
| Admission fails on `IdleShrink` or `TimeBasedFlush` | Skip discretionary rollover. | No new extent or implied change of capacity. |
| Arena/cache pressure prevents creation after reservation | Follow the stream's skip or seal-only outcome; release unused ticket. | Never advertise a successor solely because space was reserved. |
| Deferred retry succeeds | Revalidate role, epoch and deferred predecessor. Reserve again, create successor and submit its marker. | Attach to a pending seal barrier, or enqueue a separate ordered update if that barrier has already completed. |
| Marker submission fails after creation | Fence the epoch; suppress the normal success path. | No successful creation based on RAM alone. |

A non-empty predecessor's `SealExtent` is submitted before the successor marker when possible. It remains **best-effort metadata**: `submit_journal_record` logs a submit failure. The correctness argument must not depend on it sharing a physical batch with `InitExtent`, or on every seal record being present. The required marker and user payload use reserved submission; SM still decides the authoritative seal range.

A deferred successor is retried both from the append path and after a flush releases resources. Pressure on one stream can prevent allocation on another, so `try_resume_deferred_successors_after_flush` also checks other deferred streams. `JournalReclaim` does not itself grow or shrink capacity.

### 4.3 All publication paths

| Boundary | Enforcement | Why it exists |
|---|---|---|
| Primary registration reply | `handle_register_extent` waits after successful local dispatch. | SM must not activate an unrecoverable empty primary. |
| Autonomous rollover | `gate_seal_on_quorum` / `complete_quorum_seal` cover predecessor data; `send_extent_update` checks the successor receipt before the RPC. | The predecessor quorum can be satisfied before the successor marker is durable. |
| Deferred, retry and reconciliation updates | All use the same [ordered update sender](../../components/extent-node/src/stream_manager_client/updates.rs) for an advertised nonzero successor. | A dropped initial `try_send` must not create a bypass on retry. |
| `ReportExtents` | Filter pending IDs. `Stream::report_extents` also suppresses the journal-recovered epoch. | A new SM leader must not learn a premature mutable lower bound. |
| Periodic progress | Collect committed progress only; skip a JournalS3 extent whose receipt is pending. | A heartbeat is not a registration barrier. |
| `SealExtentNodePrepare` | After the writer operation, wait on a still-pending reported marker before returning a successful response. | Prepare can race creation, including a successor that has no entries. |
| Client append ACK | Contiguous journal watermark and, when replicated, secondary quorum. | Data ordered after the marker cannot be durable in isolation. |

**Queueing is not publication.** A local view or an `ExtentUpdate::Sealed` message may exist before disk completion. The externally observable SM RPC is the barrier, not the act of enqueueing. No synchronous per-append disk wait is introduced.

---

## 5. Append Ordering & `AckQueue`

```mermaid
sequenceDiagram
    participant W as Primary writer
    participant J as Journal
    participant R as Secondaries
    participant A as AckQueue
    participant C as Client
    W->>J: InitExtent N (creation path)
    C->>W: Append to N
    W->>W: Reserve data, stamp entries and prepare ACK tracking
    par Local disk
        W->>J: AppendEntries N, max_offset = k
        J-->>A: on_stream_durable after contiguous completion
    and Replication for RF greater than 1
        W->>R: ForwardInitExtent if needed, then ForwardBatch
        R-->>A: Cumulative secondary watermarks
    end
    A->>A: Compute effective committed offset
    A-->>C: ACK only when effective offset covers k
```

`ForwardInitExtent` establishes **secondary RAM** during within-epoch rollover. It is not a journal record. Removing the primary's first-append flag must not remove the secondary initialization flag or forwarding order.

Let `J` be the highest inclusive locally durable data offset and `R` the cumulative offset covered by the required number of secondaries. The [ACK consumer](../../components/extent-node/src/ack_queue/consumer.rs) computes:

| Replication | Required secondary ACKs | Effective JournalS3 frontier |
|---|---:|---|
| `RF = 1` | 0 | `J` alone; no data ACK until it exists |
| `RF = 2` | 1 | `min(J, R)`; both must exist |
| `RF = 3` | 1 | `min(J, R)`; both must exist |
| General `RF > 1` | `floor(RF / 2)` | Same minimum, with `R` derived from the required cumulative ACKs |

An initialization completion has no `max_offset`. For an empty range `[32, 32)`, neither `32` nor `31` is an entry committed **by this marker**. A three-offset append starting at `32` covers `[32, 35)` and needs the inclusive frontier to reach `34`. An RF=3 secondary watermark of `34` with `J = 33` is insufficient. A read or offset query must not expose an unjournaled RAM tail.

The single append, same-stream batch, follower drain, raw batch and split-batch paths now account for `AppendEntries` only. Split batches may cross multiple extents; each actual creation emits its own marker under the writer. The combined client ACK still covers the final assigned offset. There is no first-append test-and-set that can be consumed by a failed reservation.

---

## 6. Ring Admission, Pressure & Backpressure

### 6.1 Frontiers and space accounting

| Symbol | Implementation | Meaning |
|---|---|---|
| `H` | `next_write_lsn` / published head | End of physically assigned log space, including wrap padding. Not necessarily durable on `io_uring`. |
| `D` | `durable_lsn` | End of the contiguous durable prefix. Successful completion beyond a hole cannot advance it. Portable writes advance sequentially after sync. |
| `P` | Minimum `first_lsn` over live pins | Earliest batch needed for recovery. If there are no pins, use `D`. |
| `T` | `tail_lsn` | Logical tail, advanced monotonically to a safe boundary no greater than `min(P, D)`. |
| `Tₚ` | `persisted_tail_lsn` / tail atomic | Tail recorded by a completed superblock checkpoint. Only this value authorizes overwrite. |
| `Q` | `queued_bytes` | Reserved space not yet transferred to the physical head, including concurrent admissions. |
| `M` | Normalized `max_batch_bytes` | Maximum group-commit batch; also the conservative wrap allowance. |

At a consistent reactor boundary, `Tₚ ≤ T ≤ D ≤ H` and `H - Tₚ ≤ C`. In-flight I/O contributes to `H`; it is not available space. The tail can remain behind `P` between checkpoints. `Q` is an admission budget, not a measured byte count on disk.

For a request with total encoded bytes `L` and largest record `Lmax`, [JournalEngine::reserve](../../components/journal/src/lib.rs) applies the following rules:

```text
single record fits      Lmax <= M - 32
reservation             N = align_up_4k(32 + L)
accounted usage         V = (H - Tₚ) + Q
ordinary admission      V + N + M + B <= C
successful reservation  Q := Q + N  (compare/exchange; retry on contention)
```

- `M` allows for a physical `PadWrap`. `B` is a **separate** cleaning allowance. It is not a fixed slot at a particular device offset. The cleaner writes at the current head.
- `JournalReservation` releases unused bytes on drop. Merged reservations transfer their budget to the submitted records. Publishing the head and releasing queue charges must not double-credit free space.
- `RecordTooLarge` is a record-sizing error, not transient pressure. A full ring sends `TriggerReclaim`, wakes the reactor and returns `RingFull` (`ResourceExhausted` on the data path). An impaired reactor is not equivalent to a full ring.
- Admission is not the final safety check. Before packing, each reactor checks physical room **including padding** against `Tₚ`. Ordinary batches leave one block free; a cleaning batch may consume it. No uncheckpointed logical advance is credit for a physical write.

### 6.2 When to clean

Both backends use the same geometry. With normalized high-watermark ratio `r` (default `0.80`, clamped to `[0.10, 0.95]`), integer byte thresholds are derived as follows:

```text
usable U           = max(saturating_sub(C, M + B), C / 2)
high watermark W   = floor(U × r)
free target F      = floor(U × clamp(1 - r + 0.15, 0.15, 0.50))
normal horizon     = saturating_sub(H, U - F)
urgent horizon     = H
```

The half-ring floor is for trigger calculation; it does **not** override the admission inequality. A geometry that leaves no ordinary reservation room will still reject writes.

| Path | Trigger | Work | Bound |
|---|---|---|---|
| Normal marker cleaning | Pending work and `H - Tₚ ≥ W` at a reactor packing pass | Inspect the oldest live batches below `H`. | At most one cleaning block per demand pass, with no prior move outstanding. |
| Urgent marker cleaning | `TriggerReclaim` even if no application submission was admitted | Attempt the same prefix copy, if healthy and a block is available. | Also needs a free I/O slot on `io_uring`. |
| Normal data reclaim | Usage at/above `W` after packing | Notify non-idle pins strictly before the normal horizon. | Up to 32 keys; 2 s per-pin cooldown. |
| Urgent data reclaim | Admission pressure or insufficient physical room | Use the head as the horizon and request earlier checkpoint progress. | Up to 32 keys; 200 ms cooldown. |

The two horizons serve different purposes. Marker relocation is local and restricted to a reclaimable prefix. Data notifications can reach past the first blocker so expensive uploads can overlap. The cooldown suppresses repeated notifications, not marker durability checks.

**Worked sizing example.** A 4 MiB file with `M = 128 KiB` has `C = 4,186,112` bytes after the two superblocks. `U = 4,050,944`, `W = 3,240,755` and `F = 1,417,830` bytes at the default ratio. One standalone marker requires a `4,096`-byte reservation. At `V = U - 4,096` it just fits; at `V = U` it is rejected even though wrap and cleaner space remain. This is deliberate.

---

## 7. Safe Marker Relocation

### 7.1 Eligibility is physical, not observational

```mermaid
stateDiagram-v2
    [*] --> Initializing: serialize InitExtent
    Initializing --> Idle: contiguous durable and still marker-only
    Initializing --> DataPinned: append or seal serialized
    Initializing --> Retired: confirmed cancellation or deletion
    Idle --> Copying: select complete oldest groups
    Idle --> DataPinned: append or seal serialized
    Copying --> Idle: copy durable, no later record
    Copying --> CopyThenData: append follows copy before completion
    CopyThenData --> DataPinned: copy durable, move first pin
    DataPinned --> Retired: confirmed flush or obsolescence
    Idle --> Retired: confirmed empty seal or obsolescence
    Copying --> Retired: authorized unpin
    CopyThenData --> Retired: authorized unpin
    Retired --> [*]
```

These are explanatory states, not a second enum persisted in the ring. `idle` membership, the durable frontier and the pending move queue encode them. In particular, the tracker may have registered a marker before its write completes; `last_lsn ≤ D` prevents selection of that undurable history.

### 7.2 Selection and packing

`ExtentPinTracker::prepare_copy` is called immediately before packing. The reactor is the serialization point for both the copy and any first append.

1. Reject selection if `moves` is non-empty or no marker-only keys exist. Check reactor health, demand, slot availability and `H - Tₚ + B ≤ C` before starting.
2. Traverse `by_first_lsn` in ascending order. Remember where the current equal-LSN group began in the candidate vector.
3. For each key, require its original `InitExtent` in `idle`, its bookkeeping threshold covered by `D`, and room in the 104-marker block.
4. On an ineligible key or overflow **within a group**, discard the entire partial group and stop. Earlier complete groups remain eligible. Do not jump over the blocker. If the first group is mixed, select nothing.
5. Prepend selected markers with zero application reservation charge. Pack them immediately, without another command drain, into a dedicated one-block batch. Ordinary records stay behind the copy. Multiple old blocks can collapse into one.
6. `track_submission` records a conditional move for each equivalent initializer. No client callback, stream offset, producer sequence, SM update or S3 object is generated by a physical copy.
7. On contiguous completion, `commit_copies` checks that each key is still pinned at exactly `old`. Only then replace `(old, sid, eid)` in the ordered index with `(new, sid, eid)`, update `first_lsn` and reset the reclaim cooldown. Compute the safe tail again and schedule a checkpoint.

**Why whole groups?** Two live markers can share a physical batch with a third extent's data. Moving one cannot make that batch reusable. At the limit of free space a partial copy could consume the only cleaner block without releasing any space. The cap on initializers in normal batches makes a fully eligible source group fit even when its original batch also contained now-retired data.

### 7.3 First append, deletion and late completion

| Serialization order | Tracker behavior | Recovery argument |
|---|---|---|
| `Init → Append → selection` | Append removes `idle` eligibility as it is packed. | Keep the original initializer and data. Use normal seal/flush. |
| `Init → selection → Append already queued` | Prepend the copy before the pending append. No command-processing pass intervenes. | The physical order is `Init → copy → Append`, even if application admission came first. |
| `Init → copy → Append → copy completion` | Append removes `idle`, but does not cancel the conditional move. | Moving to the copy is still safe: it precedes the append. A new copy is no longer eligible. |
| `Init → copy → unpin → completion` | The old key no longer exists or no longer matches. Ignore the completion. | An authorized deletion or truncation cannot be undone by stale I/O. |
| `Submit → unpin` in the same command drain | `retire_pending` removes matching not-yet-packed records and releases their outstanding charge. | A queued record cannot recreate a pin after retirement. The caller must already have authority to retire it. |
| `Init → Append → duplicate Init` on disk | Not a legitimate relocation prefix. Reject the stream during logical replay. | No reset of an existing data writer. |

### 7.4 Worked LSN trace

All positions below are in multiples of `B`. Assume a 256-block ring; intervening extents have already retired. `Tₚ = 8`, `D = H = 220`. A and B are idle; C is data-bearing.

```text
Before:    8:[Init A]   9:[Init B]   10:[Init C + data]   ...   220:head
Copy:      8:[Init A]   9:[Init B]   10:[Init C + data]   ...   220:[A', B']   221:head
First A:   8:[Init A]   9:[Init B]   10:[Init C + data]   ...   220:[A', B']   221:[Append A]
```

| Event | `D` | A pin | B pin | C pin | `T` | `Tₚ` |
|---|---:|---:|---:|---:|---:|---:|
| Before selection | 220 | 8 | 9 | 10 | 8 | 8 |
| Copy submitted, later append completes out of order | 220 | 8 | 9 | 10 | 8 | 8 |
| Copy closes the gap; both batches now contiguous | 222 | 220 | 220 | 10 | 10 | 8 |
| Tail checkpoint completes | 222 | 220 | 220 | 10 | 10 | 10 |
| C confirmed flushed, before the next checkpoint | 222 | 220 | 220 | — | 220 | 10 |

Only the two old source blocks become reusable at the first checkpoint. A and B now share a batch. B is still idle, but cannot cause a move past A's data dependency. If the process dies before the checkpoint, replay may see both copies; if it dies after it, the replacements are already durable.

---

## 8. Data Reclamation, Checkpointing & Backend Parity

### 8.1 Non-empty extents

Copying a marker is not the data reclamation mechanism. `collect_reclaim_candidates` skips keys in `idle` and signals the oldest non-idle candidates through `CompletionSink::on_reclaim_needed`. The EN uses a bounded channel of 1,024 entries and `try_send`. A full channel delays work until another wave; it does not authorize reclamation.

```mermaid
sequenceDiagram
    participant J as Journal reactor
    participant EN as EN worker and update tasks
    participant W as Stream writer
    participant SM as StreamManager
    participant S3 as Object store
    J-->>EN: Tail pin candidates, nonblocking
    EN->>W: Revalidate target under stream token
    alt Mutable and non-empty
        W->>W: JournalReclaim rollover or seal-only
        W-->>EN: SealOutcome
        EN->>SM: UpdateExtentImmutable after applicable barriers
        SM-->>EN: UpdateExtentAck with epoch status
    else Immutable
        EN->>EN: Retry unacknowledged seals and authorized flushes
    end
    opt Upload authorized for non-empty range
        EN->>S3: Upload authoritative range
        S3-->>EN: Object write successful
        EN->>SM: UpdateExtentFlushed
        SM-->>EN: Metadata commit acknowledged
        EN->>J: UnpinExtent
        J->>J: Recompute logical tail and checkpoint
    end
```

| At worker execution | Action |
|---|---|
| Stream flagged corrupt | Preserve pins; a failed reconstruction cannot be cleaned by guessing. |
| Stream or extent missing from RAM | No unpin merely for being absent. Explicit deletion, committed truncation or reconciliation owns retirement. |
| Already `Flushed` | Release the redundant pin. |
| Empty mutable extent | No EN-side unpin or forced seal. The reactor owns marker movement. |
| Non-empty mutable extent | Recheck target and state under the stream writer, then use `SealReason::JournalReclaim`. |
| Immutable, not flushed | Retry lifecycle notifications and already authorized uploads. Do not invent authorization. |

The important distinction is **object creation versus metadata confirmation**. A successful object PUT is insufficient for a data pin. If notification is lost or the update queue fills, keep the pin and let retry/reconciliation converge. After SM confirmation, `confirm_extent_flushed` marks local state evictable, releases the pin and attempts deferred successors. An acknowledged empty seal needs no empty object.

### 8.2 Two-stage tail advancement

1. `reclaimable_tail_lsn(D)` returns the minimum first pin capped at `D`, or `D` when unpinned. Unpinning the final extent while writes are outstanding must not skip those writes.
2. Advance the reactor's logical `tail_lsn` monotonically. A normal checkpoint can be coalesced. The checkpoint delta is `min(4 MiB, max(C / 4, B))`. Pressure, relocation and shutdown provide additional opportunities to persist progress.
3. Increment `superblock_seq`, encode the new tail and checksum, and write the alternating slot. `io_uring` keeps the in-flight tail distinct from a newer pending tail.
4. Publish the tail atomic only after the relevant durability operation succeeds. A previously scheduled checkpoint cannot release a newer tail that arrived while it was in flight.
5. Re-check remaining physical space before further packing. Never overwrite a batch still reachable from the last durable checkpoint merely because the in-memory indexes advanced.

### 8.3 Backends

| Concern | Linux [`uring_engine.rs`](../../components/journal/src/uring_engine.rs) | [`portable_engine.rs`](../../components/journal/src/portable_engine.rs) |
|---|---|---|
| Data I/O | Pipelined writes; fixed-file/buffer optimizations when available. `RWF_DSYNC` or linked data-sync fallback. | Positioned `write_all_at` followed by `sync_data`. |
| Ordering | Track in-flight data and padding, then drain out-of-order completions starting exactly at `durable_lsn`. | A successful synchronous write and sync establish the next durable boundary. |
| Cleaner | Needs an available slot. Select at most one wave before packing. | Select at most one wave per demand pass before ordinary packing. |
| Wrap | `PadWrap` is part of ordered completion. Do not reuse a busy padding buffer. | Limit packing to the contiguous region or write padding before the next batch. |
| Checkpoint | Schedule a separate superblock write and publish its captured tail on durable completion. | Persist synchronously; a failed checkpoint leaves the previously published tail in force. |
| I/O failure | Fatal submission, short write or failed durability completion impairs the engine and notifies the sink. | Data or padding write failure impairs the engine. A superblock failure logs a warning and cannot grant space. |

`O_DIRECT` changes the I/O path; it does not by itself provide a durability barrier. Conversely, direct I/O being enabled does not prove native `io_uring` is active. `flush_sync` is a journal-drain operation, not a request to flush every stream to S3 or checkpoint every unpin.

### 8.4 Progress limits

A cleaner wave is bounded work, not a guarantee of positive net free space. Copying one fully occupied marker block to one new block may only move the obstruction. Packing markers from several sparse batches can recover more space. A mixed oldest group, unavailable upload destination, impaired device, unconfirmed metadata or a working set larger than the ring can still cause `RingFull`. Returning backpressure is correct in these cases. The cleaner must not spin copying its own output when there is no new demand.

---

## 9. Startup Replay & Reconciliation

### 9.1 Physical scan precedes logical reconstruction

```mermaid
flowchart TD
    A["Open device and validate geometry"] --> B["Select valid superblock with highest sequence"]
    B --> C["Scan from persisted tail in LSN order"]
    C --> D["Restore physical pins and completed copies"]
    D --> E["Group by stream, epoch, extent"]
    E --> F{"Identical InitExtent prefix?"}
    F -->|Yes| G["Create one writer, replay changes in original order"]
    F -->|"Suffix from advanced tail"| H["No writer; retain pin for SM lookup"]
    F -->|"Invalid history"| I["Fence stream, remove partial state, retain pins"]
    G --> J["Fence recovered epoch and seal locally"]
    J --> K["Connect and resolve authoritative metadata"]
    H --> K
    K --> L["Retry, upload authorized data, or retire confirmed history"]
```

[EN startup](../../components/extent-node/src/lib.rs) opens the journal and applies replay before accepting client traffic or sending `Connect`. There are two independent reconstruction passes:

1. **Physical pass** in [journal replay](../../components/journal/src/replay.rs) and `JournalEngine::open_and_replay`. Choose the highest-sequence valid slot, validate the configured geometry and scan at most one ring from its tail. Check header CRC, magic, expected absolute LSN, alignment and physical bounds. Validate `PadWrap` against the boundary. For data batches, read the body, validate payload CRC and decode exactly the declared records. A stale LSN, hole, torn batch or invalid payload ends the recoverable prefix; never skip a hole to reach a later valid-looking completion. An otherwise valid batch over the hard format ceiling is an explicit startup error. Replay may grow its buffer for an older batch larger than the current runtime `M`.
2. **Logical pass** in [EN journal replay](../../components/extent-node/src/store/journal_replay.rs). The engine first rebuilds pins in physical order, committing equivalent copies through each validated batch end. The store then groups references by `(stream_id, epoch, extent_id)` in a `BTreeMap`, preserving record order within each group. Process groups in logical order so a relocated older marker cannot make an older epoch the active view. Logical ordering must not be used to reconstruct physical pin positions.

The scanner identifies a **valid prefix**, not the reason the next block is invalid. It cannot distinguish all media corruption from an interrupted write. If neither superblock decodes, the current loader initializes a fresh slot; this behavior is not evidence that the device belonged to the expected replica. Recovery of both lost superblocks is outside this design.

### 9.2 Record grammar and replay decisions

| Observed history for one logical key | Handling |
|---|---|
| One initializer, no `AppendEntries` | Rebuild a fenced writer with an `ENTRY_HEADER_SIZE` arena instead of reserving the nominal payload capacity. Disable explicit pool enablement for the empty replay. Keep start, epoch, RF and timestamp policy. |
| Repeated equivalent initializers before changes | Consume the maximal identical prefix and initialize exactly once. Copies do not reset producer state. |
| Initializer followed by appends | Restore capacity, then call `replicate_raw_batch` with the recorded offset, byte position, count, span and raw bytes. Reapply enabled producer sequences in order. |
| `SealExtent` in the changes | Apply the optional decodable snapshot and local sealed end. A local seal still needs authoritative SM reconciliation. |
| Conflicting initializer or any initializer after a change | Flag the stream corrupt. Do not install a partial recovered stream. |
| No initializer, first replayed batch LSN nonzero, no later initializer in this group | Keep a physical pin and include the key for SM reconciliation. Do **not** create a writer or a zero-length seal reply. |
| Missing initializer at the initial log origin, or data before a later initializer | Fail closed for that stream. |
| Allocation failure, missing required writer or rejected raw append | Remove partial stream state, record the corrupt stream, fence the epoch and preserve its pins. Other streams can still recover. |

**Why a suffix can be valid.** Suppose extent `B18` was flushed and unpinned, but another stream's marker still pins a batch between `Init(B18)` and the last append for `B18`. A checkpoint may advance beyond `Init(B18)` while retaining that last append. On restart, discarding stream B wholesale would hide a perfectly valid `B19`. Replaying `B18` as an empty extent would also be wrong. Keep its key for reconciliation and apply `B19` only from its own initializer. A nonzero LSN alone is not permission to unpin.

### 9.3 Local fencing and metadata convergence

`RecoveredJournalStream` carries the latest epoch, its extent IDs and older `(epoch, extent_id)` pairs. A recovered writer is locally sealed, not reopened. The EN retains the recorded RF even with an empty peer-address vector. `RF ≥ 2` must not be classified as standalone merely because peers have not reconnected.

- Suppress `ReportExtents` for the recovered epoch. Otherwise an SM leader election can advance the next prepare's lower bound past unreported predecessors. `SealExtentNodePrepare` supplies the chain for the epoch transaction.
- Mark unflushed latest-epoch writers as pending seal flush. Do not grant upload authority solely because replay found data. A newer live epoch must not inherit the old `recovered_from_journal` flag.
- After `Connect`, allow a brief initial delay (200 ms) and retry reconciliation with backoff (250 ms initially, capped at 5 s). `DescribeStream` uses a 10,000-extent window. If that window might be truncated, use targeted `DescribeExtent` before treating a missing key as absent.
- While `max_sm_epoch ≤ recovered_epoch`, latest-epoch records other than confirmed `Flushed` remain pending. This handles a describe racing the seal transaction and a restarted replica that misses Phase 2. Older epochs and latest extents after a newer epoch becomes visible can take the full reconciliation path.

| SM result on the full path | EN action | Pin |
|---|---|---|
| Stream explicitly unknown | Retire the stream's journal history. | Release stream pins. |
| `Flushed` | Mark matching local extent flushed when present. | Release. |
| `Immutable`, non-empty, local writer available | Correct to SM's end, authorize flush and enqueue with `check_exists_before_put = true` using SM's epoch. | Retain until flush confirmation. |
| `Immutable`, non-empty, no local writer | Cannot upload a suffix or create a substitute. Retry metadata resolution. | Retain. |
| Confirmed sealed empty | Complete local retirement without requiring an empty S3 object. | Release. |
| Confirmed absent/superseded, absence allowed | Retire the obsolete key. | Release. |
| `Mutable`, ambiguous absence, transient RPC error or failed enqueue | Keep pending; retry rather than converting uncertainty to success. | Retain. |

---

## 10. Seal Resolution, Producer State & Retirement Authority

### 10.1 Primary evidence versus replica quorum

The [SM seal resolver](../../components/stream-manager/src/store/seal_resolution.rs) distinguishes current live primary state, a fenced replay from the requested epoch, affirmative missing-state replies and unreachable nodes. An EN with no eligible state returns `UnknownStream`; a recovered last extent below `extent_id_from` cannot stand in for the requested successor.

Let `w = floor(RF / 2) + 1` be the write quorum, including the primary. The fallback seal quorum is `RF - w + 1`. It intersects every write quorum. This is **not** the count of secondary ACKs needed for a normal append.

| RF | Normal write quorum | Required secondary responses for fallback seal | Implication |
|---:|---:|---:|---|
| 1 | 1 | 1, but no secondary exists | Recovery needs valid primary evidence or explicit repair. |
| 2 | 2 | 1 | A surviving secondary can resolve the seal. |
| 3 | 2 | 2 | A single surviving secondary alone is insufficient. |

| Evidence | Normal resolution |
|---|---|
| Live primary successfully prepares | Use its authoritative reply, including predecessor ranges. |
| `RF = 1`, primary replays the epoch | Use the valid recovered reply; there is no secondary dependency. |
| `RF ≥ 2`, primary replays, enough secondary responses | Prefer intersecting secondary evidence. `resolve_secondary_seal_quorum` selects the maximum `(extent_id, end_offset)` **after** the count check. Do not blindly commit a longer local tail. |
| `RF ≥ 2`, valid recovered primary, every secondary explicitly reports `UnknownStream` | Permit recovered-primary fallback for the full volatile-loss case. Preserve the predecessor chain up to the selected tail. |
| Missing/unreachable primary and sufficient valid secondary evidence | Use the ordinary secondary resolution path. A missing journal does not invalidate independent quorum evidence. |
| No quorum, some replicas unreachable | Follow the resolver's retry/error path. A timeout is not an affirmative `UnknownStream`. |
| All replicas lack state, no valid primary evidence | Do not use the automatic volatile-only recovery policy for JournalS3. See [force-seal repair](stream-force-seal-repair.md) for a separate operator decision. |

An all-secondary-unknown response permits use of **existing** primary evidence. It cannot create evidence. Conversely, a recovered primary is not entitled to advance unreplicated data when a live secondary quorum gives a different answer. The guarantee is preservation of acknowledged data under the stated failure model, not proof that every recovered byte was acknowledged.

### 10.2 Producer checkpoints at a zero-length boundary

A 39-byte initializer has no producer snapshot. At the original SM boundary, a valid empty replay has made no new producer progress. Replacing the metadata checkpoint with an empty table could make retries of earlier producer sequences appear new.

`build_primary_resolution` chooses `ProducerStateUpdate::Preserve` for this case only when **all four** predicates are true:

1. `reply.recovered_from_journal` is true.
2. `reply.start_offset == reply.end_offset`.
3. `reply.end_offset == start_offset` from SM.
4. `reply.predecessors.is_empty()`.

Do not generalize this to all empty replies. An empty successor after unreported predecessors may close a non-empty chain. For ordinary primary replies, a non-empty snapshot is decoded/truncated to the selected end by the seal resolver; an invalid blob is an error. An empty live table can intentionally clear a stale checkpoint. Secondary resolution follows its own quorum snapshot rules.

### 10.3 Sources of retirement authority

| Authority | Effect on journal history |
|---|---|
| `UpdateExtentFlushed` acknowledged by SM | Release the data-bearing extent pin, mark local state flushed and allow deferred work to resume. |
| Active SM ACK of an empty autonomous seal | Complete local retirement without uploading an empty payload. Do not retire the separately initialized successor. |
| `SealExtentNodeCommit` | For the committed epoch, remove superseded extents above the selected ID and release the selected extent if its committed end equals its local start. Correct the retained range; non-empty predecessors still need the normal upload path. |
| Explicit stream deletion | Close matching pending receipts and unpin the stream. The journal command drain also discards already queued matching records that have become obsolete. |
| Authoritative startup reconciliation | Apply the per-state rules in §9.3. A transient lookup failure or a truncated description is not a tombstone. |
| Physical marker relocation | Substitute one pin location for another. **Never** retire the logical extent. |

A new epoch, a successful local seal, the start of an upload, and an empty arena are not by themselves evidence that all old data is disposable.

---

## 11. Crash Windows & Safety Argument

The recovery model assumes storage honors successful durability operations and that the primary device containing required journal history survives the outage. It covers process termination and loss of volatile replica state. Device destruction, silent corruption beyond the valid-prefix model and administrative truncation require independent evidence or repair.

| Interruption point | What may be on disk | Required behavior |
|---|---|---|
| Before reservation or while allocation fails | No new marker | No successful activation based on this attempt. Release unused budget. |
| After installation, before marker durability | RAM view; marker may be absent or incomplete | Do not ACK registration or publish the successor as ready. Retry through the same lifecycle. |
| Marker durable, registration response lost | Valid marker; client/SM outcome uncertain | A duplicate request must not reset data or emit another logical creation. Recovery remains fenced pending SM resolution. |
| Predecessor quorum reached, successor not yet durable | Predecessor data may be recoverable; successor may not be | Do not send an update naming that successor before its barrier. A seal-only result is distinct. |
| `AppendEntries` completes beyond a hole | Later bytes may be readable on media | Do not advance `D` or ACK past the hole. Replay stops at the hole. |
| Copy issued, no completed copy | Old marker retained | Use old history. A torn replacement at the scan boundary cannot displace it. |
| Copy physically complete but earlier batch missing | Old pin plus a possible later copy | Keep old pin until contiguous completion. No checkpoint may skip the dependency. |
| Copy durable, checkpoint not durable | Both initializers may be scanned | Coalesce the equivalent prefix before constructing one writer. |
| Checkpoint durable, old slot reused | Replacement is reachable; old bytes can be stale | Start at the persisted tail and validate absolute LSN. Do not search backward for the original. |
| First append packed while move is pending | Copy precedes the append | Complete the move if the original pin still matches. Keep the replacement as a data pin. |
| Unpin races a queued write or late copy | Obsolete bytes may still be present | Cancel matching queued work, ignore stale pin moves and reconcile old bytes against SM after restart. |
| S3 PUT succeeds, SM confirmation lost | Object may exist while the pin remains | Retry or reconcile with an existence check. Do not release a data pin on PUT alone. |
| SM leader changes between prepare and epoch commit | Local writers immutable, SM may still show mutable | Keep the recovered epoch fenced and preserve the predecessor chain; retry resolution. |
| Second outage during recovery | Newest extent may be empty while older data is not flushed | Reconstruct the newest marker and older histories separately. Validate both resumed writes and old data. |
| Journal replaced, primary cannot establish current history | Earlier objects or unrelated records may exist | Do not infer `[start, start)` from an address, incarnation, stale extent or negative response. |

### 11.1 Why moving a pin is safe

Let `o` be the original initializer's batch, `n` the replacement batch and `a` the first subsequent data batch. The reactor selects a copy only while no payload or seal for that key has been serialized. Selection and packing are not separated by another command drain. Thus any first data after selection is physically after the dedicated replacement batch: `o < n < a`.

- Before `D` covers `n`, the live pin remains at `o`. Physical reuse also requires `Tₚ` to advance; the original is protected.
- Once `D` covers `n`, the replayable history starting at `n` contains the same initialization and every subsequent data record in order. The old copy is redundant, not the append.
- The conditional update requires that the key still points to `o`. An already retired key cannot be reinserted by completion.
- After the checkpoint, `Tₚ` cannot exceed the earliest remaining dependency. Before that checkpoint, seeing both copies is harmless because the only accepted duplicates form an identical prefix.

This argument depends on batch-granular contiguous completion, physical serialization in the reactor, and the non-reuse assumption in §2.1. Changing any of them requires revisiting both the move proof and the replay grammar.

---

## 12. Configuration, Cost Model & Observability

### 12.1 Configuration surface

The [EN configuration](../../components/common/src/config.rs) is wired into `JournalConfig` by [EN startup](../../components/extent-node/src/lib.rs). There is no user-facing lazy/eager switch. All JournalS3 primaries follow one lifecycle.

| Setting | Default | Interpretation |
|---|---:|---|
| `journal_path` | Empty | No local journal; the node cannot admit a JournalS3 primary. |
| `journal_size_bytes` | 10 GiB | Total file/device budget, not usable data capacity. `0` uses the size of an existing file/device; a new file needs a valid size. |
| `journal_io_depth` | 64 | Clamped to `1..=256`; affects pipelined Linux I/O, not the number of permitted logical extents. |
| `journal_max_batch_bytes` | 512 KiB | Rounded up to 4 KiB, minimum 8 KiB, maximum 64 MiB. Also reserves wrap headroom. |
| `journal_direct_io` | `true` | Prefer `O_DIRECT`; check actual open and backend status. |
| `JournalConfig::reclaim_high_watermark_ratio` | `0.80` | Journal-level threshold, not an additional EN config key in this revision. |
| `force_portable_engine`, `force_disable_rwf_dsync` | `false` | Journal-level backend test controls. The latter is not proof the host successfully selected `io_uring`. |
| `flush_interval_secs` | Independent EN policy | Setting `0` disables time-based flush, not pressure-driven `JournalReclaim`. |

The minimum data region is 1 MiB, plus the 8 KiB superblock area. A nonzero undersized regular file is rejected rather than silently extended into an apparently new journal. An existing regular file with a nonzero configured size must match after alignment. Block-device capacity is bounded by the actual device and any positive configured limit. A decoded superblock must agree with the effective ring geometry.

### 12.2 Cost and sizing

- **Registration latency:** an isolated primary creation pays for local durable completion. Concurrent creations can share a batch. Do not extrapolate a per-append sync cost from a registration benchmark.
- **Append cost:** no first-write atomic flag or per-append initializer allowance. Data still needs admission, serialization, disk completion and any required replica ACKs.
- **Idle footprint:** `N` isolated one-marker batches may occupy `N × 4096` bytes initially. A densely packed marker-only log needs at least `ceil(N / 104) × 4096` bytes, ignoring data, wrap and checkpoints. This is a lower bound, not a guarantee of packing efficiency.
- **Memory:** each idle pin retains marker metadata, not raw data. Recovery groups references to validated records; it does not make a second copy of each payload for sorting. Empty replay still consumes writer/index metadata and a minimal arena. Non-empty replay can fail its memory budget and must fail closed.
- **CPU:** ordered pin updates cost `O(log P)` for `P` live pins. Selection stops at a blocker or one block of candidates. A reclaim wave limits notifications, not necessarily the number of visited cooldown/idle entries. Retirement may scan queued work; benchmark high churn independently of steady append throughput.
- **Stall budget:** approximate remaining time under a blocked tail as `max(0, C - M - B - V) / physical_write_rate`. Use aligned journal bytes per second, including padding and cleaner writes, not application payload throughput. Upload latency, batching and checkpoint delay make this an estimate, not an SLA.

### 12.3 Interpreting signals

| Signal | What it answers | What it does not prove |
|---|---|---|
| `en_journal_used_bytes`, `en_journal_capacity_bytes` | How much ring space is occupied relative to the physical data region? | Admission also includes `queued_bytes`, wrap and cleaner reserves. Used space can include uncheckpointed history. |
| `en_journal_writes_total`, `en_journal_batches_total`, `en_journal_bytes_written_total` | How many records, batches and aligned bytes are written? | Record count is not application ACK count. Initializers, copies and seals contribute. |
| `en_journal_inflight_io`, `en_journal_sync_duration_us` | Is disk work outstanding or slow? | Not a quorum or tail checkpoint measurement. Interpret the sync metric as the exported maximum, not a percentile. |
| `en_journal_reclaim_triggers_total` | How many candidates have been signaled for EN reclaim? | Neither successful uploads nor completed marker moves. |
| `JournalStats::relocated_markers_total` | How many markers have been packed for relocation? | Internal counter, incremented during packing. Not a durable-copy or exported Prometheus counter. |
| `journal.pins`, `journal.data_pins` | Fault-build observations: all live keys versus keys not classified idle. | Not public monitoring APIs. `data_pins` includes non-idle recovery fragments. |

The [readiness drain check](../../scripts/test_harness/suites/readiness.py) waits for S3 queue/in-flight work and, when journal bytes are occupied, checks `journal.data_pins`. Requiring `journal.pins == 0` would misclassify a healthy, empty successor as a backlog. Conversely, draining data is not proof that idle markers survive a restart; use the explicit seal and append checks below.

### 12.4 Operational diagnosis

| Symptom | Check first | Safe interpretation / action |
|---|---|---|
| `RegisterExtent` stalls or times out | Actual backend, disk sync latency, pending marker, epoch fence, journal health | Retry the same assignment through SM. Never synthesize success from the RAM view. |
| High usage with few or no data pins | Pending tail checkpoint, isolated idle markers, cleaner demand and physical space | Observe a subsequent admission attempt or pressure wave. An idle gauge need not fall without new work. |
| Reclaim triggers climb but tail does not move | Oldest data pin, upload queue, SM ACK delivery, deferred successor, corrupt-stream flag | Fix the blocking dependency. Repeated notifications are not evidence of physical reuse. |
| Cold reads succeed but seal fails | Requested epoch/extent, journal device, recovered lower bound, each replica's response | Distinguish an affirmative negative response from a timeout. Restore the correct journal or quorum before considering explicit repair. |
| Replay consumes unexpected arena capacity | Number of non-empty histories, nominal capacity, unconfirmed uploads, memory budget | Do not classify a data-bearing history as empty to fit the budget. Preserve pins on reconstruction failure. |
| Native run looks identical to portable | Reactor probe logs, selected write path and I/O capability messages | Report the backend actually selected, not merely the test parameter. |

---

## 13. Compatibility, Deployment & Rollback

### 13.1 Interface changes

- **Persistent records:** reuse the v1 `InitExtent` encoding. Copying does not require a new on-disk record type. Do not confuse compatible record bytes with a compatible **recovery contract**.
- **Superblock:** remove the previous-owner extension and boot-time owner checkpoint. Retain CRC, sequence, geometry validation and rejection of nonzero undersized files.
- **RPC and metadata:** remove the owner-specific missing-state proof from seal error replies and the corresponding SM inference plumbing. Ordinary node incarnation, liveness and epoch fencing are separate concerns and remain in use. No new SQL table, client append field or SM relocation RPC is required.
- **EN:** remove `FLAG_JOURNAL_INIT_EMITTED`, `take_needs_journal_init`, the first-write initializer builder and associated append reservations. Keep `ForwardInitExtent` for secondary replication.
- **Observability:** fault harness drain checks distinguish live idle markers from unflushed data. They are not interchangeable with a zero-used-bytes assertion.

### 13.2 Rollout constraints

1. Inventory JournalS3 primary assignments, device paths, effective ring sizes and outstanding uploads. Verify that metadata, devices and backups correspond to the same deployment.
2. Use a clean test deployment or a coordinated drain and upgrade. Resolve active legacy epochs **before** relying on the new recovery contract. An unwritten legacy successor may have no initializer anywhere; startup cannot retroactively prove it was empty.
3. Deploy matching EN, SM and RPC artifacts. Do not assume a mixed-version rolling upgrade is supported. Preserve the journal device and geometry across a restart. Never create a replacement ring as a way to make a seal succeed.
4. On a canary, create a stream without appending, restart, seal the recovered epoch, verify the next offset, then exercise repeated ring wrap with a quiet marker and a hot writer. Confirm ordinary S3 and Memory traffic does not journal.
5. Before rolling back, quiesce admission and resolve outstanding histories with the version that understands copied markers. A reader that treats every physical initializer as a new logical creation is not a safe downgrade target. This feature supplies no automatic legacy migration or downgrade converter.

**Operational boundary:** do not truncate a ring, reset metadata, manufacture a marker from an SM row or invoke a data-loss repair as part of ordinary deployment or verification. If normal recovery lacks proof, stop and preserve the evidence.

---

## 14. File-by-File Implementation Map

| Module | Responsibility / review point |
|---|---|
| [Journal API](../../components/journal/src/lib.rs) | Configuration, `JournalReservation`, admission, queue retirement, `CompletionSink`, restore pins before starting the reactor. |
| [Format](../../components/journal/src/format.rs) and [device replay](../../components/journal/src/replay.rs) | Fixed marker length, block geometry, CRC validation, alternating checkpoints and valid-prefix scan. |
| [Pin tracker](../../components/journal/src/tracker.rs) | `record`, `track_submission`, `prepare_copy`, `complete`, `commit_copies`, candidate selection and coordinated index updates. |
| [Linux reactor](../../components/journal/src/uring_engine.rs) and [portable reactor](../../components/journal/src/portable_engine.rs) | Room checks, copy isolation, marker-count cap, physical submission, completion ordering and checkpoint publication. Change both when modifying these invariants. |
| [Store](../../components/extent-node/src/store/mod.rs) and [registration](../../components/extent-node/src/store/register.rs) | `PendingInit`, `reserve_init`, `wait_init`, sink callbacks, receipt cancellation, health, progress reporting and registration ACK. |
| [Extent](../../components/extent-node/src/extent.rs) and [stream lifecycle](../../components/extent-node/src/stream/lifecycle_and_seal.rs) | Remove lazy primary flag; preserve secondary behavior; allocation and deferred successor state. |
| [Rollover](../../components/extent-node/src/store/append/rollover.rs) and [ordered updates](../../components/extent-node/src/stream_manager_client/updates.rs) | Pre-reserve, allow seal-only outcomes, submit marker, dispatch barriers, gate retries and handle empty SM ACKs. |
| [Single append](../../components/extent-node/src/store/append.rs), [same-stream batch](../../components/extent-node/src/store/append/append_batch_inner.rs), [drain](../../components/extent-node/src/store/append/drain.rs), [raw](../../components/extent-node/src/store/append/raw_batch.rs), [split](../../components/extent-node/src/store/append/split_batch.rs) | Data-only reservations and submissions. No path should reconstruct initialization on first write. |
| [ACK queue](../../components/extent-node/src/ack_queue.rs) and [consumer](../../components/extent-node/src/ack_queue/consumer.rs) | Existing cumulative quorum and journal watermarks, predecessor seal barriers, stale callback handling. |
| [EN startup](../../components/extent-node/src/lib.rs), [logical replay](../../components/extent-node/src/store/journal_replay.rs), [inspection](../../components/extent-node/src/stream/inspection.rs) | Startup ordering, logical grouping, lightweight idle reconstruction, recovered-epoch suppression and SM convergence. |
| [Seal lifecycle](../../components/extent-node/src/store/seal.rs) | Report filtering, prepare response gate, lower-bound checks, commit truncation and empty marker release. |
| [SM store](../../components/stream-manager/src/store.rs) and [seal resolution](../../components/stream-manager/src/store/seal_resolution.rs) | Intersecting fallback quorum, full-restart handling and producer-state preservation. |
| [FlatBuffers protocol](../../components/rpc/flatbuffers/protocol.fbs), [frame header](../../components/rpc/src/frame/header.rs), [metadata types](../../components/stream-manager/src/metadata/types.rs) | No owner-based proof on the missing-state path. Keep client-facing stream semantics unchanged. |
| [Prometheus](../../components/extent-node/src/metrics/prometheus.rs), [OTLP](../../components/extent-node/src/metrics/otlp.rs), [readiness suite](../../scripts/test_harness/suites/readiness.py) | Separate exported pressure telemetry, internal move counters and fault-only observations. |

---

## 15. Verification & Testing Plan

### 15.1 Required regression coverage

| Layer / source | Test or scenario | Acceptance criterion |
|---|---|---|
| [Journal unit tests](../../components/journal/src/tests.rs) | `marker_relocation_waits_for_durability_and_orders_first_append` | No move before contiguous completion; a later append follows the copy and prevents a subsequent marker-only relocation. |
| Journal | `retired_marker_cannot_be_resurrected_by_late_completion` | An unpin between copy submission and completion leaves no live pin. |
| Journal | `marker_survives_repeated_wrap_and_first_append_on_both_engines` | Force portable and request default backend; repeatedly wrap a small ring, append to the idle key, reopen and observe one logical initialization before the data. Verify selected backend separately. |
| Journal | `persisted_tail_blocks_wrap_overwrite_before_superblock_durable`, `atomic_reserve_prevents_concurrent_ring_full_race` | Checkpoint lag never grants space. Concurrent reservations cannot both spend the last available budget. |
| Journal | `torn_write_crc_corruption_truncates_replay_cleanly_at_crash_boundary`, `replay_rejects_mismatched_ring_size_and_recovers_larger_than_max_batch` | Stop at invalid data, reject geometry mismatch and recover a valid larger historical batch. |
| [EN tests](../../components/extent-node/src/store/tests/journal_s3.rs) | `journal_s3_append_batch_inner_and_split_batch_journal_and_gate_acks` | With capacity held, seal-only creates no mutable successor. Release capacity, resume, wait for the new marker, retry registration without extra initialization and check batch ACKs. |
| EN | `replay_copies_are_idempotent_and_empty_extents_do_not_reserve_payload_capacity` | Equivalent copies, including an older epoch copied later, reconstruct once under a small memory budget. Conflicting markers fail the affected stream. |
| EN | `journal_replay_oom_allocation_failure_fails_closed_and_preserves_pins`, `journal_recovered_flag_is_scoped_to_recovered_epoch_only` | Data allocation failures quarantine the stream; a later live epoch is not treated as a replay. |
| EN | `journal_replay_retries_when_first_describe_precedes_epoch_seal`, `s3_flusher_defers_local_flushed_and_unpin_until_sm_ack` | Early describe is retried. A PUT alone does not release the pin. |
| [Durability integration](../../tests/journal_s3_durability.rs) | `memory_and_s3_never_write_journal_and_journals3_only_primary_writes` | Exactly one primary marker before any JournalS3 append; zero journal records from Memory, S3 and secondaries. |
| Durability integration | `quiet_stream_proactively_reclaimed_when_hot_stream_wraps_ring_multiple_times` | With a 4 MiB ring and time flush disabled, flush the quiet data stream, relocate idle markers, keep the empty stream in its original epoch before restart, seal it after restart and read back the hot and quiet data. |
| Durability integration | `rf3_journals3_second_outage_recovers_unwritten_successor` | Two outages, retry the seal idempotently, advance epoch and append at offset `32`. |
| Durability integration | `rf3_journals3_second_outage_refuses_lost_successor_journal` | ACK a real write at offset `32`, replace the primary journal, then refuse an unsupported automatic seal. No false empty epoch advancement. |
| Durability integration | Staggered RF=3 restarts, unreported autonomous extents, RF=1 abrupt restart | Preserve every acknowledged record, avoid premature fallback, and reconstruct a contiguous authoritative range. |
| [Repair integration](../../tests/stream_force_seal_repair.rs) | `journals3_and_unreachable_replicas_stay_fail_closed_until_manual_repair` | Keep explicit repair separate from ordinary automatic recovery. |

### 15.2 Fault-injection matrix

Use the [readiness harness](../../scripts/test_harness/suites/readiness.py) and [cluster harness design](cluster-test-harness.md) on isolated resources. Keep fault injection explicitly opted in. Validate that the intended fault was hit, not just that a workload completed.

| Case | Fault window | Required observation |
|---|---|---|
| `P0-1` | Second outage after epoch commit and before object upload | Establish an immutable unuploaded predecessor, recover the next epoch, verify original ACKs, drain data and resume at the boundary. |
| `P0-2` | Object upload blocked until a shared ring fills | Observe high usage and explicit `ResourceExhausted`; after clearing the fault, demonstrate resumed admission and intact ACKs. This is distinct from the healthy-wrap test. |
| `P0-3` | Raft leader change before and after seal transaction | No missing predecessor ranges, no duplicate committed intervals, and a valid successor. |
| `P0-4` | Fatal journal write at RF=1 and after secondary ACK at RF=3 | Observe the disk fault and local fencing; secondary ACK alone cannot turn the failed disk write into success. |
| `P0-5` | Concurrent seals against a replayed epoch | Check idempotent or legitimately superseded outcomes against authoritative epoch history and the ACK ledger. |

### 15.3 Local checks

Run from the repository root with the normal Rust build prerequisites. The integration tests use embedded Raft and a local file-backed object store; they do not establish production MySQL, COS or SSD behavior.

```bash
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --lib -p journal -p extent-node -p rpc -p stream-manager --no-fail-fast
cargo test --locked --test journal_s3_durability --test stream_force_seal_repair --no-fail-fast
PYTHONPATH=scripts python3 -m unittest discover -s scripts/test_harness/tests
```

Use a short temporary-directory path for the harness's Unix-domain socket fixture. Run the five P0 cases separately with dedicated fault-enabled binaries; the ordinary library and integration commands above do not inject those faults.

### 15.4 Evidence and remaining validation

The recorded local baseline for implementation `06489cf` was **346 Rust library tests, 16 integration tests, 40 Python harness tests and five local Raft P0 cases**, with 360 acknowledged records verified across the P0 cases. Formatting and workspace Clippy passed. These counts describe that revision, not a fixed future acceptance threshold.

The local kernel rejected `io_uring` capability probing and selected portable `pwrite` + `fdatasync`. The default-engine test therefore does **not** count as an independent native backend run. Before claiming native or cloud parity:

1. On a supported Linux host, record the selected reactor, actual direct-I/O status, queue depth and sync path. Repeat the marker, wrap, checkpoint and outage suites for native `RWF_DSYNC` and linked `Fsync(DATASYNC)` where supported, plus a forced-portable control.
2. Exercise abrupt termination before copy completion, between copy durability and checkpoint durability, and after checkpoint but before old-slot reuse. Record the selected superblock sequence, replay tail, chosen marker and first post-recovery offset. Tracker tests alone do not simulate every physical crash window.
3. Exercise mixed source batches, multiple sparse groups, the 104-marker boundary, a pending first append, dropped reclaim notifications and sustained S3 backpressure. Confirm monotonic physical frontiers and no loss of acknowledged records.
4. Benchmark isolated registration and concurrent activation separately from steady append. Report p50/p99 latency, physical bytes per acknowledged byte, marker-copy rate, checkpoint delay, admission failures and time to resume after clearing pressure. Compare identical ring geometry, storage, RF, payload and flush policy.
5. Repeat with the target storage and metadata backends. Validate exact IDs, offsets and payloads against the external ACK ledger, not just row counts or cold-read success. Preserve failed-run journals and metadata for diagnosis.
