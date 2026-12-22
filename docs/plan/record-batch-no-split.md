# Indivisible Kafka RecordBatches and single-extent appends

## Overview

**Contract:** carry one validated Kafka `RecordBatch` as one Lake Stream entry. Never divide that entry between extents. Replace the Extent Node's multi-extent `AppendBatch` fallback with a bounded request contract, whole-request rollover and explicit errors. Keep coalescing independent writes, forwarding groups, vectored socket writes and journal group commit.

**Implementation status:** the core contract is implemented. Sections describing `6d7f4c3` are historical; the test and performance matrices are qualification targets, not claims of measured gains. No backward-compatibility path is provided.

- Kafka Produce now validates one encoded batch per partition and returns code 10 for a topic size violation. Single-entry `append_entries()` uses a metadata-aware `Append` and signals the ordering gate after enqueue. MQTT canonical publishes share the singular broker API.
- Explicit native batches must fit the maximum extent including framing. The EN sizes a fresh successor for the entire new suffix. Independent RPCs retain their request IDs through client `writev`; only the EN groups compatible singles. The client does not know the stream's extent ceiling, so it no longer synthesizes an explicit `AppendBatch` from unrelated callers.
- Producer-sequenced singles are processed individually in both the EN dispatcher and follower drain. A deferred group publishes producer state only at the end, so the next batch or duplicate from the same producer must see its predecessor's committed sequence before validation. Socket writes can still be batched.
- The 64 MiB RPC body limit reserves 1 KiB for the fixed envelope plus 16 bytes per packed sequence slot. Topic creation checks the configured extent and RPC ceilings. JournalS3's default slot is 1,052,672 bytes, enough for the default maximum Kafka batch plus framing. At depth 64, the nominal slot pool rises from 32 MiB to 64.25 MiB. For custom settings the EN checks actual journal capacity before append; a broker cannot infer each remote node's journal configuration from the topic limit.
- Regression coverage includes RF=2 Zstandard replication, retry deduplication, a read inside the batch, the enqueue gate, exact-limit rollover and whole-request rejection. Full deployment performance and client interoperability must be measured separately.

| Decision | Proposed behavior |
| --- | --- |
| Kafka ingress | Exactly one magic-v2 batch per partition for supported Produce versions. Multiple partitions per request remain legal. |
| Integrity unit | Preserve encoded records, compression, producer metadata and logical offset span. Validate the entire batch before accepting its entry. |
| Storage unit | One Kafka batch maps to exactly one universal Lake Stream entry. New data in one explicit native request must fit a single extent. |
| Oversize | Reject permanent size violations before a new data mutation or a size-driven seal. A Kafka batch over the effective topic limit gets `MESSAGE_TOO_LARGE` (10). |
| Rollover | When only the current tail is too small, roll to a suitable successor and retry the same unit. Never publish a prefix to make space. |
| Replication | Reserve the required init and data frames on every current target before local data mutation. Reserve old-extent controls separately. Keep the same quorum and journal rules. |
| Performance | Remove the cross-extent planning path for oversized aggregates. Separately benchmark avoiding the one-entry packing copy. Do not claim a gain from code deletion alone. |
| Development policy | Adopt the bounded native API directly. Remove the split fallback and obsolete tests. No legacy mode, compatibility adapter or mixed-version rollout. |

**Reading guide:** sections 1–3 explain the scope and Kafka behavior. Sections 4–8 define sizes, API semantics, rollover and replication. Sections 9–10 address the single-entry fast path, recovery and Fetch. Sections 11–15 give the implementation sequence, tests, experiments, release criteria and remaining decisions.

Related plans: [variable-stride storage](record-batch.md), [append pipeline](pipeline.md), [Kafka broker](unified-broker-kafka.md), [idempotent producers](kafka-idempotent-producer.md), [timestamps](timestamp-type.md), [flow control](replication-flow-control.md), [arena sizing](memory-optimization-strategy.md), [retention](memory-retention.md) and [JournalS3](storage-class-journal-s3.md).

## 1. What splitting means here

The existing EN does **not** decompress a Kafka batch and scatter Kafka records over extents. The broker already turns an encoded batch into a single opaque payload. The split path operates one layer above that payload: it unpacks a multi-entry Lake Stream request and writes complete entries across more than one extent. This distinction determines what can safely be removed.

| Term | Definition | Can a container have multiple units? |
| --- | --- | --- |
| Kafka record | One logical key/value, timestamp and headers in a batch | Many records per batch, often compressed together |
| Kafka `RecordBatch` | One encoded magic-v2 batch with header, CRC and records | Many batches in a topic log; proposed one per Produce partition in a request |
| Produce request | Kafka request containing topic/partition data and request-level options | Many topics and partitions; no new cross-partition transaction |
| Lake Stream entry | One opaque payload plus a storage header. Logical stride is `offset_span`, not necessarily one. | One encoded Kafka batch per entry on this path |
| Native `AppendBatch` | An RPC with explicit `entry_count`, packed entries and optional sequence metadata | Can carry several entries, whether explicitly requested or synthesized by a client writer |
| Coalesced run | Several independent operations combined for efficiency | Boundaries and final responses must remain recoverable |
| `ForwardBatch` | A replication representation for a contiguous run in an extent | Several whole entries can share one forward |
| Writer batch | Immediately available frames gathered for one vectored write | Different streams on the same peer/shard can share a write |

### 1.1 Example: 1,000 Kafka records, one append

A producer sends one compressed batch containing 1,000 contiguous records. Its `lastOffsetDelta` is 999. If the partition's next offset is 42,000, the stored entry spans `[42000, 43000)`. A successful retry of the same idempotent batch resolves to the original base, not another 1,000 offsets. The EN stores one entry, not 1,000 entries. A Fetch starting at 42,500 may need the whole containing batch. Returning a truncated compressed suffix would break the format.

Now consider two independently submitted batches, A and B. Coalescing their writes is legal. If A fits the current extent but B does not, the writer may end an **independent** group after A and start another in the successor. If a native caller submitted A and B as **one bounded request** with one result, the proposed contract does not let the EN publish A, attempt rollover, fail B and pretend the request was cleanly rejected.

### 1.2 Scope and non-goals

No change to Kafka record compression, producer fencing, replication factor, quorum, membership, the empirical jitter/backlog gate or the storage format. No new post-ACK replay queue, mandatory payload decompression, per-record RPCs, record-level transactions or atomic multi-partition Produce. This proposal does not forbid TCP segmentation, multipart object I/O, journal group commit or storage block layout choices. Those are physical operations, not permission to accept only part of a logical append.

## 2. Existing implementation and why it is difficult to maintain

### 2.1 Source map at the reference revision

| Layer | Current behavior | Change to consider |
| --- | --- | --- |
| [Kafka envelope](../../components/protocol-kafka/src/envelope.rs) and [request reader](../../components/protocol-kafka/src/codec.rs) | Produce versions 3–12 are advertised. The request reader enforces a separate whole-frame limit. | Keep request protection independent of partition validation. |
| [Produce handler](../../components/protocol-kafka/src/handlers/produce.rs) | Looks up the topic, validates `raw_records` with the topic limit and prepares partition execution. | Enforce one complete batch and version-specific rules before routing to storage. |
| [RecordBatch parser](../../components/broker-core/src/record_batch.rs) | `parse_and_validate_record_batches()` walks encoded boundaries, validates headers and CRC32C, and returns a vector of `ValidatedRecordBatch` slices. | Add a strict one-batch entry point for Produce without changing all generic parser users. |
| [Partition log manager](../../components/broker-core/src/storage.rs) | `append_record_batches()` builds a vector of `AppendEntryInput` values with raw bytes, timestamp, offset span and optional producer sequence. | Introduce a one-entry route with the same completion, cache, metrics and publish behavior. |
| [Cluster retries](../../components/client/src/cluster/append.rs) | `append_entries()` owns routing, attempts and the optional enqueue notification. | Share that lifecycle with the fast path; retain metadata on every attempt. |
| [Stream client](../../components/client/src/stream_client/data.rs) | Packs all entries into a `BytesMut`, including the one-entry case, then submits `AppendBatch`. | Send the one-entry request without an intermediate packed payload if the fast path qualifies. |
| [Client connection writer](../../components/client/src/stream_client/mod.rs) | Can combine compatible non-idempotent singles into a packed request. | Bound synthesized groups by the peer's supported storage envelope as well as existing caps. |
| [Direct](../../components/extent-node/src/store/append.rs) and [raw EN writes](../../components/extent-node/src/store/append/raw_batch.rs) | Validate role, sizes, sequence and admission; report extent exhaustion to the owner. | Preflight one-extent representability and prevent impossible retry loops. |
| Removed split fallback (`6d7f4c3`) | After a multi-entry retry still cannot fit, plans per-entry forwards, successor controls, journal work, offsets and one response. | Retire after all producers and callers satisfy the new contract. |
| [Follower drain](../../components/extent-node/src/store/append/drain.rs) and [grouped handler](../../components/extent-node/src/store/append/append_batch_inner.rs) | Coalesce runs and carry refusal through ordered suffixes. The follower path also dispatches the split helper. | Remove split dispatch, not ordered denial or independent response ownership. |

### 2.2 Why a multi-entry split is expensive to reason about

Today a split request costing three data frames can require initial init, two checksum/init pairs and three separate data charges. The planner simulates packing against current free space and minimum successor capacities, then reserves an upper bound on every target. It must account for the one-shot init flag, a previously duplicated prefix, individual 64-byte charge floors, estimate refunds and an outstanding request spanning multiple seal barriers. A small number of payload bytes may consume many slots.

A real regression fixed in `6d7f4c3` illustrates the problem. An old checksum occupied one of five channel slots. The split retry needed five more for init/data/checksum/init/data. It was denied, but a smaller queued follower could fit and advanced the local end from 1 to 2. Propagating `DownstreamDenied` fixed that path. Removing the cross-extent fallback takes away this specific branch, **not** the need to reject an ordered suffix when its head is denied elsewhere.

The split helper is 622 lines at the baseline. That is a measure of the code to review, not a forecast of net deletions or runtime savings. Ordinary one-entry traffic and steady 16-entry batches that always fit do not execute the fallback.

## 3. Apache Kafka alignment

### 3.1 Reference behavior and boundaries

Use an explicit Kafka reference version when testing. The following links pin the comparison to Apache Kafka 4.1. They do not imply that every upstream release accepts all versions advertised by Lake Stream.

| Limit or rule | Value / meaning | Design implication |
| --- | --- | --- |
| Producer [`max.request.size`](https://kafka.apache.org/41/configuration/producer-configs/#producerconfigs_max.request.size) | Default 1,048,576 bytes. Bounds a producer request and effectively the uncompressed record batch size. | Client policy, not a value negotiated with every server. Never rely on it to validate incoming data. |
| Broker [`message.max.bytes`](https://kafka.apache.org/41/configuration/broker-configs/#brokerconfigs_message.max.bytes) | Default 1,048,588 bytes. Record batch after compression when compression is enabled. | Check the encoded batch including its header. Do not compare against the entire Produce request. |
| Topic [`max.message.bytes`](https://kafka.apache.org/41/configuration/topic-configs/#topicconfigs_max.message.bytes) | Effective topic override of the broker default. | Resolve the specific topic's value; do not silently apply the smaller default to a legitimate override. |
| Broker [`socket.request.max.bytes`](https://kafka.apache.org/41/configuration/broker-configs/#brokerconfigs_socket.request.max.bytes) | Default 104,857,600 bytes (100 MiB). | Request protection and batch acceptance are different checks. A large multi-partition request need not become one EN RPC. |
| [`ProduceRequest.validateRecords()`](https://github.com/apache/kafka/blob/4.1/clients/src/main/java/org/apache/kafka/common/requests/ProduceRequest.java#L211-L231) | Requires one magic-v2 batch per partition and rejects Zstandard for Produce versions below 7. | Apply the rule to the partition's records field, not the whole request and not Fetch responses. |
| [Kafka error definitions](https://github.com/apache/kafka/blob/4.1/clients/src/main/java/org/apache/kafka/common/protocol/Errors.java) | Distinguish a message-size violation from a server segment-size violation. | Return protocol codes; the Java client exposes the corresponding exception classes. |

The two defaults differ by 12 bytes, but do not implement one by adding 12 to the other. Producers may batch differently or use different settings. Compressed and uncompressed sizes are different quantities. A conforming client may rebuild a smaller batch after a size error; that decision belongs to the producer. The server cannot silently change batch identity, sequence boundaries or compression to accommodate the request.

### 3.2 Proposed validation order

1. Bound the request frame before allocating or decoding it. Validate the request version, required request fields, topic/partition resolution, authorization if applicable and acknowledgement mode. Keep existing request-level failure handling distinct from per-partition errors.
2. Resolve the topic limit from the same metadata used to resolve the stream. The [catalog](../../components/broker-core/src/catalog.rs) persists a per-topic value. The [admin handler](../../components/protocol-kafka/src/handlers/admin.rs) reads `max.message.bytes`. Inspect create, auto-create, describe and update behavior rather than assuming a broker default change retroactively rewrites existing topics.
3. Require a nonempty records field for that partition. Read the fixed prefix only after checking enough bytes are available. Reject negative, under-minimum, truncated or arithmetically invalid lengths. Compute the encoded length with checked arithmetic; it is `12 + batchLength`, not just `batchLength` and not the request's total size.
4. Reject a well-framed single batch whose encoded size exceeds the topic limit. Equality is legal. Reject a second complete batch or trailing junk instead of accepting the first and silently ignoring the remainder. Pin precedence for inputs violating more than one rule in protocol tests.
5. Validate magic, CRC32C over the covered bytes, codec/version compatibility, unsupported attributes, offset deltas, record count, timestamps and producer fields. Preserve the current rejection of unsupported transactions and control batches. Do not replace structural checks with a size check alone.
6. Return a single validated slice plus metadata. Keep the validation boundary at the Kafka broker; the EN validates universal framing and policy, not Kafka headers. The normal path need not decompress records to establish the encoded batch size. This does not claim full equivalence to every deep validation performed by an upstream broker.
7. Preserve partition outcome isolation. A valid partition in the same request must not be assigned the offending partition's result. Preserve request-wide failures when the protocol requires them. No success response may be synthesized for `acks=0`; pin the expected connection behavior on invalid data against the reference client.

### 3.3 Error contract

At `6d7f4c3` the parser reports `RecordListTooLarge` for a topic-size violation. [Kafka translation](../../components/protocol-kafka/src/error_codes.rs) maps both that [broker error](../../components/broker-core/src/errors.rs) and `StorageError::PayloadTooLarge` to 18. Changing all three meanings to 10 would be incorrect. Retain enough context to identify which bound failed.

| Failure | Proposed handling | Retry and mutation implications |
| --- | --- | --- |
| Encoded Kafka batch exceeds resolved topic limit | Dedicated broker size error → `MESSAGE_TOO_LARGE` (10), Java `RecordTooLargeException` | Reject before enqueue. Do not repeatedly submit the same oversized bytes. |
| Valid aggregate exceeds a true storage segment-equivalent bound | Native `PayloadTooLarge`; use `RECORD_LIST_TOO_LARGE` (18), Java `RecordBatchTooLargeException`, only for that meaning at the Kafka boundary | Expected to be unreachable for a topic with valid capacity settings. Treat unexpected occurrences as configuration defects. |
| Bad CRC or corrupt encoding | Preserve `CORRUPT_MESSAGE` (2) where applicable | No partial append. Do not disguise corruption as a size failure. |
| Multiple complete batches in one partition, invalid magic or unsupported codec/version | Introduce distinct validation reasons. Compare `INVALID_RECORD` (87) and `UNSUPPORTED_COMPRESSION_TYPE` (76) against the selected Kafka versions. | Do not map all invalid input to 10, or accidentally alter unrelated invalid-record cases. |
| Request exceeds socket framing limit | Reject at the request reader according to protocol behavior | Not necessarily possible to return a well-formed partition response. |
| Valid unit fits policy but current downstream capacity is unavailable | Existing `ResourceExhausted` → `REQUEST_TIMED_OUT` (7) | Retry according to the existing client policy. A clean refusal has not assigned new offsets. |
| Fenced epoch, dead writer or genuine route change | Preserve fencing and existing `SealRequired`/route refresh behavior | Never turn fencing into congestion or request a seal to solve a permanent oversize. |
| Failure after mutation or lost ACK | Existing journal, quorum, expiry and ambiguous-result recovery | Do not claim a clean refusal. Resolve by original producer identity and sequence where supported. |

## 4. Capacity model: prove an accepted unit is representable

### 4.1 Do not conflate physical limits

| Quantity | Baseline value | What counts |
| --- | ---: | --- |
| [Broker default batch limit](../../components/broker-core/src/config.rs) | 1,048,588 B | Whole encoded Kafka batch, not the Lake Stream header |
| Broker incoming request limit | 100 MiB | Kafka request frame, independent of one partition's record batch |
| [Universal entry header](../../components/extent-node/src/extent.rs) | 16 B | Payload length, timestamp and logical offset span; big-endian 4 + 8 + 4 bytes |
| [Default minimum / maximum extent capacity](../../components/common/src/config.rs) | 8 MiB / 256 MiB | Framed entries stored in one extent. Stream-specific or benchmark settings can differ. |
| [RPC body ceiling](../../components/rpc/src/frame/mod.rs) | 64 MiB | Entire encoded internal frame body, not a 64 MiB allowance for application payload |
| [Downstream hard limits](../../components/extent-node/src/downstream.rs) | 4,096 slots / normally 32 MiB per shard | Each forward weighs at least 64 B. Existing idle oversize exception is distinct from a wire limit. |
| [Soft pressure](../../components/extent-node/src/downstream/admission.rs) | 8 MiB or 1,024 frames high for 10 ms | Occupancy policy, **not** an admissible message-size limit |
| [Read response target](../../components/extent-node/src/store/read.rs) | 32 MiB bulk payload | Preserve first-entry progress while enforcing actual wire representability. |
| [Journal format maximum](../../components/journal/src/format.rs) | 64 MiB | Format ceiling for a journal batch. Runtime limits, per-record metadata, alignment and ring constraints still matter. |

MiB means 1,048,576 bytes. For `n` entries with opaque payload lengths `p[i]`, plan in explicit units:

```text
encoded Kafka batch size B        = 12 + batchLength
one stored entry                   = 16 + B
packed native append size F        = sum(16 + p[i])
logical span S                     = sum(offset_span[i])
new storage work after dedup       = sum(16 + p[i]) for the new suffix
single Forward charge              = max(64, payload bytes in that frame)
ForwardBatch charge                = max(64, packed payload bytes in that frame)
additional init / checksum charge  = 64 each for metadata-only frames
```

A one-entry `Append` RPC carries the entry metadata in its variable header; it does not need a redundant 16-byte prefix in its payload. The local arena still stores the prefix. An encoded `AppendBatch` already contains the prefix per entry. Do not add it twice, omit it from the successor floor or infer wire length from charged bytes.

### 4.2 Worked examples

| Case | Calculation | Required result |
| --- | --- | --- |
| Topic default at equality | `1,048,588 + 16 = 1,048,604` B | Fits the default minimum extent. No split. |
| Topic default plus one byte | `1,048,589` encoded bytes | Kafka error 10 even when the arena has abundant free space. |
| Eight maximum-size entries on different requests | `8 × 1,048,604 = 8,388,832` B | Exceeds 8 MiB by 224 B. Never assume eight fit just because each is near 1 MiB. End a synthesized group earlier or prove a larger successor fits. |
| Two valid 64-byte native payloads on a 128-byte maximum extent | `2 × (16 + 64) = 160` B | Each independent entry fits. One explicit request does not. Reject the explicit request, not the independent submissions. |
| Eight bytes left; one valid 200-byte payload | `216` framed bytes | Normal whole-unit rollover. Do not append a prefix or reject based solely on current free space. |
| Byte budget healthy but only one channel slot left | Fresh successor needs init and data | Reject temporarily until two slots are available. Preserve the init marker. |

### 4.3 Configuration and preflight checks

For every eligible placement, prove all of the following. The proposal does not introduce a new numeric limit simply because the current arena minimum, shard threshold and grouping cap share an 8 MiB value.

- The effective topic maximum plus one universal header fits the stream's **maximum** extent capacity. If it exceeds the configured minimum, successor sizing must honor the actual request floor. A strict minimum-capacity policy is simpler but disallows otherwise usable large batches; choose it only as an explicit product constraint.
- The entire internal append, its replication representation, the largest legal single-entry read response and any cold-storage response can be encoded under their real limits. Use the actual encoded metadata length or a proven upper bound, including producer-sequence vectors. Do not just subtract a guessed constant from 64 MiB.
- JournalS3 must have a legal representation for one accepted entry. Validate configured record/batch capacity including alignment. A temporarily full ring is pressure, not proof that the entry can never fit.
- The maximum permitted allocation must be possible under node policy and on every required receiver, including the actual successor parameters sent in init. A known permanent configuration conflict must fail during provisioning or validation, not cause infinite `ResourceExhausted` retries.
- Validate on topic creation, auto-creation, configuration updates and placement changes; audit existing topics before enforcement. Report the offending topic, resolved value, framed requirement and limiting subsystem. Do not silently reduce a user's override. Do not stop serving old valid data after a limit is lowered.
- Guard all size additions, multiplications, header counts, offset span sums, integer conversions and offsets against overflow. Bound count by remaining bytes before allocating sequence or entry vectors. Validate counts and lengths before computing a data slice or acquiring a large journal reservation.

## 5. Native append contract: deliberate breaking change

**Decision:** `append_batch()` and `append_entries()` submit one bounded unit, not an instruction to distribute entries over an arbitrary number of extents. The new data must fit one legal fresh extent. A request too large for that contract fails before any of its new entries are accepted. Update callers and tests in place. This project is in development: **no compatibility switch, legacy decoder, API shim, mixed-version negotiation or second execution path for old callers**.

This is a restriction on one append, not a ban on native multi-entry appends. They remain useful for efficient transfer and one-result submissions. A caller needing to write more can submit several explicit requests at complete entry boundaries and handle each outcome. The library must not silently do this and return one synthetic success: after a timeout the caller could not tell which subset committed, and another producer might have interleaved offsets.

### 5.1 Normative rules

1. Validate the complete submitted unit: positive entry count and spans, precise framing with no trailing bytes, compatible sequence count, checked totals, legal encoded RPCs and storage representability. Apply the same checks regardless of the stream's current occupancy. Define the ceiling in framed bytes, not a count of messages or the remaining active tail.
2. Fail an intrinsically oversized request with `PayloadTooLarge` before it can trigger rollover, submit journal data, consume sequence numbers, advance timestamp floors, consume an init marker, or send data. The EN is authoritative even if a client has already checked. Return an actionable size and bound where known.
3. For a request within bounds, retain sequence validation and duplicate handling. An entirely known duplicate returns the original result subject to existing durability and quorum checks. For an eligible duplicate prefix, the already stored portion is not rewritten. Only its new suffix needs fresh arena space and replication charges.
4. All new entries from the request occupy one extent. The returned base and span describe the original request; a recognized prefix may already reside elsewhere. Specify the extent ID as the extent containing the final accepted entry, preserving the existing duplicate response convention. Do not promise rollback after an ambiguous socket or journal failure.
5. Let application code choose its submission boundaries. An explicit application request is one unit. Synthesized groups of independently submitted writes follow section 8. Keep only one supported native contract throughout the repository.

### 5.2 Simplify the API, not just the implementation

Prefer one metadata-aware single-entry primitive and one bounded multi-entry primitive, sharing route lookup, validation, pending requests and response translation. Move or remove wrappers that merely construct a one-element vector. Keep convenience methods only where they provide meaningful defaults without obscuring producer identity or durability. Replace obsolete signatures and update benchmarks, examples and tests in the same change. Do not add internal Kafka-specific fields where universal `EntrySequence`, timestamp and span already suffice.

### 5.3 Alternatives deliberately rejected

| Alternative | Reason |
| --- | --- |
| Keep the old split helper behind a flag | Retains the second write state machine, duplicate logic and multi-extent ticket plan that motivated removal. |
| Transparently split native requests in the client | Changes failure, retry and ordering semantics without giving the caller separate results. |
| Reject all requests larger than the minimum extent | Unnecessarily excludes legal larger entries when the successor can grow within budget. Distinguish explicit requests from conservative transport groups. |
| Allocate the maximum extent for every stream | Defeats adaptive memory control and increases the cost of idle streams. |
| Remove all batching | Sacrifices group commit and network efficiency without improving the integrity of a single entry. |
| Add a new chunking protocol immediately | There is no requirement for server-managed bulk transactions. Independent bounded submissions suffice. |

## 6. Whole-unit admission and rollover

### 6.1 Proposed owner algorithm

```text
validated partition or native request
    → verify owner, epoch, request structure and producer sequence
    → resolve duplicate-only result or compute the new suffix
    → prove the unit can fit a legal fresh extent and all downstream formats
    → if current space is insufficient:
          reserve necessary seal controls → seal old → prepare successor
          refresh active view, recheck fencing and available capacity
    → reserve journal resources and complete data fan-out before mutation
    → append entire new unit to exactly one extent
    → existing journal submission, producer state, pending ACK and forwarding
    → complete under the existing quorum and durability rules
```

This is a dependency order, not a request to move all existing checks. In particular, the existing implementation can reserve a forward before discovering `ExtentFull`. During migration, refund that attempt fully before rollover. If adding a space precheck later, perform it under exclusive writer ownership with the same size calculation as the actual write. Do not rely on an unsynchronized free-space gauge or maintain a second incompatible packing algorithm.

### 6.2 Successor capacity is the prerequisite

[Stream sizing](../../components/extent-node/src/stream/inner.rs) currently sets `rollover_floor` for direct and one-entry requests but resets it to zero for multiple entries because they can split. Removing only the split function can therefore reject a valid aggregate that fits the maximum but not the freshly selected tier. The new floor must express the **required framed size of all new work**, not merely the largest constituent.

1. Calculate the required framed byte count after validation. For direct `Append`, add the universal header. For already packed `AppendBatch`, use the effective framed suffix length. Reject a permanent excess before narrowing to `u32`; clamping to the maximum is not proof of fit.
2. Carry the floor through capacity selection, proactive spare reuse, pre-reserved successors, adaptive growth, memory pressure and deferred successor resumption. A spare too small for the request is not a valid destination. Do not silently double memory consumption by pinning it while waiting for a replacement.
3. Preserve the node-wide arena budget, including the active and retired arenas. Under pressure the desired tier may shrink but the required minimum cannot. If a legal allocation is unavailable, invoke existing backpressure/recovery rather than splitting or knowingly creating another undersized successor.
4. Honor the floor on all paths to installation, not only `memory_target()`. In particular inspect pre-reserved paths bypassing the ordinary target calculation and previously deferred successors created for a different request. Recheck actual capacity after resumption.
5. Release the floor when satisfied, abandoned or superseded according to writer ownership. Keep only the state required to complete a deferred rollover. A canceled large request must not permanently raise every future extent. Reset obsolete requirements on epoch or stream change.
6. Retry the same unit on the suitable fresh destination. A repeated `ExtentFull` on an empty supposedly suitable arena is a sizing defect. Stop the loop, surface diagnostic context and preserve the request outcome; never chain empty seals or reintroduce a hidden split.

### 6.3 Observable states on failure

| Point of failure | What may have changed | Required response behavior |
| --- | --- | --- |
| Malformed or statically impossible request | No new append, no size-driven seal | Permanent validation error. No new sequence, timestamp floor, offset, data charge or init consumption. |
| Old control reservation denied | Old extent not sealed by this attempt | Return the classified pressure/closed-writer error. No emitted suffix. |
| Old extent sealed but successor unavailable | Old checksum or journal seal can already exist | Preserve `SealedOnly` semantics and deferred recovery. A rejected new append does not undo the old seal. |
| Successor installed but data reservation fails | Successor can exist without new data | Leave init pending, refund earlier target reservations and return an ordered denial. |
| Accepted locally, transport or durability uncertain | Data or controls may exist on some replicas | Preserve ambiguity. Use watermarks, journal state, fencing and producer deduplication. Never replay blindly as a fresh append. |

Do not keep a retired extent alive through a read snapshot across arena recycling. [Rollover](../../components/extent-node/src/store/append/rollover.rs) deliberately retains necessary sender handles without pinning the old view. Epoch, primary role, mutable extent state and tick eligibility checks must continue to precede control admission.

## 7. Replication and flow control after removal

### 7.1 Reservation shapes

| Operation | Slots per target | Charges per target | Scope |
| --- | ---: | --- | --- |
| Data on initialized extent | 1 | Data weight | One `Forward` or `ForwardBatch` |
| First data on a successor needing init | 2 | Init plus data weight | Reserve both before consuming the init marker |
| Ordinary rollover | 1, or 2 if init is still required | Checksum, optionally preceded by init | Separate control reservation before seal mutation |
| Duplicate only | 0 new data slots | No new data charge | Observe original commit eligibility |
| RF=1 without forwarding targets | 0 | None | Local journal requirements may still apply |

The numbers are per **operation**, not an assertion that a rollover, successor init and data together can always use two slots. The existing `Fanout` abstraction is still needed. A retry must not assume the previous operation's control permit exists or that the first peer has the same residual capacity as the second.

1. Keep `try_reserve_many()` on every current target and refund partially acquired tickets. A sampled check followed by an independent send reopens the replication-gap bug. Preserve the owned target set through publication and the refreshed extent view for actual init parameters.
2. Keep byte charges through `writev` and release frame counts once per writer drain before socket await. `WriteBatchGuard` protects early collection exits and cancellation. Removing split planning is not permission to drop charge ownership or change pressure observation timing.
3. Keep `t = 10 ms` and `k = 8 MiB or 1,024 frames` per shard. Recovery still requires `<= 4 MiB` **and** `<= 512 frames`. Hard misses remain immediate. Controls may bypass soft pressure but never physical capacity. Preserve the existing idle oversize exception for legitimate indivisible work; do not turn aggregation into an unbounded exception.
4. Retain `AppendOutcome::DownstreamDenied` and `DrainRunOutcome` propagation, including post-rollover retries. Later jobs in the same ordered turn must not overtake a denied head, even if they would fit. Preserve request IDs, response channels and one completion per accepted responsibility.
5. Quorum, journal and [ACK queue](../../components/extent-node/src/ack_queue.rs) behavior remain separate. RF=2 has one required secondary, but pipelined writes can enqueue before earlier watermarks arrive. RF=3 can complete on one fast peer while the other lags. Neither case justifies bypassing hard admission. Removing the RF=2 soft gate is a separate shared-shard experiment, not part of this proposal.

### 7.2 What should disappear

After the native contract is enforced, remove split-specific per-entry charge estimates, simulated successor packing, the split-only `can_fit_split()` predicate, storage of checksum tickets across several rollovers and the fallback's duplicated parser, sequence planner and completion bookkeeping. Inspect each caller before removing a helper. `seal_with_permits()` may remain a useful local abstraction for autonomous seals. Do not delete checksums, terminal fencing, physical hard limits or grouped reservations merely because one consumer goes away.

A test-only upper bound can assert no more than two slots for the defined ordinary data/control reservation shapes. Keep this separate from the number of peers, the total number of operations in a turn and the number of frames drained into one socket write.

## 8. Preserve batching without changing caller semantics

Three existing efficiencies must remain independent:

| Location | Baseline behavior | New rule |
| --- | --- | --- |
| Stream client writer | Eligible same-stream, same-epoch non-idempotent singles can coalesce, currently up to 64 records and 256 KiB. | Only synthesize a packed request that fits its advertised safe envelope. Preserve original waiter mapping and completion order. |
| EN writer run | Bound eligible jobs by epoch, wire estimate and job count. The follower run currently caps at 1,024 jobs and 8 MiB of estimated wire size. | End groups at legal entry boundaries. Do not use the wire estimate as the charged payload or the exact arena size. |
| Socket writer | A peer/shard writer drains up to 256 immediately available frames. | Keep independent frame boundaries and the existing byte guard. No intentional waiting to form a batch. |

### 8.1 Synthesized groups are not explicit requests

Once several singles have been encoded as one `AppendBatch`, the EN may not know whether the caller originally requested an atomic unit or the writer coalesced independent operations. Do not rely on an EN heuristic such as `entry_count > 1` or an empty sequence vector to recover that provenance. The component that creates the aggregate must know the bound before sending it.

- Use a proven per-stream or cluster-wide safe bound from the route/configuration contract. A 256 KiB client cap is not proof of fit for custom 16 KiB extents. If the client cannot obtain a trustworthy bound, leave those singles uncoalesced and preserve socket batching instead of adding a discovery protocol solely for this optimization.
- Guard addition of the next entry, including its 16-byte header, span and request overhead. A single legal entry larger than the grouping target travels alone; a performance grouping target is not a maximum message size.
- Preserve per-request timestamps, offset spans, completion channels and cancellation. Keep the current exclusion of producer-sequenced requests from client-side synthetic grouping unless a separate proof establishes equivalent identity and retry behavior.
- Do not silently decompose an explicit multi-entry RPC into independent writes on ambiguous errors. Only a known synthetic group with an authoritative pre-mutation rejection can be safely reconsidered for regrouping. Prefer correct construction over a second retry protocol.
- In the EN, grouping independent jobs is an optimization. If the next entry will not fit, publish the legal prefix as the corresponding independent operations, then roll over for the remaining jobs. If reservation for an ordered group fails, refuse the unaccepted suffix according to existing ordering rules. Never skip a denied operation and accept its follower because it happens to be smaller.

## 9. Single-RecordBatch fast path

### 9.1 Separate the optimization from the contract change

First enforce Kafka cardinality and native sizing using the existing packed route. Only then compare a direct `Append` route with the same payload, `offset_span`, `timestamp_ms`, producer metadata, broker response and retry rules. Keeping these patches separate makes it possible to attribute speedups and to roll back the optimization without restoring splitting.

The packed path currently constructs an entry vector, computes sizes and spans, allocates `BytesMut`, writes the 16-byte header, extends it with each raw payload and submits `AppendBatch`. A one-entry direct path can share the original immutable payload into `VariableHeader::Append`. The arena still stores the universal header, and network encoding, checksums and storage copies still exist. Call this **removing intermediate packing**, not end-to-end zero-copy.

### 9.2 A direct call to the existing convenience method is insufficient

At the baseline `StreamClient::append_entry()` hardcodes `EntrySequence::NONE` and uses `send_frame()`. It does not expose the `on_enqueued` signal used by the Kafka Produce path. A naive substitution could discard idempotence or serialize pipelined Produce behind quorum. Reuse or extract a lower-level metadata-aware single-entry sender instead.

| Input or event | Mandatory behavior in the direct route |
| --- | --- |
| `payload` | Retain the exact encoded Kafka bytes as an immutable slice. No inner decode or per-record conversion. Audit how long a small slice pins a large multi-partition request buffer. |
| `stream_id`, route and `epoch` | Resolve using current cluster retry policy and refresh on the same classes of failure. Never confuse the stream epoch with the producer epoch. |
| `offset_span` | Preserve checked `lastOffsetDelta + 1` as a positive span. Never substitute 1 simply because `entry_count = 1`. |
| `timestamp_ms` | Preserve the selected CreateTime input or existing primary LogAppendTime rule. No double stamping on retry or duplicate. |
| `EntrySequence` | Forward producer ID, producer epoch and base sequence when present. Preserve the disabled sentinel otherwise. |
| Request ID and pending map | Allocate and register once for each attempt. Preserve timeout, cancellation, error checking and response correlation. |
| `on_enqueued` | Signal exactly once after the writer accepts the request, not on frame construction or final ACK. On early failure release the waiting gate consistently with the current path. |
| `AppendAck` | Convert its entry base offset, span, timestamp, extent, epoch and trim fields to the expected broker result with `entry_count = 1`. Validate the actual ACK convention on wire fixtures. |
| Post-commit actions | Preserve cache updates, Fetch notifications, broker metrics, Produce response assembly and any MQTT exchange hooks. Never invoke them merely because a request was enqueued. |

### 9.3 Ordered pipelining and retries

Suppose partition P receives idempotent batches A and B on one broker connection. A has base sequence 20 and span 10, B starts at 30. A must enter the writer before B. Releasing the enqueue signal before A actually enters the writer allows B to arrive first. Waiting for A to reach quorum before releasing the signal serializes the pipeline unnecessarily. Preserve the existing division between enqueue and completion even if the method signatures change.

A loss of A's response after successful replication is not permission to invent a different sequence. The retry resubmits A's identity. If a duplicate is recognized, return its original base and span. If A was refused before mutation, retry at the original base sequence. A later batch must not be admitted by an ordered retry loop merely because its bytes fit the residual queue. Keep genuine sequence and epoch errors visible; do not collapse Kafka errors 45, 47 or 59 into timeouts.

The current `ClusterClient::append_entries()` takes the single-use gate on its call into the EN client. Review the failure path where that attempt fails before enqueue: a dropped signal must neither strand the next waiter nor claim a successful enqueue. Test failure and cancellation both before and after notification. Preserve exactly one request result and do not add a second metadata refresh loop at the broker.

### 9.4 Avoid moving the copy somewhere else

The current connection writer can repack independent non-idempotent `Append` calls. A faster API path does not prove fewer actual copies. Instrument both the initial packing point and any later coalescing point. Compare bytes copied per delivered logical entry with and without writer coalescing. Permit a group to be packed once when doing so reduces syscall or scheduling cost, but do not allocate a one-entry buffer on the way to a second aggregation buffer. Track how long a shared `Bytes` slice keeps the original Produce allocation alive under slow replication.

## 10. Durability, replication, Fetch and recovery

### 10.1 JournalS3

The data unit for the extent and the unit of journal I/O are different. Removing the EN's cross-extent split does not automatically remove journal record chunking. Inspect [journal admission and size estimation](../../components/extent-node/src/store/mod.rs) separately. Keep required chunking of legal journal writes at supported entry boundaries, or impose a tighter documented representation bound before accepting the request. A batch that fits an arena but can never be journaled is not a valid success case.

- Retain the ordering between journal reservation, ACK queue initialization, local data commit, submission, sequence state and pending ACK registration. A fast journal callback must not be lost because the ACK queue did not exist yet.
- Exercise both RF=1 and RF=3. RF=1 with a local journal does not become immediately durable just because it has no peers. Do not publish a successful ACK until the journal and the applicable quorum conditions hold.
- Test consumer visibility, watermark propagation, checksum records and replay across a whole-unit rollover. Recover complete, ordered entries with the correct timestamp, producer sequence and offset span. No separately committed prefix may be reported as a clean rejection of a newly submitted unit.
- If the existing journal representation cannot guarantee the proposed failure semantics for several records, constrain the supported request size or redesign that representation explicitly. Do not relabel a post-mutation failure as a preflight error.

### 10.2 Replication, sealing and failover

The secondary receives complete data events and the same byte positions and logical offsets the primary assigned. An init must carry actual extent parameters, including a larger-than-normal successor if required. A slow peer does not authorize changing fan-out membership. A seal checksum covers exactly the old extent. A failed terminal control send is observable and does not make a stale epoch writable again.

At handoff, reconcile the exclusive resolved end with the surviving producer snapshot. Test a lost ACK, a duplicate prefix ending exactly at the old tail, an invalid prefix that ends elsewhere and an epoch transition between rejection and retry. Compare both metadata backends. Removing one complicated fallback does not fix unrelated route, fencing or producer-state faults.

### 10.3 Fetch and physical storage

The invariant concerns the encoded records, not identical bytes for every header field. `patch_record_batch_for_fetch()` updates the returned base offset and leader epoch. With CreateTime those fields lie outside the covered CRC region. With LogAppendTime the timestamp policy changes covered fields and requires a new CRC32C. Do not decompress and recompress the records. Verify the compressed record region is unchanged and the returned header and CRC are correct.

Keep the normal high-watermark clamp on active or locally sealed but not yet quorum-sealed extents. A bounded read must not leak an uncommitted suffix to satisfy a size or progress rule. A Fetch offset inside a batch must locate a complete containing entry. When a legal first entry exceeds a soft response budget, retain the supported first-entry progress behavior without exceeding a hard wire ceiling. Verify a subsequent Fetch advances to the next correct logical offset rather than rereading the same batch.

For S3, a record larger than the target block can use a dedicated block. That is not the removed EN split fallback. Validate sparse-index lookup, cold reads crossing extent boundaries, terminal checksums and the flush/read round trip with compressed and uncompressed input. No new on-disk format is required by the selected design; reusing the existing universal framing is simpler than creating a second representation. Lowering a topic's write limit must not make data retained by the current system unreadable.

### 10.4 Other callers

The [MQTT publish router](../../components/broker-core/src/publish.rs) creates canonical Kafka-format batches and also uses the shared storage layer. Inspect direct publish, retained/Will paths, exchanges and internal streams. Some generic parser calls use `usize::MAX` rather than a topic-specific bound. This must not bypass native size enforcement. Do not impose Kafka Produce-specific cardinality rules on unrelated parsing of stored data. Keep the EN format-agnostic and make the broker responsible for protocol validation.

## 11. Implementation sequence and deletion checklist

Use small reviewable patches with one final contract. The sequence below is for attribution and testing, not a requirement to support a cluster running incompatible versions. Update internal signatures and call sites together, without a feature flag or a prolonged transition period.

| Priority | Work | Exit evidence |
| --- | --- | --- |
| P0-A | Define a strict Kafka Produce partition validator, typed size errors and correct protocol mapping. | Exactly one complete batch; topic equality accepted; one byte over returns 10; no EN enqueue on validation failure. |
| P0-B | Define the bounded native request and one authoritative checked sizing calculation; enforce topic/extent/format compatibility. | Invalid requests fail without offset, seal or producer-state changes; users can identify the limiting bound. |
| P0-C | Bound synthesized aggregates, update native callers and guarantee the successor floor for the entire legal new suffix. | Custom tiny extents, pressure, spare reuse and deferred succession tested. No false rejection due to client-side grouping. |
| P0-D | Remove the multi-extent fallback and associated split-only branches and tests. | Both owner and drain paths use the same bounded behavior. No reachable fallback or dead compatibility code. |
| P1-A | Route single validated batches via an identity-preserving `Append`. | Enqueue ordering, duplicate results, ACK visibility, timestamp and Fetch results equivalent to the defined contract. |
| P1-B | Consolidate readers of size information, reduce packing and simplify reservation helpers where justified. | Measured reductions in copies or CPU without loss of coalescing, durability or progress. |
| Qualification | Compare each change in local, loopback and distributed tests. | Section 14 gates, including adverse cases and explicit scope of evidence. |

### 11.1 Specific deletion and refactor targets

- Remove `mod split_batch`, `append_split_raw_batch()` and `store/append/split_batch.rs`. Remove both dispatch sites in `store/append.rs` and `store/append/drain.rs`. Delete the fallback-specific extra seal collector only when it has no other owner.
- Remove `DownstreamSender::can_fit_split()` and any split-only planning branches. Keep hard capacity checks for representable traffic. Preserve independent controls, final fencing and the ordinary per-target refund protocol.
- Review `StreamWriterState::require_append()` and its callers. Replace the multi-entry floor reset with the validated framed requirement. Do not duplicate effective-length calculation in direct, raw, drain and rollover code.
- Consolidate duplicate single/packed logic where it removes real drift. Do not add a generic trait solely to share a small match statement. Keep a visibly separate distinction between a permanent size error, `ExtentFull` and `DownstreamDenied`.
- Review README examples, public method comments, protocol schemas, internal call sites, benchmarks, fixtures and plan references. Remove promises that one explicit batch may span successors. Historical incident reports can remain historical; mark superseded behavior rather than erasing the evidence.
- Eliminate test-only legacy extraction or split helpers. Test the production paths and the invariants they implement. Do not recreate the deleted code in an adapter simply to keep old tests green.

### 11.2 Suggested ownership of invariants

| Layer | Owns | Must not own |
| --- | --- | --- |
| Kafka adapter | Topic limits, request cardinality, Kafka validation, error translation | EN arena sizing implementation or journal encoding |
| Broker storage | Entry metadata, ordered enqueue, logical offset result and Fetch notifications | Client-side reconstruction of producer sequences after an ambiguous result |
| Native client | Cheap preflight, checked packing and safe formation of independent transport groups | Hidden multi-RPC decomposition of one explicit operation |
| EN writer | Authoritative framed size, role, sequence state, capacity, whole-unit rollover and publish ordering | Kafka-specific format parsing |
| Downstream | Slot and byte ownership, pressure state, ordered publication, receiver progress | Deciding which acknowledged prefix survives an epoch change |
| Journal / ACK / recovery | Durable progress, quorum, visibility and fencing | Overriding a clean pre-append refusal or inferring success from queue capacity |

## 12. Test plan

### 12.1 Existing regression anchors

These names refer to the baseline. Some tests intentionally specify behavior that will disappear. Replace their assertions with stronger checks of the new contract; do not carry compatibility branches to satisfy obsolete expectations.

| Existing test | Action |
| --- | --- |
| `rejects_corrupt_crc_and_oversized_batch` | Separate malformed bytes from a valid over-limit batch. Assert size error 10 at the protocol boundary. |
| `validate_and_patch_create_time_all_codecs` | Retain codec coverage and verify the encoded record region survives the direct path. |
| `patch_log_append_time_updates_timestamp_and_crc` | Check patched CRC against the expected timestamp policy. |
| `validates_idempotent_producer_headers_and_rejects_malformed` | Exercise the strict one-batch parser, invalid producer fields and sequence wrapping. |
| `append_batch_rejects_oversized_entry_without_partial_commit_or_rollover` | Extend to a too-large aggregate made of individually valid entries. |
| `journal_s3_append_batch_inner_and_split_batch_journal_and_gate_acks` | Replace split success with one job that fits a legal larger successor, one preflight rejection and a separate journal durability test. |
| `split_downstream_denial_stops_later_follower_jobs` | Replace obsolete split-slot arithmetic with a denial on a legal whole request followed by a smaller job. Keep ordered refusal checks. |
| `post_rollover_batch_and_drain_denial_do_not_let_suffix_overtake_head` | Keep both retry-loop and multi-job follower coverage. |
| `rf3_downstream_denial_preserves_offsets_sequences_and_init` | Keep pre-mutation denial and retry identity. |
| `sealed_epoch_does_not_return_downstream_busy_or_increment_denials` | Preserve fencing precedence and correct counters. |
| `drain_follower_jobs_caps_coalesced_forward_batch_wire_size` | Exercise byte caps independently from actual framed storage size. |
| `drain_follower_jobs_caps_coalesced_run_job_count` | Retain job caps and per-request completion accounting. |
| `idempotent_append_batch_dedup_prefix_strip_atomic_reject_and_seal_handoff` | Verify a duplicate prefix does not consume new space or change response base. |
| `idempotent_rf2_duplicate_ack_gates_on_quorum_watermark` | A duplicate cannot bypass RF=2 watermark progress. |
| `handle_read_clamps_unquorumed_autonomously_sealed_primary_extent` | No local, uncommitted data exposed across rollover. |
| `oversized_single_record_forms_dedicated_block` | Do not confuse valid S3 block layout with the deleted EN split fallback. |

### 12.2 New cases: input, storage and responses

| Scenario | Expected result |
| --- | --- |
| Encoded size `limit − 1`, `limit`, `limit + 1`; broker default and topic override | The first two pass the size gate. The last returns 10 and produces no data. Use valid headers and CRCs so the test isolates only length. |
| Large uncompressed content that compresses below the topic cap | If the producing client allows it, the encoded-size gate accepts it. Do not compare decompressed bytes with the broker cap. |
| Multiple valid topic partitions, one invalid partition | Preserve independent outcomes and offsets when the failure is partition-scoped. A request-level error is a separate test. |
| Empty records, two concatenated complete batches, truncated tail, length overflow, corrupt CRC, unknown compression, transaction/control flags | Assert the selected protocol error and no accidental prefix acceptance. Use a raw protocol fixture if a standard producer will not emit the invalid case. |
| Zstandard around Produce versions 6 and 7 | Verify version-specific behavior, plus ordinary v2 batches across the supported version range. |
| Total span overflow, zero span, excessive entry count, missing sequence metadata, trailing native bytes | Reject before slicing out of bounds or making an excessive allocation. |
| Fresh extent fits exactly, one byte short in active tail, one byte over stream maximum | Fit, valid rollover, permanent failure respectively. Inspect offsets and seal counts. |
| Aggregate exceeds minimum but fits maximum; standby smaller than the floor | Create a sufficient successor or return legitimate temporary pressure. No split and no repeated empty seals. |
| Aggregate larger than maximum but every constituent fits | Reject the entire explicit submission before data mutation; the equivalent independent requests can proceed in separate groups. |
| Journal commit delayed or submit fails; writer canceled before and during a socket write | No false ACK. Verify real completion gates and final accounting after drain. |
| RF=3 second target denied while first has capacity | No data on either target for that unit, no offset advance, init preserved and tickets refunded. |
| Missing cached sender on RF=2 | No conversion to standalone success or visibility. Check reads and query offsets before and after a real watermark. |
| Duplicate-only request, accepted prefix plus new suffix, lost response and retry, producer epoch bump, stale request | Restore original result where valid; preserve deduplication and protocol fencing otherwise. |
| Tiny coalescing budget and canceled waiter | Independent legal singles remain legal. No result goes to a different waiter. Confirm enqueue gate and pending map are released exactly once. |
| Read begins in the middle of a compressed batch; budget smaller than first batch | Return a complete legal containing batch when visible; next offset advances. No truncated records, uncommitted tail or infinite Fetch loop. |

Use a differential oracle for valid inputs: compare decoded entry metadata, sequences, successful logical offset intervals, fetched record bytes, epoch changes, journal recovery and final client outcomes between the packed and direct builds. Different grouping and extent IDs need not be identical unless part of the asserted contract. Malformed and explicitly unsupported inputs have new expected results and are not equivalence checks.

### 12.3 Local validation commands

Use the normal Rust and FlatBuffers build environment from the repository root. These are commands for the future implementation, not a statement that the new behavior already passes tests.

```bash
cargo test --locked --lib -p broker-core -- record_batch
cargo test --locked --lib -p protocol-kafka -- produce error_codes
cargo test --locked --lib -p extent-node -- downstream coalesced rollover oversized idempotent journal_s3
cargo test --locked --lib -p common -p rpc -p client -p extent-node -p stream-manager -p broker-core -p protocol-kafka -p journal
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
git diff --check
git grep -nE 'append_split_raw_batch|can_fit_split|mod split_batch' -- components
```

Confirm nonzero test counts for each filtered command. After deletion the last search should return no matches in active code. Run actual Kafka clients and [Kafka integration scenarios](kafka-testing.md) as well; unit tests alone cannot prove interoperability, network timing or ordered retries.

## 13. Performance evaluation

### 13.1 Hypotheses and counterexamples

| Hypothesis | Why it may help | What could make it worse |
| --- | --- | --- |
| No cross-extent split | Removes per-entry planning and repeated control reservations from that fallback; fewer partially completed states. | Oversized native requests now fail. Faster rejection is not higher useful throughput. |
| Direct single-batch `Append` | Eliminates the intermediate 16-byte-framed payload allocation and copy in the one-entry case. | May change downstream grouping, writer contention, cache locality or buffer retention. |
| Whole-unit rollover | Predictable upper bound on data and init reservations. | More unused tail space, larger successors, extra spare churn and higher peak arena commitment. |
| Smaller explicit aggregates | Fewer slots and shorter lifetime of partial reservations. | More RPCs and ACK objects if applications divide their work too finely. |
| Simpler control flow | Easier to review denial, fencing and ownership. | Binary layout can change neighboring read performance even if the read algorithm does not. |

At 200,000 logical records/s of 1 KiB each, the payload rate is 204.8 MB/s before compression. An avoidable full-payload copy of uncompressed data at that rate moves 204.8 MB/s of payload through the copy operation. That is not measured DRAM traffic or a 204.8 MB/s network saving. Record compression, the actual Kafka batch distribution and client-side coalescing change this estimate. Measure actual copied bytes and allocations rather than assuming every record leads to a separate request.

For tail waste, a 1,048,604-byte framed entry repeated in a fixed 8 MiB extent permits seven entries and leaves 1,048,380 bytes unused, about 12.5%. Real tail waste depends on the distribution of **whole request sizes**, not only on the largest individual entry. If the workload often uses nearly extent-sized aggregates, packing efficiency and rollover rate can dominate any CPU saving. Track these quantities per partition and across storage classes.

### 13.2 Matched controls

Use separate source revisions, not retained runtime switches. Use an intermediate benchmark build with the bounded contract and packed one-entry transport between the baseline and the direct route so the effect of removing the copy can be measured independently.

| Comparison | Workload | Principal question |
| --- | --- | --- |
| Baseline `6d7f4c3` vs. bounded no-split implementation | Valid inputs common to both builds; stable and deliberately frequent rollover | Does deleting the fallback help the intended path, or just reduce complexity? |
| Packed one-entry vs. metadata-aware direct route | Same encoded batch, compression, span, sequence, ACK mode and pacing | How many allocations and copied bytes disappeared per delivered entry? |
| Independent single calls vs. client coalescing | Same logical submissions and waiter cancellation rates | Does grouping retain throughput and per-caller semantics? |
| Explicit oversize vs. many individually valid calls | Report rejected and delivered units separately | Is rejection cheap, deterministic and mutation-free? What is the cost of explicit bounded submissions? |
| Writer contention | One and four producers, small vs. large forwards, real writer batch histogram | Did the change increase per-frame contention or queue pressure? |
| Fetch-only and mixed load | Active read, sealed read, cold S3, synchronized live consumer | Did request processing, visibility or consumer progress regress? |

### 13.3 Workload and measurement protocol

- Start with 64 B, 1 KiB, 16 KiB, 128 KiB and near-limit encoded batches. Test one record per batch and many records within a single compressed batch. Compare no compression, gzip, Snappy, LZ4 and Zstandard where the negotiated version supports them. Keep the actual encoded bytes for repeatability.
- Compare RF=1, 2 and 3; idempotence on/off; Memory, S3 and JournalS3. Vary writer concurrency, client batch and linger settings, ACK mode, active arena headroom and proximity to a rollover. First vary one factor, then combine the pressure cases implicated by traces.
- Use optimized builds with matching compiler, allocator, profile, instrumentation and hardware. Counterbalance order and rebuild for layout sensitivity. Reuse the [prior methodology](replication-flow-control.md#13-performance-model-historical-baselines-and-local-probe-methodology) for handler/queue costs, but add the broker-to-client packing stage: an EN-only probe cannot measure a broker-side copy removed before it.
- Measure handler ns per entry, client CPU per delivered MiB, allocations and bytes copied at each packing point, records per Kafka batch, entries per forward, frames per socket write and successful response count. Keep logical records/s, Kafka batches/s, Lake Stream entries/s, replication frames/s and network bytes/s separate.
- Repeat with an actual remote secondary and consumer. Use the earlier 5 Gbps environment as a comparison, not as a guaranteed observed limit. For 1 KiB payloads and two remote replica copies plus one full-rate remote Fetch, 170k, 180k, 200k and 220k records/s imply about 4.18, 4.42, 4.92 and 5.41 Gbps payload TX. Verify actual compression and placement. Do not credit a CPU change with eliminating the physical egress ceiling.
- Record successful deliveries, retries, final error codes, p50/p99/p99.9, worst partition progress, oldest watermark, denials, queue occupancy, arena commitment, rollover count and sealed tail waste. Capture cold-cache and warm-cache runs separately. Repeat important cluster cases at least three times with 300-second windows and storage churn. Keep failure windows and individual trial results.

## 14. Acceptance criteria and failure response

### 14.1 Evidence required

| Area | Required evidence |
| --- | --- |
| Contract and maintainability | One bounded native contract, no fallback code, no legacy switch, no duplicate primary write algorithm. Client, broker, EN and test fixtures agree on the meaning of an entry and request. |
| Kafka | Real client compatibility for supported versions, producer identities and compression. Default and overridden limits return the expected wire result. No Kafka batch is decomposed by the server. |
| Atomic placement | Successful new work for each explicit request appears in one extent. A preflight size failure leaves no accepted prefix and causes no size-driven seal. |
| Admission | No capacity-induced hole on an accepted unit, no leaked permits or false success, proper init/checksum order and no deadlock under partial fan-out. |
| Durability | Correct producer recovery, journal gating and read visibility across seal, retry, restart and epoch change. No loss of acknowledged data before contractual expiry. |
| Coalescing | Valid independent appends cannot become invalid solely through internal batching. Pending waiters are completed or canceled exactly once. |
| Performance | On healthy matched workloads investigate any median delivered throughput loss above 3% or p99 increase above 10%, separately for Produce and Fetch. These are proposed review triggers, not measured wins. |
| Pressure | A valid request either makes progress or returns the correct temporary failure. No unbounded arena growth, empty-seal loop or permanently stalled recoverable majority. |

### 14.2 Stop conditions and development workflow

Use matched builds of all cooperating components in disposable development environments. No mixed-version support, compatibility tunnel or production migration framework is required. Retain a reference build and matched test fixtures for comparison only. If a candidate violates correctness, stop the experiment and fix the responsible change or revert that patch as a unit. Do not weaken quorum, silently truncate payloads, discard an accepted prefix or leave the old split path available under a hidden option.

On failure capture the first offending request's topic, partition, stream epoch, extent, producer epoch, base sequence, framed bytes, residual capacity, journal state, reservation result and response type. Correlate with writer and watermark progress. Avoid payload logging and unbounded metric labels. Distinguish preflight rejection from ambiguous delivery. In particular, a fast error response with zero successful writes must not pass the performance gate.

## 15. Review checklist and completion record

Before merging the implementation, answer these questions in the change summary:

1. **Can a reviewer identify the single accepted unit?** Trace one Kafka batch and one explicit native multi-entry request through validation, allocation, publication and ACK. Show where each can fail without mutation.
2. **Is there exactly one sizing rule?** Demonstrate correct framing for singles and packed requests, a sufficient successor in every creation path, safe handling of stale capacity information and a bound for any synthesized group.
3. **Are API changes direct?** List the revised signatures and updated callers. Explain any retained wrapper in terms of semantics rather than compatibility. Confirm that neither a server fallback nor a hidden client splitter remains.
4. **Does the fast path preserve the hard cases?** Include producer retries and wrapping, `on_enqueued`, deferred succession, timer-driven seal, journal failures, missing senders, the smaller follower after a denial and a Fetch beginning inside a batch.
5. **What did the change actually save?** Report net code removed, number of active write paths, avoided allocations and bytes copied, useful delivery rate, tail latency, rollover frequency and worst-case memory occupancy. Do not substitute a line count for a benchmark.
6. **What remains uncertain?** Name any untested storage class, client version, pressure regime or failure window. Record the reference revision, candidate revision and exact settings. If a proposed fast path is not measurably beneficial, keep the simpler implementation and the bounded contract.

The design is complete when a reviewer can trace one validated Kafka batch through one entry, one placement decision and one completion contract. Transport grouping remains a performance choice. It must never redefine what the caller submitted.
