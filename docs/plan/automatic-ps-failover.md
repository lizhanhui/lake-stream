# Automatic PS Failover with Pre-Open Fencing

> **Overview:** Automatically recover managed ranges after Partition Server (PS) power loss or isolation, without letting a timeout authorize a second writer. Enforce durable Stream Manager and Extent Node writer-token fencing for `JournalS3`, and for `S3` only when the complete committed prefix is provable.

**Safety contract:** A lost heartbeat triggers recovery, not ownership. Withdraw the route, expire old reads, fence the WAL, conditionally claim SlateDB metadata, replay, then publish exactly one owner. If any step lacks proof, keep the range unavailable and report why. No operator confirmation is needed on the proven automatic path.

**First assignment:** The same supervisor handles late placements and recovery. An unclaimed retarget can still create at epoch one with a higher token. A failed claimant is a possible writer even before `Ready`; its successor must fence, never create. See [interrupted provisioning](../../components/partition-manager/README.md#interrupted-provisioning).

**Same-endpoint restart:** A new broker boot enrolls a fresh identity after the predecessor's heartbeat expires and the current leader has observed its full grace period. PM withdraws the predecessor's routes and retains its writer claims for ordinary failover. The replacement is not an owner until its own session claims, fences and publishes the recovered range. See [automatic enrollment](../../components/partition-manager/README.md#automatic-enrollment-and-restart).

## Automatic Failover Eligibility Criteria

Automatic PS failover runs **only when all criteria below hold simultaneously**. If any precondition is unmet, Partition Manager fails closed, leaves the range unavailable without synthesizing isolation evidence, records the exact blocked reason in `FailoverMetrics::blocked_partitions`, and waits for either conditions to clear or explicit manual recovery via [`lsctl partition failover`](../lsctl.md#6-partition-alias-part).

### 1. Control-Plane & Timing Criteria
- **PM reconciler enabled:** `[failover] enabled = true` in [`conf/partition-manager.toml`](../../conf/partition-manager.toml) (enabled by default).
- **Generation enrolled:** `PartitionSpec::managed_failover == true` (enabled by default on newly bootstrapped specs; legacy or opted-out ranges with `managed_failover = false` are never auto-failed-over until enrolled via `lsctl partition set-managed <pid> true`).
- **Authoritative PM leadership & observation grace:** The reconciler executes only on the authoritative PM leader (MySQL live lease + candidate match, or OpenRaft `ReadIndex`). After any PM leadership change, unseen owners receive a full `heartbeat_timeout_ms` grace period before being declared dead.
- **Session-exact liveness loss:** The serving owner (or claimed provisional loader) either missed session-scoped `PsHeartbeat`s past `heartbeat_timeout_ms`, restarted with a different `(incarnation, session)` (a fresh boot never masks loss of the prior session), or explicitly reported `PsRangeState::Failed` for its exact `(partition_id, epoch, operation)`. A matching `Blocked` report from a live claimant instead signals inconsistent storage; PM reports the reason without spending a recovery slot on repeated failovers.
- **Serving-grant expiry wait & clock assumption:** After authoritative route withdrawal (`BeginFailover`), PM waits at least `grant_expiry_wait_ms` (default `6000 ms` = `5000 ms` PS serving `GRANT` + `1000 ms` drift margin) before issuing `GrantFencing`, restarting this wait on PM leadership change. Monotonic clock drift between PM and PS hosts must stay within `grant_expiry_wait_ms - 5000 ms`.
- **Concurrency & backoff guardrails:** Active unfinished recoveries are below `max_concurrent_recoveries` (default `2`), and the partition is outside its per-partition `retry_backoff_ms` window.

### 2. Stream Layer (WAL) Criteria
- **Durable WAL storage class:** `StorageClass::JournalS3` or intact `StorageClass::S3`. **`StorageClass::Memory` is strictly excluded** (rejected at managed WAL creation, range open, and PM target selection).
- **Managed WAL binding:** The stream was provisioned with a durable non-zero `writer_token` (`stream.writer_token >= 1`) enforced by Stream Manager and Extent Nodes on all append paths.
- **Authoritative seal quorum with zero data loss:** Stream Manager `FenceWalWriter` resolves the prior stream epoch through normal intersecting quorum (`SealResolutionSource::NormalQuorum`) with `data_loss == false`. Silent `AutoAllUnknownStream` RAM-wipe truncation on `S3` is prohibited for managed WAL streams.
- **No historical WAL data loss:** Sticky `stream.wal_data_loss == false` (any operator `--accept-data-loss` repair permanently blocks automatic takeover until reprovisioned).
- **Continuous, non-regressed replay prefix:** `committed_end > 0`, `committed_end >= catalog.recovery_floors[partition_id]`, `stream.trim_offset <= manifest.replay_after_wal_id + 1`, and the post-seal stream tail equals `committed_end` exactly.

### 3. Object Storage Criteria
- **Atomic conditional create (`PutMode::Create` / `If-None-Match: *`):** The object store must enforce server-side atomic put-if-not-exists (returning `412 Precondition Failed` / `AlreadyExists` on collision) for `provisioning.json`, `binding.json`, and SlateDB's numbered `manifest/` and `compactions/` objects. S3 proxies or gateways that silently ignore `If-None-Match: *` are **unsafe**. *(ETag `PutMode::Update` is not required.)*
- **Strong read-after-write and read-after-list consistency:** Immediately after manifest `N+1` or compactions `M+1` is written, any subsequent `LIST` and `GET` from any PS host must observe it.
- **Shared multi-host access & dedicated prefix:** Every candidate failover PS host must have identical `GET` / `PUT` (`If-None-Match: *`) / `LIST` access via external IAM/environment credentials (no credentials, query parameters, or fragments in binding URLs) over a supported persistent scheme (`s3://`, `gs://`, `az://`, or shared POSIX `file://` for dev/test) with a dedicated non-empty prefix per range generation.
- **No TTL / lifecycle expiration on the KV prefix:** Do not apply bucket expiration rules to `<binding>/partition/**`; manifests, compactions state, and compacted SSTs are long-lived (keep them separate from expiring cold LakeStream extent objects).
- **Existing valid database & binding:** `binding.json` and the SlateDB manifest must already exist and match `(version, cluster, generation, range, replication_factor, storage_class, stream_id)`. Recovery never silently recreates a missing database.

### 4. Target PS Eligibility Criteria
A candidate replacement PS is eligible to receive a failover assignment only if **all** of the following hold:
- Registered in `catalog.map.servers` with exact matching `(server_id, incarnation, endpoint)`.
- Fresh positive `PsHeartbeat` received in the **current PM leader term** within `heartbeat_timeout_ms` (unseen servers are never assumed eligible).
- `ready == true` (initial configured ranges loaded and PS TCP listener bound), `draining == false`, `supports_managed_failover == true`, and no conflicting/ambiguous active sessions on the same `(server_id, incarnation)`.
- Compatible storage: `storage_class != Memory`, `replication_factor > 0`, and matching source `storage_class` / `replication_factor` when observed.
- Available capacity: `hosted_ranges + pending_or_transferring_on_target < capacity_ranges`.
- Distinct server from the failed owner (and distinct incarnation from source on retarget), preferring a distinct `failure_domain` and lowest current range count.

### 5. Manual Fallback When Criteria Are Not Met
When automatic failover cannot proceed (for example: `managed_failover = false`, `StorageClass::Memory`, no eligible spare PS, or hard-blocked storage isolation), operators inspect state and restore KV service explicitly using `lsctl`:
- Inspect stuck ranges, active transfers, and registered hosts: `lsctl partition status`
- Register a replacement PS host if needed: `lsctl partition register-server <id> <endpoint>`
- Restore after verifying external isolation of both stores: `lsctl partition failover <pid> --target <sid> --mode external --wal-evidence "..." --manifest-evidence "..." --wait`
- Retarget an unclaimed dead destination: `lsctl partition retarget <pid> --target <sid> --wait`
- Enroll a restored legacy range for future automatic failover: `lsctl partition set-managed <pid> true`

See [`docs/lsctl.md`](../lsctl.md#6-partition-alias-part) for complete CLI syntax and options.

## 1. Persist the Recovery Protocol

- Extend [partition control types](../../components/partition-api/src/control.rs), [FlatBuffers](../../components/partition-api/flatbuffers/partition.fbs), codecs, and the [PM catalog](../../components/partition-manager/src/model.rs). Persist a monotonically increasing, single-use `u64` writer token per generation, bound to the partition, operation, assignment epoch, target incarnation, and boot session. Distinguish a provisional **fencing** assignment from permission to serve.
- Persist progress and typed evidence: stream identity, prior and successor stream epochs, sealed end, manifest writer and compactor epochs, and recovered revision. Guard transitions by PM term, catalog revision, and exact attempt. Keep `Release` and operator `ConfirmIsolation` separate; never synthesize operator evidence.
- Resume after PM elections and ambiguous replies. Conditionally retarget an unclaimed destination if it dies or its registered, unambiguous heartbeat reports `Failed` for the exact partition, epoch and operation. For example, after a PM restart without source storage hints, an RF2 broker may refuse an SQS range before claiming it. Skip rejected sessions for that partition and epoch across retargets in the current term; back off if no eligible spare remains. A claimed loader is a possible writer: on death or failure, fence it again with a higher token. Carry forward recovery floors. Never recreate a missing database.

## 2. Enforce Ownership Below the WAL Client

- Extend [stream RPCs](../../components/rpc/flatbuffers/protocol.fbs), [SM seal handling](../../components/stream-manager/src/store/seal_advance.rs), [MySQL](../../components/stream-manager/src/metadata/mysql/epoch_seal.rs), and [Raft](../../components/stream-manager/src/metadata/raft/apply.rs) with a managed WAL binding and idempotent compare-and-advance operation. Seal the prior stream epoch and atomically persist the new writer token, attempt, and exact committed boundary. Only return proof after successor activation. A normal epoch advance is not a writer claim.
- Propagate the token through registration, replication, rollover, journal recovery, and ordinary Extent Node (EN) failover. In [Extent Node](../../components/extent-node/src/store/), require exact ownership before deduplication or mutation on all managed append paths, including queued/batch attempts. Reject absent, stale, and self-promoted tokens. [Client retries](../../components/client/src/cluster/append.rs) may refresh routes but never acquire a different writer token. Leave ordinary streams unchanged.
- In [seal resolution](../../components/stream-manager/src/store/seal_resolution.rs), prevent silent loss or offset reuse on **all** managed WAL recovery paths. Require authoritative resolution and continuous replay for `JournalS3` and `S3`. Block on uncertain tails, lost replicas without proof, repair involving loss, or replay gaps; persist any loss condition so subsequent seals cannot hide it. Exclude `Memory`.

## 3. Fence Before Replay and Serving

- In [range loading](../../components/partition-server/src/storage.rs), validate the existing binding, generation, stream, and storage class before mutation. Obtain the durable WAL fence **before** `Db::build`. Use the pinned SlateDB APIs `EpochClaim::AssignIfGreater(token)` and `CompactorBuilder::with_expected_epoch(...)` with a fixed pre-claim observation. Do not let a delayed opener reread and increment past a newer owner.
- In [LakeWal](../../components/slatedb-wal/src/lib.rs) and [writer](../../components/slatedb-wal/src/writer.rs), separate the full-width writer token from expiring producer dedup state. For managed recovery, replay the fixed interval from `replay_after_wal_id + 1` to the sealed end (exclusive). Gate new appends and keepalives until writer and compactor claims are established. Verify both manifest and compactions state, prevent stale worker publication with version-conditional metadata writes, and keep GC disabled. Fail closed on claim conflicts or unsupported store semantics.
- Revalidate ownership, recovered revision, and PM session before `Ready`; activate only on a fresh matching grant. Preserve local KV and controlled moves, including the same monotonic fencing rules for all managed opens.

## 4. Detect Failure and Drive Recovery

- Add session-specific PS heartbeats to the existing [broker supervisor](../../components/broker-core/src/partition.rs) and [PM client](../../components/partition-client/src/managers.rs), forwarded to the leader. Report readiness, compatible storage, load capacity, and failed loads. Ordinary directory reads cannot renew liveness. Keep observations out of the durable receipt log.
- Run a cancellable leader-only reconciler in [Partition Manager](../../components/partition-manager/src/lib.rs) for both backends. Reset observation windows on leadership change. Choose a fresh, compatible, non-draining spare using [placement logic](../../components/partition-manager/src/scheduler.rs), prefer another failure domain, limit concurrent recovery, and back off retries. Handle source loss during planned moves and target loss at each stage.
- After authoritative route withdrawal, wait out the full [serving grant](../../components/partition-server/src/host.rs) plus clock margin unless cleanly released; restart the wait on leader change. Preserve pre/post-I/O expiry checks and prevent delayed responses or restarted processes from reviving old grants. Document clock assumptions.
- Enable automatic recovery by default in [PM config](../../conf/partition-manager.toml) (`[failover] enabled = true`, `PartitionSpec::managed_failover = true`); retain controlled manual recovery (`lsctl partition failover --mode external` / `ConfirmIsolation`) for legacy or opted-out generations (`managed_failover = false`). Expose attempt counts, phase durations, blocked reasons, and recovery progress.

## 5. Prove the Failure Cases

- Add deterministic tests for wire round trips, stale claims, duplicate commands, leader changes, and target crashes at each phase on [both PM backends](../../components/partition-manager/tests/backends.rs). Test token enforcement across EN restart, stream failover, producer expiry, and delayed appends.
- Add end-to-end qualification in [partition_auto_failover.rs](../../tests/mqtt/partition_auto_failover.rs) with abrupt PS death and a live PS cut off only from PM while retaining WAL and object-store access. Verify one serving owner, preservation of acknowledged writes and receipts, continued unaffected ranges, automatic client recovery without `ConfirmIsolation`, and manual `lsctl partition` failover fallback.
- Exercise `JournalS3` and intact `S3` success, plus missing-prefix `S3`, premature trim, unavailable quorum, no spare, and legacy/`Memory` refusal. Run format, Clippy, targeted suites, and workspace tests. Update [partition design](partition-layer.md), [architecture](../design.md), [CLI guide](../lsctl.md), and [README](../../README.md) with rollout, timing, monitoring, and manual fallback.

## Implementation Checklist

- [x] **Protocol:** Define and test durable recovery attempts, fencing evidence, PM transitions, and wire formats.
- [x] **WAL Fencing:** Implement managed WAL ownership in SM, both metadata backends, EN, and client retries; prohibit unproven recovery.
- [x] **Pre-Open Claims & Replay:** Integrate conditional SlateDB writer and compactor claims, bounded replay, and activation gates.
- [x] **Liveness & Reconciler:** Add PS reports, leader-only failure reconciliation, safe target selection, configuration, and metrics.
- [x] **Qualification & Docs:** Exercise power loss, asymmetric partitions, stale I/O, interrupted recovery, and manual `lsctl` fallback; document and validate rollout.
