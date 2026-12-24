# Automatic PS Failover with Pre-Open Fencing

> **Overview:** Automatically recover managed ranges after Partition Server (PS) power loss or isolation, without letting a timeout authorize a second writer. Enforce durable Stream Manager and Extent Node writer-token fencing for `JournalS3`, and for `S3` only when the complete committed prefix is provable.

**Safety contract:** A lost heartbeat triggers recovery, not ownership. Withdraw the route, expire old reads, fence the WAL, conditionally claim SlateDB metadata, replay, then publish exactly one owner. If any step lacks proof, keep the range unavailable and report why. No operator confirmation is needed on the proven automatic path.

## 1. Persist the Recovery Protocol

- Extend [partition control types](../../components/partition-api/src/control.rs), [FlatBuffers](../../components/partition-api/flatbuffers/partition.fbs), codecs, and the [PM catalog](../../components/partition-manager/src/model.rs). Persist a monotonically increasing, single-use `u64` writer token per generation, bound to the partition, operation, assignment epoch, target incarnation, and boot session. Distinguish a provisional **fencing** assignment from permission to serve.
- Persist progress and typed evidence: stream identity, prior and successor stream epochs, sealed end, manifest writer and compactor epochs, and recovered revision. Guard transitions by PM term, catalog revision, and exact attempt. Keep `Release` and operator `ConfirmIsolation` separate; never synthesize operator evidence.
- Resume after PM elections and ambiguous replies. Retarget dead unclaimed destinations conditionally; treat a claimed or failed loader as a possible writer and fence it again with a higher token. Carry forward recovery floors. Never recreate a missing database.

## 2. Enforce Ownership Below the WAL Client

- Extend [stream RPCs](../../components/rpc/flatbuffers/protocol.fbs), [SM seal handling](../../components/stream-manager/src/store/seal_advance.rs), [MySQL](../../components/stream-manager/src/metadata/mysql/epoch_seal.rs), and [Raft](../../components/stream-manager/src/metadata/raft/apply.rs) with a managed WAL binding and idempotent compare-and-advance operation. Seal the prior stream epoch and atomically persist the new writer token, attempt, and exact committed boundary. Only return proof after successor activation. A normal epoch advance is not a writer claim.
- Propagate the token through registration, replication, rollover, journal recovery, and ordinary Extent Node (EN) failover. In [Extent Node](../../components/extent-node/src/store/), require exact ownership before deduplication or mutation on all managed append paths, including queued/batch attempts. Reject absent, stale, and self-promoted tokens. [Client retries](../../components/client/src/cluster/append.rs) may refresh routes but never acquire a different writer token. Leave ordinary streams unchanged.
- In [seal resolution](../../components/stream-manager/src/store/seal_resolution.rs), prevent silent loss or offset reuse on **all** managed WAL recovery paths. Require authoritative resolution and continuous replay for `JournalS3` and `S3`. Block on uncertain tails, lost replicas without proof, repair involving loss, or replay gaps; persist any loss condition so subsequent seals cannot hide it. Exclude `Memory`.

## 3. Fence Before Replay and Serving

- In [range loading](../../components/partition-server/src/storage.rs), validate the existing binding, generation, stream, and storage class before mutation. Obtain the durable WAL fence **before** `Db::build`. Use the pinned SlateDB APIs `EpochClaim::AssignIfGreater(token)` and `CompactorBuilder::with_expected_epoch(...)` with a fixed pre-claim observation. Do not let a delayed opener reread and increment past a newer owner.
- In [LakeWal](../../components/slatedb-wal/src/lib.rs) and [writer](../../components/slatedb-wal/src/writer.rs), separate the full-width writer token from expiring producer dedup state. For managed recovery, replay the fixed interval from `replay_after_wal_id + 1` to the sealed end (exclusive). Gate new appends and keepalives until writer and compactor claims are established. Verify both manifest and compactions state, prevent stale worker publication with version-conditional metadata writes, and keep GC disabled. Fail closed on claim conflicts or unsupported store semantics.
- Revalidate ownership, recovered revision, and PM session before `Ready`; activate only on a fresh matching grant. Preserve local KV and controlled moves, including the same monotonic fencing rules for all managed opens.

## 4. Detect Failure and Drive Recovery

- Add session-specific PS heartbeats to the existing [broker supervisor](../../components/broker-core/src/partition.rs) and [PM client](../../components/broker-kv/src/managers.rs), forwarded to the leader. Report readiness, compatible storage, load capacity, and failed loads. Ordinary directory reads cannot renew liveness. Keep observations out of the durable receipt log.
- Run a cancellable leader-only reconciler in [Partition Manager](../../components/partition-manager/src/lib.rs) for both backends. Reset observation windows on leadership change. Choose a fresh, compatible, non-draining spare using [placement logic](../../components/partition-manager/src/scheduler.rs), prefer another failure domain, limit concurrent recovery, and back off retries. Handle source loss during planned moves and target loss at each stage.
- After authoritative route withdrawal, wait out the full [serving grant](../../components/partition-server/src/host.rs) plus clock margin unless cleanly released; restart the wait on leader change. Preserve pre/post-I/O expiry checks and prevent delayed responses or restarted processes from reviving old grants. Document clock assumptions.
- Make automatic recovery opt-in in [PM config](../../conf/partition-manager.toml). Enable only for explicitly managed generations and capable peers; keep legacy generations on controlled recovery until safely reprovisioned or enrolled offline. Expose attempt counts, phase durations, blocked reasons, and recovery progress.

## 5. Prove the Failure Cases

- Add deterministic tests for wire round trips, stale claims, duplicate commands, leader changes, and target crashes at each phase on [both PM backends](../../components/partition-manager/tests/backends.rs). Test token enforcement across EN restart, stream failover, producer expiry, and delayed appends.
- Extend [partition qualification](../../tests/mqtt/partition_qualification.rs) with abrupt PS death and a live PS cut off only from PM while retaining WAL and object-store access. Delay reads, WAL writes, L0 flushes, compactions, and old loader completion. Verify one serving owner, preservation of acknowledged writes and receipts, continued unaffected ranges, and automatic client recovery without `ConfirmIsolation`.
- Exercise `JournalS3` and intact `S3` success, plus missing-prefix `S3`, premature trim, unavailable quorum, no spare, and legacy/`Memory` refusal. Run format, Clippy, targeted suites, and workspace tests. Update [partition design](partition-layer.md), [architecture](../design.md), and [README](../../README.md) with rollout, timing, monitoring, and manual fallback.

## Implementation Checklist

- [ ] **Protocol:** Define and test durable recovery attempts, fencing evidence, PM transitions, and wire formats.
- [ ] **WAL Fencing:** Implement managed WAL ownership in SM, both metadata backends, EN, and client retries; prohibit unproven recovery.
- [ ] **Pre-Open Claims & Replay:** Integrate conditional SlateDB writer and compactor claims, bounded replay, and activation gates.
- [ ] **Liveness & Reconciler:** Add PS reports, leader-only failure reconciliation, safe target selection, configuration, and metrics.
- [ ] **Qualification & Docs:** Exercise power loss, asymmetric partitions, stale I/O, and interrupted recovery; document and validate rollout.
