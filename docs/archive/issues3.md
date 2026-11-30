# Open issues after second remediation review

## Scope and verdict

Reviewed changes: `ddd9ae8..9e542d4`, plus a fresh review of seal, failover, and metadata reconciliation paths at `9e542d4`. Review basis: `docs/design.md` and the implementation. See `docs/issues.md` and `docs/issues2.md` for earlier findings.

Release scope: fresh installations only. The project is still in development and does not require upgrades from earlier development schemas, so OPEN-003 from `docs/issues2.md` does not apply.

**Verdict: not ready for production rollout.** One P0 write-correctness defect and one P1 metadata-durability defect are open.

Findings below come from source inspection of complete failure paths. They have not been reproduced with new regression tests or fault injection. No implementation changes were made during this review. Source references refer to `9e542d4`.

Severity: P0 = write-correctness blocker; P1 = production blocker affecting availability, durability, security, or resource safety; P2 = additional integrity or operational concern.

## Status of `docs/issues2.md` findings

| Finding | Status at `9e542d4` |
| --- | --- |
| OPEN-001 — memory-budget prechecks block standby reuse | Fixed. Store-level prechecks removed; admission happens atomically in `Stream` after reuse and eviction. Regression test `exact_budget_active_plus_standby_rollover_and_recycle_register` passes. |
| OPEN-002 — S3 single-flight lost wakeup | Fixed. `watch` channel replaces `Notify::notify_waiters`; followers subscribe under the in-flight map lock. Multi-threaded regression test passes. |
| OPEN-003 — modified V1 migration blocks upgrades | Not applicable under fresh-install scope. |
| OPEN-004 — epoch/Primary mismatch in seal responses | Fixed. `ensure_epoch_primary_ready` returns a validated `(Epoch, String)` pair. |
| Multipart cancellation cleanup | Partially addressed; still open below. |
| Interrupted Phase 2 seal completion | Still open below. |
| Peak process-memory sizing | Still open below. |
| Integrity scope | Still open below. |
| Deployment acceptance | Still open below. |

## ISSUE3-001 — P0: restarted Primary can truncate acknowledged writes during seal

**References:** `components/extent-node/src/store/seal.rs:102`, `components/stream-manager/src/store.rs:1442`, `components/stream-manager/src/store.rs:935`, `components/stream-manager/src/store.rs:1148`, `components/extent-node/src/store/seal.rs:546`, `components/extent-node/src/extent.rs:1227`, `components/stream-manager/src/metadata.rs:459`, `components/stream-manager/src/metadata.rs:1058`, `components/client/src/lib.rs:1303`, `deploy/helm/lake-stream/templates/configmap-en.yaml:18`.

An Extent Node answers `SealExtentNodePrepare` for a stream it does not hold with a successful reply of zero records (`end_offset = start_offset`). This is correct for a Secondary that never received lazy initialization. It is wrong for a Primary that lost its in-memory state in a crash and restarted.

The Stream Manager accepts any successful Primary reply as the authoritative seal point. `seal_and_advance_epoch` tries the Primary first regardless of its recorded liveness, and the fallback path prefers a Primary reply over Secondary replies. Nothing identifies a process instance: `register_node` simply marks the node Alive again.

Failure scenario with RF=2:

1. Records 0..N are acknowledged after reaching the Primary and the Secondary.
2. The Primary process crashes. Kubernetes restarts the container in place, so it keeps the same pod IP (`advertise_ip = "${POD_IP}"`) and `node_id` (`POD_NAME`).
3. A client sees a network error, and `ClusterClient` calls `sm.seal(stream_id, epoch)` automatically. The heartbeat-checker failover path behaves the same way.
4. The restarted Primary answers Prepare with zero records. The Stream Manager uses that as the seal point.
5. `bump_epoch_and_seal_allocate` seals the extent at its start offset and starts the successor at the same offset.
6. Phase 2 Commit tells the Secondary to seal at the start offset. `correct_seal_offset` only ever lowers the limit, so the Secondary's acknowledged records become unreadable and unflushable.
7. New appends reuse offsets 0..N for different data.

The design accepts losing an unacknowledged suffix. It does not accept losing acknowledged records that survive on a replica: RF=2 is documented to survive any single node failure. Here one process restart is enough. For S3 streams, nothing uploads the lost records. Phase 2 Commit triggers a flush only on the Primary, which holds nothing, and the immediate DR flush runs only when the Primary is unreachable. If the Primary had rolled over autonomously ahead of the metadata, its later extents are orphaned as well. Memory streams are affected in the same way.

**Required remediation:** Do not treat a designated Primary's seal reply as authoritative unless it proves continuity of state for that epoch. Options include a per-process incarnation ID recorded at `Connect`/`RegisterExtent` and echoed in the seal reply, or an explicit no-state reply when the stream or Primary assignment is absent. Without proof of continuity, use the Secondary-quorum fallback and exclude the Primary's empty reply.

**Acceptance criteria:** For RF=2 and RF=3, and for both S3 and Memory storage classes, acknowledge N records, then kill the Primary and restart it on the same address and `node_id` before heartbeat expiry. Drive recovery through both client seal and heartbeat-checker failover. Verify that all N acknowledged records stay readable (and reach S3 for S3 streams), that the sealed end offset covers every acknowledged offset, and that no offset is reused. Include a case where the Primary rolled over autonomously ahead of the metadata before crashing.

## ISSUE3-002 — P1: ignored reconciliation errors leave permanent metadata gaps

**References:** `components/stream-manager/src/store.rs:1463`, `components/stream-manager/src/store.rs:1471`, `components/stream-manager/src/store.rs:832`, `components/stream-manager/src/store.rs:838`, `components/stream-manager/src/store.rs:923`, `components/stream-manager/src/store.rs:945`, `components/stream-manager/src/metadata.rs:459`, `components/stream-manager/src/metadata.rs:1449`, `components/stream-manager/src/metadata.rs:1654`, `components/extent-node/src/store/mod.rs:496`.

Seal paths call `reconcile_extents` to persist extents that the Primary created and sealed autonomously but that MySQL has not recorded yet. Every one of these calls discards its result (`let _ = ...`). The epoch bump transaction then commits anyway.

When reconciliation fails (for example, on a transient MySQL deadlock, timeout, or connection loss):

- `bump_epoch_and_seal_allocate` seals the previously active row with its last reported `end_offset`; it does not set `end_offset` for remaining Active rows.
- Intermediate extents between that row and the sealed extent have no rows.
- Late `UpdateExtentSealed` notifications for the old epoch are skipped by the epoch check.
- `record_extent_flushed` does not correct `end_offset` on an existing row.

The result is a range of acknowledged offsets that DescribeStream and Seek cannot find.

The impact is worse when the Primary is dead (fallback path). The immediate DR flush targets only the sealed extent, and the staleness scan only covers rows that exist. Secondaries do not flush on their own (`reconcile_unflushed_extents` skips non-Primary streams). The missing extents therefore never reach S3, stay pinned in Secondary memory, and are lost when that Secondary restarts.

**Required remediation:** Propagate reconciliation errors and abort the seal before the epoch bump, or perform reconciliation inside the bump transaction. Seal the previously active rows with authoritative offsets.

**Acceptance criteria:** With the Primary rolled over ahead of the metadata, inject a `reconcile_extents` failure in the live-Primary and fallback seal paths. Verify that the seal fails without bumping the epoch, and that a retry produces gap-free metadata. In the Primary-dead S3 case, verify that every sealed extent reaches S3 through DR flushing.

## ISSUE3-003 — P2: proactive failover is serial and can outlive the leader lease

**References:** `components/stream-manager/src/heartbeat_checker.rs:34`, `components/stream-manager/src/heartbeat_checker.rs:138`, `components/stream-manager/src/store.rs:1442`, `components/common/src/config.rs:362`.

The leader fails over affected streams one at a time. Each stream involves several Extent Node RPCs with up to 0.5 s connect and 2 s request timeouts, plus MySQL transactions. The lease (10 s default) is renewed only once per tick, and the pass does not stop when the lease is lost.

When a node that hosts many streams fails, recovery time grows linearly with the number of streams. The lease can expire mid-pass, so a second Stream Manager can acquire leadership and run an overlapping failover while the first one continues. The epoch CAS keeps metadata safe, but this causes duplicate seal RPCs and DR flushes, and the documented failover-window bound (`lease_duration + heartbeat_check_interval`) does not hold.

**Required remediation:** Run failover with bounded concurrency. Renew the lease during long passes, or stop the pass when leadership is lost.

**Acceptance criteria:** Kill an Extent Node that hosts a representative number of streams. Measure the time to full recovery, and verify that only one Stream Manager runs failover at a time.

## ISSUE3-004 — P2: Primary seal probe timeout diverges from the design

**References:** `docs/design.md` (Seal-and-New, Phase 1), `components/stream-manager/src/store.rs:23`, `components/stream-manager/src/store.rs:1442`, `components/common/src/config.rs:5`, `components/common/src/config.rs:12`, `components/client/src/lib.rs:1064`, `components/client/src/lib.rs:1256`.

The design specifies a 100 ms Primary probe before falling back. `seal_and_advance_epoch` probes the Primary without that bound, using the default 0.5 s connect and 2 s request timeouts. `resolve_committed_offset` then probes the Primary again for 100 ms, and its fallback seals all replicas, including the Primary, with the full timeouts again.

With a hung or partitioned Primary, a seal can take about 5 s. That exceeds `ClusterClient`'s default 2 s Stream Manager request timeout, so client-driven seals can time out and use up the client's three append attempts.

**Required remediation:** Bound the Phase 1 probe as designed (or make it configurable), avoid repeated Primary probes, and align client timeouts with worst-case seal latency. Alternatively, update the design to match the intended behavior.

**Acceptance criteria:** Blackhole the Primary (for example, with packet drops). Measure seal latency at the Stream Manager and append success at the client.

## Open acceptance and operational gaps

These are carried over from `docs/issues2.md` or were identified during this review. They are not additional proven P0/P1 defects.

### Interrupted Phase 2 seal completion is not independently retried

**References:** `components/stream-manager/src/store.rs:1148`.

Phase 2 Commit tasks are still detached and best-effort. Readiness repair re-drives them only while the successor is unready. A crash or a transient Commit failure after the successor becomes ready leaves old replicas without the authoritative seal point. For S3 streams, it also leaves the Primary's deferred flush untriggered until the staleness scan sends `FlushExtent`.

**Acceptance needed:** Crash the Stream Manager after successor readiness but before Phase 2 completes, and inject transient Commit failures, for both storage classes. Define how unfinished finalization is recovered.

### Multipart cleanup remains best-effort

**References:** `components/extent-node/src/s3.rs:381`, `components/extent-node/src/s3.rs:401`.

The guard is now disarmed only after the abort request completes. Drop-time cleanup is still a detached Tokio task that runtime shutdown can cancel.

**Acceptance needed:** Configure and document an `AbortIncompleteMultipartUpload` bucket lifecycle rule. Alternatively, demonstrate cleanup under exhausted retries, cancellation during upload and abort, and shutdown.

### Peak process-memory sizing remains unverified

Arena reservations, cache bytes, and fetch concurrency are bounded. Encoding still reserves full raw-extent output capacity, and decoding temporarily holds raw data plus copied records.

**Acceptance needed:** Stress reachable large records, concurrent cold reads, cache retention, and simultaneous flushes. Measure peak RSS against the chart's arena cap and pod memory limit.

### Integrity scope remains limited

**References:** `components/extent-node/src/s3_reader.rs:302`, `components/extent-node/src/s3_codec.rs:551`.

Per-chunk CRC verification depends on the `S3_FLAG_CHUNK_CRC32` header flag, so an object without the flag (or with a corrupted flags field) is read without chunk validation. Header and chunk-index metadata are not authenticated. Fresh installs always write the flag, so the reader can require it.

**Acceptance needed:** Decide whether the reader requires the flag and whether header/index integrity is in scope.

### Rolling restarts and disruptions have no data-safety gate

**References:** `deploy/helm/lake-stream/templates/en-statefulset.yaml:128`, `deploy/helm/lake-stream/values.yaml:103`.

Readiness is a TCP check, and the Extent Node PodDisruptionBudget counts pods (`maxUnavailable: 1`), not replica health. After an Extent Node stops, sealed-but-unflushed data from epochs it served can exist on only one surviving replica until a seal and flush or DR flush completes. Nothing prevents the next pod from being restarted or drained before then. A container restart that keeps the pod IP also exercises ISSUE3-001.

**Acceptance needed:** Define and verify a gate (readiness, pre-stop, or operational runbook) that waits until no stream depends on a single in-memory copy. Exercise a StatefulSet rolling update, container restarts, and node drains under write load.

### Deployment artifacts are not runtime-validated

The image has not been built, and the chart has not been rendered or installed in this review: Helm is not installed and the Docker daemon was not running. The `9e542d4` commit message reports 22/22 live integration tests and `helm lint` passing; this review did not verify that.

Configuration notes still apply: EN availability-zone and placement-group values are shared static settings, not per-node topology discovery, and version tags stay mutable unless an image digest is supplied.

**Acceptance needed:** Build and start the image. Render and validate production chart values. Verify S3, telemetry, credentials, memory settings, topology, graceful termination, and disruption behavior.

## Design tradeoffs distinguished from defects

This review did not classify the following as new defects: no WAL; loss when all in-memory replicas fail before S3 flush; duplicates or holes from an unacknowledged suffix; Memory-class eviction loss; and no replication replay. These remain operational tradeoffs that need explicit acceptance. ISSUE3-001 is different because it discards acknowledged records that survive on a replica after a single failure.

## Verification evidence

Fresh verification at `9e542d4`:

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --workspace --all-targets -- -D warnings` | Passed |
| `cargo test --workspace --lib` | 218 passed, 0 failed |

Targeted existing tests that passed within that run: `exact_budget_active_plus_standby_rollover_and_recycle_register`, `single_flight_no_lost_wakeup_on_success_failure_and_cancellation`, `arena_budget_enforced_atomically_across_primary_secondary_and_standby`, `fallback_seal_on_absent_stream_fences_delayed_forward_init_and_forward`, `fallback_seal_on_existing_secondary_fences_successor_init_and_forward`, and `rf3_fallback_seal_rejects_single_secondary_to_prevent_split_brain`. None of them cover a Primary restart or a reconciliation failure, so they do not reproduce or disprove ISSUE3-001/002.

Not run: live MySQL/S3 integration tests, newly authored reproductions, Docker build/start, Helm rendering, and peak-memory stress. Integration fixtures drop tables and must run only against explicitly disposable databases.

## Rollout gate

1. Resolve ISSUE3-001 and ISSUE3-002 with targeted regression coverage, including Primary crash-restart on the same address.
2. Address ISSUE3-003 and ISSUE3-004, or explicitly accept their recovery-time and availability impact.
3. Run the live integration suite against disposable MySQL/S3.
4. Complete Phase 2 finalization recovery, multipart lifecycle, memory, integrity, rolling-restart, and deployment acceptance checks above.
