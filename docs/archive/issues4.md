# Open issues after third remediation review

## Scope and verdict

Reviewed changes: `9e542d4..3b82ed0`, plus a fresh review of the reworked seal resolution, epoch-bump transaction, metadata ranges, and read routing at `3b82ed0`. Review basis: `docs/design.md` and the implementation. See `docs/issues.md`, `docs/issues2.md`, and `docs/issues3.md` for earlier findings.

Release scope: fresh installations only. Backward compatibility with earlier development schemas is not required.

**Verdict: not ready for production rollout.** The ISSUE3 findings are addressed, but one P0 metadata/offset-correctness defect is open.

Findings below come from source inspection of complete failure paths. They have not been reproduced with new regression tests or fault injection. No implementation changes were made during this review. Source references refer to `3b82ed0`.

Severity: P0 = write-correctness blocker; P1 = production blocker affecting availability, durability, security, or resource safety; P2 = additional integrity or operational concern.

## Status of `docs/issues3.md` findings

| Finding | Status at `3b82ed0` |
| --- | --- |
| ISSUE3-001 — restarted Primary truncates acknowledged writes | Fixed. `SealExtentNodeResp` carries `has_primary_state`; an RF>=2 Primary reply without it is rejected and the seal falls back to Secondaries. Extent Nodes send a per-process `incarnation_id` on `Connect`, which is snapshotted into `stream_replica.node_incarnation`, so an in-place restart is detected before heartbeat expiry. Recovery DR-flushes every sealed extent of the epoch. |
| ISSUE3-002 — ignored reconciliation errors | Fixed for the reported path. Reconciliation runs inside `bump_epoch_and_seal_allocate`'s transaction, so a database error rolls back the epoch bump. A related range-consistency gap remains as ISSUE4-001. |
| ISSUE3-003 — serial failover outlives lease | Addressed. Failover runs in batches of 16, renews the lease between batches, and stops when leadership is lost. Residual concern in ISSUE4-004. |
| ISSUE3-004 — Primary probe timeout diverges from design | Addressed. Single 100 ms Primary probe; the fallback seals Secondaries only. Side effects in ISSUE4-002 and ISSUE4-003. |
| Integrity: optional chunk CRC | Fixed. `S3ReadCache::load_chunk` rejects objects without `S3_FLAG_CHUNK_CRC32`; a regression test covers a cleared flags field. |

## ISSUE4-001 — P0: fallback seal can start the successor below already-recorded offsets

**References:** `components/stream-manager/src/store.rs:985`, `components/stream-manager/src/metadata.rs:467`, `components/stream-manager/src/metadata.rs:588`, `components/stream-manager/src/metadata.rs:604`, `components/stream-manager/src/metadata.rs:645`, `components/stream-manager/src/metadata.rs:1053`, `components/stream-manager/src/metadata.rs:1540`, `components/client/src/lib.rs:1474`, `components/extent-node/src/s3_flusher.rs:556`.

The Secondary-quorum fallback can resolve a seal point that is lower than an extent the Primary already sealed autonomously and reported to the Stream Manager. The epoch bump does not reconcile the already-recorded rows against that lower seal point:

- Step 2b reconciliation uses `GREATEST(end_offset, VALUES(end_offset))`, so it can never lower a recorded range.
- Step 3 updates the target extent only while it is Active.
- Remaining Active rows of the old epoch are sealed without touching `end_offset`.
- The successor always starts at the resolved seal point.

Failure scenario with RF=2:

1. The Primary fills E1 and rolls over autonomously. It seals E1 at its local end S1 and sends `UpdateExtentSealed`. MySQL records E1 as Sealed `[s, S1)` and E2 as Active.
2. The forwards for E1's tail `[C1, S1)` are still queued and unacknowledged.
3. Before the Secondary receives them, the Primary crashes, restarts, or simply takes longer than 100 ms to answer the Phase 1 probe.
4. The fallback seals the Secondary, which still has E1 active and reports `(E1, C1)`. The seal point is C1 < S1.
5. The bump leaves E1 at `[s, S1)` (it is not Active) and seals E2 without changing its range. The successor starts at C1.
6. Metadata now contains E1 `[s, S1)` and the successor `[C1, ...)`, which overlap. `seek_extent` returns the lowest matching `extent_id`, and `ClusterClient::read` routes through seek.

Impact:

- Acknowledged records written to the successor at offsets C1..S1 cannot be read by offset. Readers are routed to E1 instead and get E1's unacknowledged records, from S3 if the Primary already flushed E1 canonically, or a short read from the Secondary.
- For S3 streams, the immediate and periodic DR flushes request E1 up to S1. The Secondary only holds up to C1, so its upload is always partial and never marks E1 Flushed. The staleness scan then retries that partial upload indefinitely.

The design accepts holes from an unacknowledged suffix. It does not accept overlapping extent ranges or shadowing acknowledged records. The defect predates `3b82ed0` for a dead Primary. Since `3b82ed0`, a live Primary that is slower than 100 ms and a restarted Primary also take this path, so no crash is required.

**Required remediation:** Keep extent ranges disjoint and monotonic within the bump transaction. For example, start the successor at no less than the highest recorded `end_offset` of the stream's Sealed/Flushed rows, and lower Sealed (not yet Flushed) old-epoch rows above the resolved seal point to authoritative ranges, so that DR flushes can complete canonically. The result is an accepted hole rather than offset reuse.

**Acceptance criteria:** Deterministic tests for RF=2 and RF=3, for both storage classes:

- The Primary rolls E1 to E2, and `UpdateExtentSealed` is recorded.
- The forwards for E1's tail are delayed or dropped.
- The seal is driven with (a) a killed Primary, (b) a restarted Primary, and (c) a Primary whose Prepare reply is delayed beyond 100 ms.

Verify that extent ranges never overlap after any seal, that every acknowledged successor record is readable by offset through seek/read, and, for S3 streams, that every sealed extent eventually reaches Flushed with no perpetual partial uploads. Add a metadata invariant check (disjoint, monotonic ranges per stream) to the integration suite.

## ISSUE4-002 — P2: no Primary retry when the Secondary quorum is unavailable

**References:** `components/stream-manager/src/store.rs:23`, `components/stream-manager/src/store.rs:880`, `components/stream-manager/src/store.rs:985`, `components/stream-manager/src/heartbeat_checker.rs:210`.

After the 100 ms probe, the fallback seals Secondaries only. If the Secondary quorum cannot be formed (for example, RF=2 with the Secondary dead), the seal fails even when the Primary is alive and holds valid state but answers in more than 100 ms. Heartbeat-checker failover and client seals then fail on every attempt until a probe completes within 100 ms, and the stream cannot accept writes in the meantime. Before `3b82ed0`, the fallback also sealed the Primary with full RPC timeouts, so this case is a regression.

**Required remediation:** When the Secondary quorum is unavailable, retry the Primary with the normal RPC timeout, and still require `has_primary_state`.

**Acceptance criteria:** RF=2 with the Secondary dead and the Primary's Prepare reply delayed beyond 100 ms. Verify that the seal succeeds at the Primary's frontier and that writes resume.

## ISSUE4-003 — P2: a slow live Primary is treated as having lost state

**References:** `components/stream-manager/src/store.rs:1007`, `components/stream-manager/src/store.rs:1574`.

Any fallback sets `primary_lost_state = true`, including a probe timeout against a live Primary. For S3 streams this sends `FlushExtent` to every old replica for every Sealed extent of the epoch, so all replicas upload redundantly. It also routes these seals through ISSUE4-001.

**Required remediation:** Distinguish "timed out" from "replied without Primary state" (or "unreachable and node not Alive"), and limit the immediate all-replica DR flush to the latter cases.

**Acceptance criteria:** Delay a live Primary's Prepare reply beyond 100 ms. Verify that no redundant all-replica DR flush is issued, and that the Primary's normal flush still completes.

## ISSUE4-004 — P2: leadership is rechecked only between failover batches

**References:** `components/stream-manager/src/heartbeat_checker.rs:206`, `components/stream-manager/src/heartbeat_checker.rs:210`.

The lease is renewed between batches of 16 concurrent failovers. A batch's duration is bounded by per-stream Secondary seal RPCs (0.5 s connect, 2 s request), MySQL transactions, and `RegisterExtent`. A slow batch can therefore outlast the remaining lease, and in-flight failovers keep running after leadership is lost. Epoch CAS keeps metadata safe, but two Stream Managers can still overlap. Recovery time after a large node failure has not been measured.

**Acceptance needed:** Kill an Extent Node that hosts a representative number of streams. Measure the time to full recovery and the batch durations, and verify that only one Stream Manager runs failover at a time.

## Open acceptance and operational gaps

These are carried over from `docs/issues3.md` or were identified during this review. They are not additional proven P0/P1 defects.

### Documentation drift

`docs/design.md:35` still says the fallback "seals all replicas concurrently". Neither `docs/design.md` nor `docs/frame-format.md` describes `has_primary_state`, `incarnation_id`/`node_incarnation`, Secondary-only fallback, or incarnation-based restart detection.

**Acceptance needed:** Update both documents to match the protocol and seal behavior.

### Interrupted Phase 2 seal completion is not independently retried

**References:** `components/stream-manager/src/store.rs:1193`.

Phase 2 Commit tasks are still detached and best-effort. Readiness repair re-drives them only while the successor is unready.

**Acceptance needed:** Crash the Stream Manager after successor readiness but before Phase 2 completes, and inject transient Commit failures, for both storage classes. Define how unfinished finalization is recovered.

### Multipart cleanup remains best-effort

**References:** `components/extent-node/src/s3.rs:252`.

Drop-time cleanup is a detached Tokio task that runtime shutdown can cancel.

**Acceptance needed:** Configure and document an `AbortIncompleteMultipartUpload` bucket lifecycle rule, or demonstrate cleanup under exhausted retries, cancellation, and shutdown.

### Peak process-memory sizing remains unverified

**Acceptance needed:** Stress reachable large records, concurrent cold reads, cache retention, and simultaneous flushes. Measure peak RSS against the chart's arena cap and pod memory limit.

### S3 header and index metadata are not authenticated

Per-chunk CRC is now mandatory, but header and chunk-index metadata are not covered by it. Changed logical metadata can still alter record selection while chunk CRCs stay valid.

**Acceptance needed:** Decide whether header/index integrity is in scope.

### Rolling restarts and disruptions have no data-safety gate

**References:** `deploy/helm/lake-stream/templates/en-statefulset.yaml:128`, `deploy/helm/lake-stream/values.yaml:103`.

Readiness is a TCP check, and the Extent Node PodDisruptionBudget counts pods, not replica health. Incarnation-based detection speeds up recovery after an in-place restart, but nothing prevents the next pod from being disrupted while sealed-but-unflushed data exists on only one replica.

**Acceptance needed:** Define and verify a gate (readiness, pre-stop, or operational runbook) that waits until no stream depends on a single in-memory copy. Exercise a StatefulSet rolling update, container restarts, and node drains under write load.

### Deployment artifacts and integration suite are not validated in this review

The image has not been built, and the chart has not been rendered or installed: the Docker daemon was not running and Helm is not installed. The live MySQL/S3 integration suite, including the new `restarted_primary_same_addr_preserves_acknowledged_writes_and_fast_blackhole_seal` test, was not run because its fixtures drop tables. The `3b82ed0` commit message reports 23/23 integration tests passing; this review did not verify that.

**Acceptance needed:** Run the integration suite against disposable MySQL/S3. Build and start the image, render and validate production chart values, and verify S3, telemetry, credentials, memory settings, topology, graceful termination, and disruption behavior.

## Design tradeoffs distinguished from defects

This review did not classify the following as new defects: no WAL; loss when all in-memory replicas fail before S3 flush; duplicates or holes from an unacknowledged suffix; Memory-class eviction loss; and no replication replay. These remain operational tradeoffs that need explicit acceptance. ISSUE4-001 is different because it produces overlapping extent ranges that shadow acknowledged records, not just holes.

## Verification evidence

Fresh verification at `3b82ed0`:

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --workspace --all-targets -- -D warnings` | Passed |
| `cargo test --workspace --lib` | 219 passed, 0 failed |

New or relevant unit tests that passed within that run: `seal_resp_reports_has_primary_state_accurately`, `corrupted_stored_chunk_is_rejected_by_per_chunk_crc32` (now including a cleared CRC flag), `single_flight_no_lost_wakeup_on_success_failure_and_cancellation`, and `exact_budget_active_plus_standby_rollover_and_recycle_register`. None of them cover a fallback seal below an autonomously recorded extent, so they do not reproduce or disprove ISSUE4-001.

Not run: live MySQL/S3 integration tests, newly authored reproductions, Docker build/start, Helm rendering, and peak-memory stress.

## Rollout gate

1. Resolve ISSUE4-001 with deterministic regression coverage and a per-stream metadata range invariant check.
2. Resolve ISSUE4-002, and address ISSUE4-003 and ISSUE4-004 or explicitly accept their impact.
3. Run the live integration suite against disposable MySQL/S3.
4. Update `docs/design.md` and `docs/frame-format.md`.
5. Complete Phase 2 finalization recovery, multipart lifecycle, memory, rolling-restart, and deployment acceptance checks above.
