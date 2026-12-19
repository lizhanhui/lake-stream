# Lake Stream production readiness: recovery review

**18 December 2026 — Local recovery passed. Production sign-off remains open.**

The review covered `docs/testing/`, `scripts/test_harness/`, the failover and chaos benchmarks, and local integration tests. The tests used embedded Raft, local journal files and a `file://` object store. No remote workloads or destructive cluster experiments were run. These results do not establish behavior under physical host power loss, permanent journal disk loss or a recovery-time SLA.

## Recovery with incomplete replica sets

The distributed [JournalS3 cases J1–J3](../testing/sla.md#6-journals3-rpo--0-suite-j1j3) deliberately avoid rollover and wait for every node to return. Two additional RF=3 tests in `tests/journal_s3_durability.rs` attempt to seal before the final replica returns. Both withhold rollover notifications: StreamManager knows only E1, but clients have received 37 acknowledgments spanning E1–E3.

| Replicas available after the outage | Required and observed outcome |
|---|---|
| Journal primary and one empty secondary | Seal refused. An unreachable secondary is not an affirmative `UnknownStream` response. |
| Both empty secondaries, journal primary offline | Seal refused. The manager cannot truncate to its stale E1 metadata. |
| Last replica returns, in either order | Recovery succeeds. Reads by object key match all 37 offsets and payloads. The next append uses E4 at offset 37. |

Both partial-restart cases wait for fresh, journal-enabled node incarnations. Each refusal must leave the epoch, extent ID, mutable state, tail offset and empty object store unchanged. A fresh read cache prevents replayed RAM from masking a missing upload.

## Evidence required for a pass

- **JournalS3 SLA:** Require the configured replication factor and storage class, three streams, 384 pre-outage ACKs, 15 post-recovery appends and 399 verified ACKs. Require zero missing ACKs, corruption and gaps. The benchmark checks each stream's flush; the harness also requires `sealed >= flushed >= 3`.
- **[Chaos verification](../testing/chaos-testing.md):** Require nonempty metadata and a positive unique ACK count matching both sides of `verified_acked`. Reject missing integrity counters, duplicate summaries, conflicting verdicts, gaps, corruption, missing ACKs and conflicting payloads at the same acknowledged offset. K1 and R1 must report successful live reads with records. Flush counts alone do not prove that cold objects are readable.

## Local verification

Run from the repository root on Linux with `io_uring` and direct I/O support.

| Command | Review result |
|---|---|
| `cargo test --locked --test journal_s3_durability` | 8/8 passed in three consecutive full runs |
| `cargo test --locked --test stream_force_seal_repair` | 6/6 passed |
| `python3 -B -m unittest discover -s scripts/test_harness/tests` | 29/29 passed |

The Python suite includes synthetic benchmark output and dry runs. These checks validate the harness, not a live cluster.

## Next production-readiness scenarios

All eight IDs are selectable through `scripts/run_cluster_tests.py run --suite readiness --cases ...`. See the [Linux farm runbook](../testing/readiness.md) for inventory, prerequisites, safety controls and evidence. P0 covers data safety and recovery correctness. P1 covers sustained load and upgrades. **Implementation is not release sign-off:** retain passing results from the candidate on the dedicated farm before checking off these cases.

### P0 — Durability and recovery correctness

| ID | Scenario and fault timing | Pass criteria |
|---|---|---|
| P0-1 | **Second power outage during recovery.** Replay the journal, hold the S3 upload, and confirm the manager committed the seal. Stop all ExtentNodes again before the extent becomes `Flushed`. Restart on the same journals and restore uploads. | Every ACKed payload is readable by object key at its original offset. The successor does not reuse offsets, journal space is reclaimed, and no manual force repair is needed. |
| P0-2 | **S3 outage near journal capacity.** Pin the oldest extent with a quiet stream. Stop uploads and keep writing to a hot stream until the ring cannot safely accept another batch. Restore S3 and continue through wraparound. | Backpressure or `RingFull` prevents overwriting any pinned data. Both streams retain every ACKed record. Flush and reclamation resume, and new appends succeed. |
| P0-3 | **Raft leader election during sealing.** With unreported extents, change leaders before the seal commits. Repeat after commit but before the client receives a reply. Retry using the original epoch. | Both timings converge on one committed successor at the recovered end offset. No predecessor is missing or duplicated, and the original epoch cannot accept new writes. |
| P0-4 | **Primary journal I/O failure.** Inject a failed journal write during active RF=1 and RF=3 appends. For RF=3, let the secondary quorum acknowledge before the local write fails. | No append that lacks local durability receives a success ACK from that primary. Earlier ACKs survive restart. Secondary quorum alone must not advance the JournalS3 ACK boundary. |
| P0-5 | **Concurrent client seals.** Release multiple clients together against the same recovering stream and epoch. Retry timed-out requests after one client succeeds. | Exactly one successor becomes `Ready`. Any skipped placements must be `Superseded` at the same offset. Retries cannot advance the epoch again. The next append starts at the recovered tail, and no ACKed range is lost. |

### P1 — Sustained operation and compatibility

| ID | Scenario and workload | Pass criteria |
|---|---|---|
| P1-1 | **Prolonged S3 latency and intermittent outages.** Alternate slow uploads, failed uploads and healthy intervals under steady writes, then restore normal service. | Memory stays within the agreed budget. Backpressure bounds pending work, and the upload backlog drains within the agreed recovery window. Journal reclamation resumes. |
| P1-2 | **Skewed multi-stream failover.** Use the [stream-density workload](../testing/stream-density.md) with hot, warm and quiet streams. Fail over a busy primary while tracking progress per stream. | Every active stream resumes within the agreed limit, including low-volume streams. Quiet-stream data remains readable. Backlog returns to baseline, and per-class latency and error rates meet the release targets. |
| P1-3 | **Rolling upgrade with active JournalS3 streams.** Move one node at a time from the supported previous release to the candidate. Keep idempotent producers and readers active across primary changes and retry in-flight batches. | Mixed-version replicas can recover existing data. Offsets stay continuous, producer sequence state survives handoff, and retries do not duplicate committed records. |

### Evidence to retain

Before each run, record the build versions, metadata backend, RF, workload, fault trigger, recovery deadline and resource limits. Confirm the fault occurred in the intended window; otherwise mark the run inconclusive. Preserve client ACKs independently of the cluster and compare stream IDs, offsets and payloads against cold reads after recovery. Keep the epoch and extent history, journal occupancy, upload backlog and per-stream progress alongside the verdict.

## Remaining release checks

- [ ] **Distributed recovery:** Run J1–J3 against both MySQL and Raft with the candidate build and remote object storage. Reproduce both staggered restarts separately on an isolated cluster. Retain per-stream offset ranges, object checks and fresh incarnation evidence.
- [ ] **Durability and recovery:** Record passing evidence for P0-1 through P0-5, including both Raft election timings and both journal I/O replication factors.
- [ ] **Sustained operation and upgrades:** Record workload limits, version pairs and results for P1-1 through P1-3.
- [ ] **Capacity:** Compare sustained mixed traffic and skewed stream density against the release baseline. Check tail latency, throughput, errors and memory. Inspect raw counts: the density gate permits partial stream creation, and the pipeline gate does not require zero errors.
- [ ] **CI hygiene:** Replace hardcoded test credentials in the Rust workflow with scoped test credentials supplied through the environment.
