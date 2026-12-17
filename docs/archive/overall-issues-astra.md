# lake-stream production readiness issues — Astra

**Reviewed:** 2026-12-17 · `develop` at `e4b2037` · `stream-manager`, `extent-node`, and `client` against [the project design](design.md).

**Decision: Hold production rollout.** Five additional regression checks reproduced failures. Three more findings come from code inspection, and one deployment blocker applies to JournalS3 on the supplied Helm chart. This assessment assumes a fresh deployment, not an upgrade across the storage-class renumbering and migration changes.

## Reproduced failures

### 01 · P1 · Extent Node marks an extent flushed before Stream Manager acknowledges it

**Source:** `components/extent-node/src/s3_flusher.rs:690–738`, `components/extent-node/src/stream_manager_client/updates.rs:386–417`, `components/extent-node/src/store/seal.rs:445–469`, `components/stream-manager/src/store/extent_updates_and_flush.rs:350–384`.

**Reproduction:** Upload a sealed extent successfully with a mock uploader. Leave the metadata update unread in its channel. The local extent already reports `is_flushed() == true`, although no manager has processed the notification.

The flusher waits for a channel send, ignores its result, marks the extent evictable and releases its journal pin. The separate RPC task retries in memory. If the uploader exits before the metadata commit, the object can exist without an authoritative cold-read key. The stale scan depends on live replicas, which may not exist after an RF1 restart. The test confirmed early marking, not permanent data loss.

**Fix and acceptance test:** Separate uploaded from metadata-confirmed state. Retain pins and retry information until a matching `UpdateExtentAck` or authoritative reconciliation confirms the object. Crash after PUT but before ACK at RF1 and RF3; verify discovery, cold reads and eventual reclamation.

### 02 · P1 · Client retries the failed manager instead of a healthy peer

**Source:** `components/client/src/cluster/mod.rs:123–159`, `components/client/src/cluster/admin.rs:70–104`.

**Reproduction:** Configure two loopback managers. The first accepts TCP and closes after receiving the RPC. The second answers `describe_stream()` successfully when used alone. With both configured in that order, the call returns a network error. Clearing the cached connection restarts selection at the first address.

**Fix and acceptance test:** Rotate past a failed endpoint, invalidate only the failed connection, and share a retry deadline. Test immediate disconnect and a silent first manager with a healthy second manager.

### 03 · P1 · Readiness accepts an immutable predecessor

**Source:** `components/client/src/cluster/mod.rs:263–295,312–357`, `components/client/src/stream_client/admin.rs:554–586`, `components/stream-manager/src/metadata/raft/queries.rs:1131–1157`, `components/stream-manager/src/metadata/mysql/discovery.rs:95–116`.

**Reproduction:** Return only immutable extent 9 at epoch 1, with a live historical primary. `ClusterClient::wait_stream_ready_with_timeout()` immediately returns that extent and primary as ready. Both metadata backends filter out pending epochs, so this response is possible while the successor is still registering.

**Fix and acceptance test:** Separate historical discovery from write readiness. Require a mutable extent and an eligible live primary instead of falling back to `extents.first()`. Delay successor registration with each metadata backend and verify the client waits for the new writable epoch.

### 04 · P2 · Readiness timeout does not bound the whole operation

**Source:** `components/client/src/cluster/mod.rs:312–360`, `components/client/src/stream_client/admin.rs:554–588`, `components/client/src/stream_client/mod.rs:474–478,505–506,537–555`.

**Reproduction:** Connect to a silent manager and request a 30 ms readiness timeout. The call was still pending at the outer 300 ms deadline. The loop checks elapsed time only after the RPC and possible retry. The transport response timer also starts after waiting for writer-channel capacity.

**Fix and acceptance test:** Share an absolute deadline across connection, enqueue, response, retry and backoff. Verify the deadline with both a silent peer and a full writer queue.

### 05 · P2 · Cancelled requests leave pending waiters on a live socket

**Source:** `components/client/src/stream_client/mod.rs:457–486,505–533`, `components/client/src/cluster/read.rs:318–360`.

**Reproduction:** Externally cancel five `describe_stream()` calls after 12 ms each on a silent connection with a 100 ms internal timeout. After another 150 ms, five waiters remained instead of zero. Dropping the future bypasses internal timeout cleanup. A winning hedged read can also cancel the losing request.

**Fix and acceptance test:** Register waiters with cancellation-safe cleanup that handles queued and coalesced requests. Verify the pending count returns to baseline during repeated cancellations without disconnecting the socket.

## Findings from code inspection

### 06 · P1 · Pending epoch replacement ignores JournalS3 placement requirements

**Source:** `components/stream-manager/src/store/epoch_reconciler.rs:870–954`, `components/stream-manager/src/store/startup_and_register.rs:389–416`, `components/stream-manager/src/allocator.rs:245–257`, `components/extent-node/src/store/register.rs:268–275`.

A dead, draining or suspect replica can trigger replacement of an unready epoch. The replacement code reads the stream row but calls `pick_nodes_excluding()`, which defaults to `StorageClass::S3`. A RAM-only node can be persisted as primary and then reject JournalS3 registration. This path is separate from the previously corrected planned-evacuation path.

**Fix and acceptance test:** Pass `stream_row.storage_class` to `pick_nodes_excluding_for_storage_class()` before committing the placement. Test with one journal-capable node and lighter RAM-only nodes, then with no eligible primary. The latter case must not commit an unusable placement.

### 07 · P1 · Journal recovery reconciliation can stop after a transient manager error

**Source:** `components/extent-node/src/lib.rs:276,344`, `components/extent-node/src/store/journal_replay.rs:459–585`, `components/extent-node/src/stream/lifecycle_and_seal.rs:67–80`.

The startup task makes a finite number of connection attempts, then uses one connection for all recovered streams. A failed description is logged without rescheduling the item. The ordinary upload sweep only handles authorized extents. It cannot redo a missing metadata lookup for older immutable extents or extents the manager has already marked flushed. An unresolved pin can eventually block the journal tail.

**Fix and acceptance test:** Retry unresolved items across reconnects with bounded backoff. Track the oldest unresolved pin. Keep managers unavailable throughout startup, then restore them and verify uploads and reclamation resume without restarting the Extent Node.

### 08 · P1 · An impaired journal remains advertised as usable

**Source:** `components/extent-node/src/store/mod.rs:661–670`, `components/extent-node/src/stream_manager_client.rs:134,390`, `components/extent-node/src/store/register.rs:268–275`.

A fatal journal error fails pending acknowledgments, but the registration record captures journal presence rather than current health. A node that still sends heartbeats can remain eligible for placements that its own registration handler will reject.

**Fix and acceptance test:** Withdraw journal-primary eligibility on impairment and initiate reassignment for affected streams. Simulate a disk failure with a healthy network and verify that new placements avoid the impaired node and existing streams recover.

### 09 · Deployment blocker · The supplied Helm chart does not persist the journal

**Source:** `deploy/helm/lake-stream/templates/configmap-en.yaml:81–85`, `deploy/helm/lake-stream/templates/en-statefulset.yaml:131–133,169–173`, `deploy/helm/lake-stream/values.yaml:121–127`.

The chart exposes a journal path, but the Extent Node StatefulSet mounts only configuration. A journal on the container filesystem does not survive pod replacement. This finding applies to JournalS3 deployments using the supplied chart without separately provisioned persistent storage.

**Fix and acceptance test:** Provision stable per-node storage and validate the journal mount before advertising capability. Replace and reschedule a pod, verify the expected volume is attached, and recover acknowledged records that have not yet reached object storage.

## API guarantees to clarify

- **Read consistency:** `components/client/src/cluster/read.rs:130–141,165–188,264–276` allows ordinary reads to accept a nonempty active secondary response. `components/extent-node/src/store/read.rs:69–115` uses the secondary's local frontier, not the primary's quorum or journal watermark. Document the distinction from `read_extent_bounded()` and test a stalled journal with an up-to-date secondary.
- **Append delivery:** `components/client/src/cluster/append.rs:70–154` retries network failures, while `components/client/src/stream_client/data.rs:98` uses `EntrySequence::NONE` for ordinary appends. A lost response after commit can yield duplicate records. Document at-least-once delivery or require stable producer sequences for deduplication. Test a dropped acknowledgment after commit.

## Verification and release criteria

At `e4b2037`, all 301 selected existing tests passed: 48 Stream Manager, 228 Extent Node, 7 client, 12 journal, 5 JournalS3 integration and 1 three-manager Raft integration. The five additional checks for issues 01–05 failed in an isolated checkout. These checks were not committed. The environment was Linux 5.4.241 with FlatBuffers 25.2.10.

Before rollout:

1. Add regression coverage for all nine findings and rerun the existing suites.
2. Exercise the intended metadata backend and real object storage under manager outages, disk failures and ring pressure. Live MySQL and external S3 were not tested in this review.
3. Verify acknowledged IDs and payloads against an independent durable ledger after process and host loss. The RF3 test in `tests/journal_s3_durability.rs:323–392` aborts Extent Node tasks, preserves files, keeps the manager running and explicitly requests sealing. This does not prove automatic full-cluster recovery or protection against permanent loss of the only journal disk.
4. Run sustained target load and measure p99 latency, recovery time, memory, pending RPCs, unflushed age and ring usage. Require recovery without manual seals, indefinitely pinned extents or growing queues. Kubernetes rescheduling, physical power interruption and production-scale soak testing remain unverified.
