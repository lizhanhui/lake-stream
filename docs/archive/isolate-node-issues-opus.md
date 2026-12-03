# IsolateNode / Graceful Restart Review Issues (Opus)

Scope: commits `be54a37..821aa56` on `feat/graceful-restart` (base `503d5d2`), reviewed against
`docs/design.md` §"Scheduled Decommissioning & Graceful Node Isolation" and
`docs/plan/graceful-restart.md`. Static review only (diffs and code read); test suites were not run.

## Summary

The overall structure is sound:

- `SIGTERM` self-isolates via SM while TCP ingress is still serving, so streams take the 1-RTT live-Primary seal path.
- Prepare admission is gated under `role_transition.write()` together with the epoch fence (R2-1), closing the shutdown race.
- `Draining` is excluded from placement but counted as live for Phase 2 commit, reads, `FlushExtent` and `ForwardFlushed`.
- `SealMode::PlannedEvacuation` pre-checks `RF/2 + 1` Alive peers before Phase 1, so a healthy stream is never fenced without a viable successor.

The main problems are in the two most recent commits (`30b1404`, `821aa56`) and in the shutdown time budget.

| ID | Severity | Title |
|----|----------|-------|
| ISO-1 | High | RF=3 Secondary skip leaves streams silently at 2 live copies after restart |
| ISO-2 | High | Panic Secondary skip counts other `Draining` nodes as surviving peers |
| ISO-3 | Medium | Shutdown budget can exceed `terminationGracePeriodSeconds` |
| ISO-4 | Medium | Shutdown `SealedOnly` is broader than designed and can race SM reopen |
| ISO-5 | Medium | Heartbeat `DrainEvacuation` sweep undoes the Panic Secondary skip |
| ISO-6 | Medium | Any `Draining` node disables re-expansion cluster-wide |
| ISO-7 | Low | `suspect_addrs` clearing is SM-local in multi-SM deployments |
| ISO-8 | Low | Repeated full `sm.seal` attempts while a stream is paused `SealedOnly` |
| ISO-9 | Low | Panic peer offload duplicates uploads and may pick a lagging Secondary |
| ISO-10 | Low | Extra `pick_nodes` call on every planned evacuation |
| ISO-11 | Low | Doc drift in `design.md` |

---

## High

### ISO-1: RF=3 Secondary skip leaves streams silently at 2 live copies after restart

**Where:** `components/stream-manager/src/isolate.rs:335-369` (added in `821aa56`),
`components/stream-manager/src/heartbeat_checker.rs:300-343`.

**What:** In `IsolateMode::Panic`, if the target is a Secondary on an RF>=3 stream, the Primary is alive,
the remaining replicas meet quorum, and `cluster_alive_nodes < configured_rf`, the epoch is left intact.

When the node restarts, it reconnects with a new `incarnation_id`. Its replica row in the current epoch
now fails the incarnation match and becomes `is_alive = false`. The stream runs on 2 live copies with no repair path:

- Failure sweep: `primary_alive && alive_count (2) >= epoch_quorum (2)`, so the stream is treated as healthy.
- Re-expansion: gated on `replicas.len() < configured_rf`, which counts replica rows (still 3), so it never triggers.

**Impact:** After a routine rolling restart of an RF=3 cluster with N=RF, every skipped stream stays one failure
away from losing write quorum until an unrelated event bumps its epoch. Records acknowledged by
Primary + the restarted Secondary may exist only on the Primary until the third replica catches up.

**Suggested fix:** Drive re-expansion from live copies (`alive_count < configured_rf`) rather than
replica-row count. Alternatively, on `Connect` with a new incarnation, schedule a re-expansion for epochs
whose replica rows reference the stale incarnation.

### ISO-2: Panic Secondary skip counts other `Draining` nodes as surviving peers

**Where:** `components/stream-manager/src/isolate.rs:349-359`.

**What:** The skip uses `get_replicas_with_liveness`, where `is_alive` is true for both `Alive` and `Draining` nodes.

**Scenario:** Two of three RF=3 nodes are drained concurrently (overlapping rolling restarts, or Spot reclaim
of 2/3 nodes). Each draining Secondary sees the other draining Secondary as a surviving peer, meets
`remaining_alive >= quorum`, and skips. Both nodes then leave. The Primary is left alone: no evacuation happened,
and no in-place `SealedOnly` seal/flush ran. Unflushed data exists only in the Primary's RAM.

**Suggested fix:** Use `get_replicas_with_node_state` and require `NodeState::Alive`
(plus incarnation match) for the peers counted in `remaining_alive` and `primary_alive`.

---

## Medium

### ISO-3: Shutdown budget can exceed `terminationGracePeriodSeconds`

**Where:** `components/extent-node/src/lib.rs:440-450`, `components/extent-node/src/s3_flusher.rs:160-225`,
`deploy/helm/lake-stream/values.yaml`.

**What:** `enqueue_all_authorized_flushes_for_shutdown(flush_deadline)` can block for up to
`shutdown_flush_timeout` (120s in Helm) when `flush_tx` is full, which is exactly when S3 is slow. After it
returns, `flusher_shutdown_tx` is signalled and `s3_flusher` starts a new drain deadline of another
`shutdown_flush_timeout`.

Worst case is roughly 15s isolate + 2s commit wait + 5s update delivery + 120s enqueue + 120s drain ≈ 262s,
against `terminationGracePeriodSeconds: 180`. Kubernetes would SIGKILL the process mid-upload.

**Suggested fix:** Use one shared deadline across the enqueue and drain phases, e.g. signal the flusher
shutdown with an absolute deadline, or start the flusher drain deadline before the enqueue step.
Update the Helm comment to match.

### ISO-4: Shutdown `SealedOnly` is broader than designed and can race SM reopen

**Where:** `components/extent-node/src/store/shutdown.rs:205-330`,
`components/stream-manager/src/metadata.rs:935-1100` (`bump_epoch_and_seal_allocate_inner` Steps 2a/3b),
`components/stream-manager/src/metadata.rs` `record_extent_flushed`.

**What (scope):** The design says this fallback is only for RF>=2 Primaries with fewer peers than quorum
(e.g. N=2, RF=2). The code seals every remaining unfenced RF>=2 S3 Primary active extent with no peer check.
That includes streams left behind because the SM 5s pass budget ran out on a dense node, or because SM was
unreachable.

**What (race):** If secondary watermarks are still pending after the 500ms wait, the Primary seals at its
quorum-committed offset X, while a Secondary may already hold records up to Y > X. The local epoch is not fenced,
and the MySQL tail stays `Sealed` (not `Flushed`) until upload completes, so a later SM reopen re-probes
Secondaries and may resolve Y:

- Upload lands first (row `Flushed` at X): Step 2a keeps `clamped_end = Y` (since Y > X). Step 3b cannot update
  a `Flushed` row. Offsets [X, Y) end up covered by no extent.
- Bump lands first (row clamped to Y): the Primary's `UpdateExtentFlushed` at X is rejected as a range mismatch.
  The extent waits for the 300s staleness scan.

**Impact:** No loss of acknowledged data ([X, Y) was never ACKed), but possible offset holes or delayed
S3 durability.

**Suggested fix:** Either:
- treat a shutdown-reported `SealedOnly` offset as authoritative on reopen (as the `Flushed` fast path in
  `seal_and_advance_epoch_with_mode` already does), e.g. record it in MySQL via `UpdateExtentSealed`
  and skip Phase 1 for a `Sealed` tail with no successor; or
- limit this fallback to streams that are actually under quorum, and have the Primary send `ForwardChecksum` plus
  a seal at X to Secondaries before exit so they cannot report Y.

### ISO-5: Heartbeat `DrainEvacuation` sweep undoes the Panic Secondary skip

**Where:** `components/stream-manager/src/heartbeat_checker.rs:320`.

**What:** Between `isolate_self` and `Disconnect`, the node is `Draining`. Any heartbeat tick in that window
picks up streams with a replica on it and evacuates them via `seal_and_advance_epoch_planned`. This includes
exactly the RF>=3 Secondary streams that `821aa56` deliberately skipped. The "0 epoch bumps on RF=3 Secondary
stop" result therefore depends on timing.

**Suggested fix:** Put the skip rule in one shared predicate used by both `evacuate_active_streams_pass` and the
heartbeat `DrainEvacuation` sweep.

### ISO-6: Any `Draining` node disables re-expansion cluster-wide

**Where:** `components/stream-manager/src/heartbeat_checker.rs:242, 340`.

**What:** `ReexpandDegraded` requires `!has_draining_nodes`. A node left isolated with `lsctl isolate` for
long maintenance keeps every degraded epoch in the cluster below configured RF for the whole duration.

**Suggested fix:** Exclude only the draining node(s) from re-expansion placement (already true via
`get_alive_nodes`) instead of blocking re-expansion globally. Or add a time limit after which re-expansion
resumes despite a draining node.

---

## Low

### ISO-7: `suspect_addrs` clearing is SM-local in multi-SM deployments

**Where:** `components/stream-manager/src/store.rs:826-835, 868-873`.

`node_id_to_addr` is populated only from `Connect` frames handled by this SM instance. The leader SM, which runs
`heartbeat_checker`, may never receive that node's `Connect` or heartbeats, so it can never clear the suspect
mark early. A node marked suspect by the leader then blocks re-expansion for the full 60s TTL. Consider falling
back to a DB lookup of `addr` on heartbeat, or using `node.last_heartbeat` freshness instead of local state.

### ISO-8: Repeated full `sm.seal` attempts while a stream is paused `SealedOnly`

**Where:** `components/client/src/lib.rs` (`ClusterClient::append` / `append_batch`, `MAX_ATTEMPTS = 5`).

In the N=2, RF=2 `SealedOnly` state (writes paused until quorum returns), each client retry calls `sm.seal`,
which runs a full Phase 1 + allocation attempt that fails. With many producers this is up to 5 SM seal round trips
per append. Consider a cheap SM-side "paused / awaiting quorum" error the client can back off on.

### ISO-9: Panic peer offload duplicates uploads and may pick a lagging Secondary

**Where:** `components/stream-manager/src/isolate.rs:524-546`.

For every evacuated extent where the target was Primary, Phase 2 commit already makes the Primary upload it, and
the offload also sends `FlushExtent` to one Secondary. That doubles S3 PUT traffic during drains. The Secondary is
the first strictly-`Alive` one, with no check that it holds the full `[start, end)` range. For RF=3 it may be the
lagging replica (CARBON-016 path). Low risk because the Primary's own upload still covers it, but consider sending
the offload only when the Primary's upload has not completed within a short delay.

### ISO-10: Extra `pick_nodes` call on every planned evacuation

**Where:** `components/stream-manager/src/store.rs` (`seal_and_advance_epoch_with_mode`, `planned_candidates`).

`PlannedEvacuation` always runs `allocator.pick_nodes` (load-aware scoring plus metrics queries) before Phase 1,
even though the result is only a fallback. Under 16-way isolate batches this doubles allocator DB load.
A cheaper count check, or lazily calling `pick_nodes` only on fallback, would do.

### ISO-11: Doc drift in `design.md`

**Where:** `docs/design.md` §"Scheduled Decommissioning & Graceful Node Isolation".

- It says Panic "evacuates all quorum-eligible streams identically". It does not describe the RF>=3 Secondary
  skip added in `821aa56`.
- `suspect_addrs` and the 150ms TCP reachability probe gating `ReexpandDegraded` are not documented.
- The `SIGTERM` `SealedOnly` fallback is described as under-quorum only, which the code does not enforce (see ISO-4).

---

## Recommended order

1. ISO-1 and ISO-2 before merge. Both come from `821aa56`: the stream keeps write quorum but runs with less
   redundancy than RF, so nothing shows a problem until the next failure.
2. ISO-3 (deployment safety) and ISO-4 (offset holes / delayed flush).
3. ISO-5 and ISO-6 together, since both concern the heartbeat sweep's view of draining nodes.
4. Low items as follow-ups.
