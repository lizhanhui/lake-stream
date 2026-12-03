# Code Review: Graceful ExtentNode Decommissioning (`be54a37`)

- **Commit:** `be54a37` — "Add graceful ExtentNode decommissioning, isolation API, and lsctl CLI"
- **Branch:** `feat/graceful-restart` · 27 files, +3,773 / −116
- **Reviewed against:** `docs/plan/graceful-restart.md`, `docs/design.md` (Scheduled Decommissioning section), and the implementation, including the pre-existing code paths the feature depends on (`seal_and_advance_epoch`, EN `handle_seal` / `SealExtentNodeCommit`, `server::handler` accept loop, `s3_flusher`, Helm values).
- **Revision:** 2. This version supersedes revision 1. See "Changes from revision 1" at the end.

## Verification Performed

| Check | Result |
|-------|--------|
| `cargo check --all-targets` | Clean, no warnings |
| `cargo test -p rpc node_management` | 1/1 passed |
| `cargo test --test node_isolation_integration` (local MySQL + S3) | 4/4 passed (5.6s) |

**About evidence:** findings marked **[code-path]** come from tracing the code. They were **not** reproduced by a failing test. Each one names the test that would confirm it.

## Verdict

**Request changes before production rollout.** The core state model is sound and matches the plan. However, one shutdown race can lose acknowledged RF=1 S3 data (C1). The background sweep can also fence healthy streams that it then cannot re-place (C2). Both are reachable from normal operations (SIGTERM, isolation) and neither is covered by tests.

| Severity | Count |
|----------|-------|
| Critical | 2 |
| Important | 4 |
| Minor | 8 |

---

## Critical

### C1. RF=1 S3 data loss when Phase 2 commit has not landed before the EN closes ingress [code-path]

**Path.** `ExtentNode::stop()` (`components/extent-node/src/lib.rs:328-347`) runs these steps in order:

1. `isolate_self(timeout)`. SM runs `seal_and_advance_epoch` for each stream. **Phase 1** (`SealExtentNodePrepare`, `store/seal.rs:73+`) fences the epoch on this EN and sets `FLAG_SEAL_FLUSH_PENDING` on the sealed S3 extent (`seal.rs:170/220/259`). The S3 flush is deliberately deferred until **Phase 2** (`SealExtentNodeCommit`), which SM sends from a detached `tokio::spawn` (`spawn_seal_phase2_commits`, `stream-manager/src/store.rs:2125`).
2. Wait for `has_seal_flush_pending()` to clear, for at most **1 s**, and **only if** `isolate_self` returned `Some(res)` with `res.streams_sealed > 0`.
3. `shutdown_tx.send(())`. `server::handler::run` then calls `conn_tasks.abort_all()` (`components/server/src/handler.rs:199`), which **also drops already-established connections**, including SM's `EnClientPool` sockets. Any later Phase 2 commit to this node fails.
4. Shutdown fallback:
   - `seal_standalone_s3_active_extents_for_shutdown()` skips the stream, because `is_epoch_sealed` is already true after Phase 1 (`store/mod.rs:594`).
   - `reconcile_unflushed_extents()` only enqueues `flush_authorized_extents()` (`stream.rs:1984`). An extent that is still seal-flush-pending is **not** flush-authorized.
5. `disconnect_heartbeat()` marks the node Dead, then the process exits.

**Result.** If Phase 2 has not reached the EN before step 3, the sealed extent is never uploaded. For **RF=1** this is the only copy, so ACKed records are lost. Phase 2 can miss the window in two ways:
- `isolate_self` **times out** (default 10 s, sequential batches of 16; see I1). It returns `None`, so the wait loop is **skipped entirely**. Meanwhile SM's `isolate_node` keeps running, because the server does not cancel a request handler when the client disconnects. SM can therefore Phase-1-prepare more streams up to the moment ingress closes.
- Phase 2 for a tail batch takes longer than the 1 s wait (MySQL or SM load, retries in `deliver_seal_phase2_commits`).

For RF ≥ 2, Secondaries hold the data, and the staleness scan (`flush_staleness_threshold_ms`, default 300 s) eventually sends `FlushExtent` to all replicas. Durability then depends on that window instead of the documented fast path.

This contradicts the plan's claim that the CARBON-004 RF=1 path is retained as a fallback ("retaining the `CARBON-004` standalone `RF = 1` local-seal path as fallback if SM is unreachable"). The fallback does not apply once Phase 1 has run.

**Fix options (choose one or combine):**
- After ingress closes, treat any extent still `FLAG_SEAL_FLUSH_PENDING` on a **standalone RF=1** Primary as flush-authorized at its local sealed `end_offset`. RF=1 has no quorum, so Phase 1's local offset is authoritative. Then report it with `UpdateExtentSealed`.
- Bound the pending wait by the remaining shutdown budget (not a fixed 1 s), and run it **regardless** of whether `isolate_self` returned `Some`.
- Before closing the accept loop, have the EN refuse new `SealExtentNodePrepare` requests, so a late Phase 1 cannot fence an epoch whose Phase 2 can no longer arrive.

**Test to add:** an RF=1 S3 stream under live writes; inject a delay into SM Phase 2 (or set `shutdown_isolate_timeout_secs` shorter than the evacuation time); call `stop()`; assert every ACKed record is readable from S3.

### C2. The background drain sweep can fence a healthy stream that it cannot re-place [code-path]

`heartbeat_checker.rs:226-260` adds streams with a replica on a Draining node to the unhealthy list when `cluster_alive_nodes >= quorum`, where `quorum = replicas.len() / 2 + 1` (**the current epoch's replica count**). `seal_and_advance_epoch` then:

1. runs **Phase 1 first**, which fences `expected_epoch` on the EN (`mark_epoch_sealed`), and
2. calls `pick_nodes_excluding(RF, RF/2+1, ..)` (`store.rs:2750-2753`), which needs `RF/2+1` **based on the stream's RF**.

If the current epoch is already degraded (`replicas.len() < RF`), the sweep's guard is weaker than the allocator's requirement. Example: RF=5 degraded to 3 replicas, with 2 Alive nodes. The guard passes (2 ≥ 2), Phase 1 fences the live Primary, allocation fails ("need at least 3 alive"), and MySQL is not updated. The stream is now **unwritable**: the EN rejects appends, and every client `sm.seal` and every sweep tick repeats the failure. Before this commit, this healthy stream would never have been touched. `MAX_REPLICATION_FACTOR = 5` (`common/src/config.rs:40`), so RF 4–5 are supported configurations.

Degraded epochs are a normal result of this feature. The integration test itself asserts "RF=3 degrades to 2" after isolation.

The plan states that when peers are insufficient, "`seal_and_advance_epoch` fails safely without mutating metadata". That is true for MySQL, but **not for EN state**, because Phase 1 has already fenced the epoch. `isolate_node` avoids this with an RF-based pre-check (`store.rs:1612-1631`); the sweep does not.

**Fix:** In the sweep, use `get_stream_replication_factor` and require `alive >= RF/2 + 1`, the same check as `isolate_node`. More robustly, add a capacity pre-check inside `seal_and_advance_epoch` itself, before Phase 1, for **planned** (non-failure) seals, so neither caller can fence without a viable successor.
**Test to add:** RF=5 stream with a degraded epoch; isolate a node so that only 2 Alive nodes remain; assert the stream stays writable at the same epoch through several sweep ticks.

Note that `isolate_node`'s own pre-check uses a **one-time snapshot** of `alive_peer_count`. Two concurrent isolations (operator plus SIGTERM, or two operators) can both pass it. The fix above, a check inside `seal_and_advance_epoch`, also closes that race.

---

## Important

### I1. The synchronous `IsolateNode` RPC has no end-to-end budget, and SIGTERM depends on it

`isolate_node` (`store.rs:1591`) evacuates all streams inline, in **sequential** batches of 16. Each seal involves a Phase 1 probe (up to 100 ms when the Primary misbehaves), a MySQL transaction, and `RegisterExtent` to all new replicas. The EN caller gives it 10 s (`shutdown_isolate_timeout_secs`), and the request keeps running on SM after the EN gives up (see C1). This is the planned design ("Synchronous batched … in `IsolateNode`"), but the plan does not state a throughput target or how the timeout should be sized. Nodes that host many streams, which are exactly the important ones, are the ones that will exceed it.

**Suggestion:** Choose one:
- make evacuation asynchronous: return after `mark_node_draining` plus the first batch, then poll `DescribeNode` (`lsctl --wait` already does this);
- or measure streams/s and size the default timeout from it, and have `stop()` wait on `DescribeNode` progress instead of a single RPC.

Also, `shutdown_isolate_timeout_secs` is **not plumbed into Helm** (`deploy/helm/lake-stream/templates/configmap-en.yaml` only has `shutdown_flush_timeout_secs`), so operators cannot tune it.

### I2. `lsctl isolate --wait` reports success as soon as the node is Dead, even if data was lost

`is_node_fully_drained` (`src/bin/lsctl.rs:498-503`) returns `true` when `state == Dead`. `describe_nodes` sets `drain_safe = true` and `at_risk = 0` for Dead nodes (`metadata.rs:~2716`). If a node crashes or is force-reclaimed mid-drain, while it still holds the last copy of unflushed sealed extents, `--wait` exits 0 with `drained: true`. Scripted Spot and upgrade workflows will read that as "safe".

**Fix:** When the node is Dead, report `drained = false`, or a distinct status, unless the **cluster-level** `get_cluster_drain_safety(None)` shows nothing at risk and the node had `unflushed_sealed_s3_count == 0` at its last observation. Use a non-zero exit code for "node died before drain completed".

### I3. Planned decommissioning silently reduces the replica count

On a cluster with `N == RF` Alive nodes (the Helm default is 3 ENs; RF=3 is common), isolating one node moves every stream to a new epoch with `RF − 1` replicas (`pick_nodes_excluding(rf, quorum, ..)` accepts `quorum`). The integration test asserts this. Nothing re-expands the stream when the node returns, so a rolling restart of a 3-node cluster leaves streams at reduced redundancy until their next natural rollover or failover.

For a planned operation on critical infrastructure, this trade-off should be an **explicit decision** in the plan. Options:
- require `alive >= RF` for planned evacuation (and have `isolate` refuse, or warn loudly);
- add re-expansion of degraded epochs when capacity returns;
- at minimum, include `streams_degraded` in `IsolateNodeResult` and document the behavior in `docs/design.md`.

### I4. Test coverage misses the risky paths, and some plan items are not verified

| Plan or doc claim | Test status |
|-------------------|-------------|
| SIGTERM gives fast failover "for both `RF = 1` and `RF >= 2`" | SIGTERM test covers **RF=2 only**. No RF=1, no timeout, no SM-unreachable, no `shutdown_isolate_timeout_secs = 0` case (C1). |
| Insufficient peers lead to a safe skip | Only reached during teardown (visible in logs), never asserted (C2). |
| "crashing a `Draining` node mid-drain … triggers DR `FlushExtent`" | Crash test uses ENs **without S3** (`make_en_cfg(.., None)`) and **no streams**. Only the `Draining → Dead` state change is verified. |
| Heartbeat sweep and `repair_unready_extents` complete interrupted isolations | Not tested. |
| `ClusterClient` same-route `sm.seal` branch and read re-seek retry | Only exercised by timing in live-write tests; no deterministic test. |

Also, fixed sleeps (60 ms, 80 ms, 1 s) around isolation steps risk flakiness on CI. Prefer polling, as `wait_node_drained` already does.

---

## Minor

- **M1. `describe_nodes` cost.** It bulk-loads counts (good) but calls `get_cluster_drain_safety(Some(id))` once per non-dead node (`metadata.rs:~2719`). Each call is two grouped scans over all S3 extents. `lsctl describe extent-node` and `unisolate` therefore cost O(nodes × extents). Use a single grouped query.
- **M2. Errors are swallowed without logging:**
  - `get_active_streams_on_draining_nodes().unwrap_or_default()` (`heartbeat_checker.rs:226`)
  - `has_draining_replica(..).unwrap_or(false)` (`store.rs:2387`)
  - `if let Ok(replicas)` in the DR-flush loop of `isolate_node`

  These fail open to the existing paths, which is acceptable, but each should `warn!`.
- **M3. `isolate_self` stops at the first SM's `IsolateNodeRespError`.** It returns `None` instead of trying the remaining SMs while time remains (`stream_manager_client.rs:207+`). Connect and read errors already fall through.
- **M4. A restart clears isolation.** This is intentional per the plan (auto-rejoin on a new `incarnation_id`), but it conflicts with motivation #3 ("isolating a degraded or suspect node"): a crash-looping suspect node returns to placement without operator action. Document it, or add a sticky `admin_isolated` flag.
- **M5. `streams_failed` covers both "skipped: insufficient peers" and "seal error".** This matches the plan, but the two need different operator actions. Split them before the wire format ships.
- **M6. `unisolate` during an in-flight `isolate` evacuation.** The node returns to `Alive` while the remaining batches keep evacuating it. This is harmless but surprising; re-check the node's state between batches.
- **M7. Plan and implementation drift (docs only):**
  - The plan names the metric `sm_nodes_draining`; the implementation exports `sm_nodes_count{state="draining"}` / `sm.nodes.draining`.
  - The plan says `MAX_CONCURRENT_FAILOVERS = 16`; the implementation uses `ISOLATE_CONCURRENT_FAILOVERS`.
- **M8. `read_single_extent` retry scope.** The new re-seek retry (`client/src/lib.rs:1960`) also adds a 10 ms delay to genuine non-`Flushed` read failures. This is acceptable; a comment would help.

---

## Verified Correct (no action)

- The liveness and placement split is applied consistently. Every replica-liveness join uses `IN (Alive, Draining)`, and `get_alive_nodes()` stays `state = Alive`, so the allocator never places on a draining node.
- `register_node_with_incarnation`: the `ON DUPLICATE KEY UPDATE` ordering (`state` before `incarnation_id`) is correct and commented. The stale-addr expiry covers `Draining`.
- `update_heartbeat` keeps `Draining` on both the fast and slow paths. Revival is now limited to `Dead` rows (`self_is_dead`), and the addr-scoped `FOR UPDATE` locking is preserved (CARBON-013).
- `mark_node_draining` and `mark_node_alive_from_draining` take row locks and reject `Dead` and unknown nodes.
- `get_cluster_drain_safety`: `at_risk` counts Draining copies and `under_replicated_active` counts strictly `Alive` copies, as the plan specifies.
- Concurrent seals (isolate vs. sweep vs. client `sm.seal`) converge through `EpochAlreadyAdvanced` and `ensure_epoch_primary_ready`.
- Client same-route branch: during the `primary_ready = 0` window, `DescribeStream` filters out the unready successor (`primary_ready = 1` in `describe_stream_extents`), so `sm.seal(old_epoch)` takes the `expected < current` readiness path and does not cause a spurious epoch bump.
- `lsctl isolate --wait` exits non-zero on timeout. The Dockerfile builds and ships `lsctl`.
- RPC round-trip tests cover all three opcodes, including error frames. The `draining` gauge is tested in `metrics.rs`.

---

## Recommended Order of Work

1. **C1** fix plus an RF=1 SIGTERM-with-delayed-Phase-2 test (data loss).
2. **C2** RF-based capacity check before Phase 1 for planned seals, plus a degraded-RF test (availability).
3. **I2** make `--wait` stop reporting Dead as drained (operator safety signal).
4. **I1 / I3** decide and document the evacuation budget and the redundancy policy; plumb `shutdownIsolateTimeoutSecs` into Helm.
5. **I4** fill the test gaps (crash-mid-drain with S3 and streams, sweep completion, deterministic client retry tests).
6. Minor items.

---

## Changes from Revision 1

- **Added C1 and I2** (new findings from tracing EN shutdown, the server accept loop, and the lsctl wait logic).
- **I1 (rev 1) promoted to C2.** Revision 1 said "RF ≤ 3 unaffected" and treated it as a quorum inconsistency. Tracing showed that Phase 1 fences the EN before allocation, so the result is an unwritable stream, and the same gap exists for concurrent isolations.
- **Added I3** (silent replica-count reduction, asserted by the test itself).
- **D1 merged into I1**, now tied to C1 and the missing Helm plumbing.
- **Downgraded:** D2 (restart clears isolation) and I4 (`streams_failed`) are explicit plan decisions, so they are now Minor (M4, M5). I2 (`describe_nodes`) is admin-path only, so it is now Minor (M1).
- **Withdrawn:** I6 (client `sm.seal` on an unchanged route forcing epoch bumps). `DescribeStream` filters unready extents, so the branch takes the readiness path. Moved to "Verified Correct".
