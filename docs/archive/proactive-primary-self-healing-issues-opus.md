# Code Review: Proactive Primary Minority-Secondary Self-Healing (`HealReplica`, `0x1D`)

- **Branch:** `feat/primary-seal-healing` — uncommitted working tree on top of `9f10d10`
- **Scope:** 21 files, +1,494 / −23
- **Reviewed against:** `docs/plan/proactive-primary-self-healing.md`, `docs/design.md` (Scheduled Decommissioning / Model 1 section), `docs/frame-format.md`, and the pre-existing paths this feature depends on (`seal_and_advance_epoch_with_mode`, `resolve_committed_offset`, `allocator::select_from_candidates`, `is_alive_peer_reachable_cached`, `AckQueue` activation lifecycle, `quarantine_forwarding`).

## Verification Performed

| Check | Result |
|-------|--------|
| `cargo check --workspace --all-targets` | Clean, no warnings |
| `cargo test -p extent-node --lib` | 188/188 passed (incl. new `detect_stalled_secondaries_*`) |
| `cargo test -p rpc --lib` | 47/47 passed (incl. new `roundtrip_heal_replica_frames`) |
| `cargo test --test node_isolation_integration` | **Not run** — no MySQL server in this environment |

**About evidence:** findings marked **[code-path]** come from tracing the code, not from a failing test. Each names the test that would confirm it. The three new integration tests are themselves unverified locally; M4 predicts that one of them passes for the wrong reason.

## Verdict

**The design is sound; request changes before merge.** The stall tracker is genuinely off the hot path, per-stream backoff exists, `SkippedNoSpare` preserves Model 1 0-bump, and SM revalidates `stalled_addrs` against real Secondary rows so a buggy EN cannot inject arbitrary addresses.

The remaining problems are authority and retry-path issues rather than architecture: the handler never checks that the caller is the Primary (H1), and two arms of the EN retry loop defeat the backoff they sit inside (H2). M2 and M3 each make a heal that reports success fail to achieve its purpose.

| Severity | Count |
|----------|-------|
| High | 2 |
| Medium | 4 |
| Low | 6 |

---

## High

### H1. `handle_heal_replica` never verifies the requester is the current Primary [code-path]

**Path.** `components/stream-manager/src/store.rs:3005`. The handler validates `stream_id`, compares `epoch` against `current_epoch`, resolves `configured_rf`, filters `stalled_addrs` against Secondary rows of `(stream, epoch)`, and probes candidates. It never checks that the sending node holds `role == 0` at `epoch`.

The transport makes this easy to reach: `StreamManagerClient::heal_replica_via_addrs` (`components/extent-node/src/stream_manager_client.rs:307+`) uses `connect_framed_only` with no `Connect` handshake, so the frame carries no identity at all — only `request_id`, `stream_id`, `epoch`, `stalled_addrs`.

**Result.** Any process that can open a TCP connection to the SM port can force a seal + epoch bump on any stream whose ID it knows, simply by naming a legitimately-lagging Secondary (or any address that happens to be a Secondary on that epoch). `IsolateNode` has the same gap, so this is not a new class of exposure, but `HealReplica` is strictly more damaging per request: one wrong packet costs an epoch bump plus a full replica re-registration.

**Fix.** Add `requester_addr: string` to the `HealReplica` FlatBuffers table and reject with `ErrorCode::InternalError` (or a dedicated code) unless it matches `replicas[role == 0].node_addr`. Alternatively, reuse the SM's existing per-connection registration state if `heal_replica_via_addrs` is changed to perform a `Connect` handshake — that costs an extra RTT but centralises identity.

**Test to add.** Send a `HealReplica` for an RF=3 stream from a node that is a Secondary on that epoch; assert the response is an error and `get_stream_epoch` is unchanged.

### H2. `SkippedStaleEpoch` and the empty-stall branch both clear backoff, re-arming an immediate retry [code-path]

**Path 1 — `components/extent-node/src/lib.rs:350-352`:**

```rust
Some((_, common::types::HealReplicaAction::SkippedStaleEpoch)) => {
    backoff_map.remove(&stream_id);
}
```

When SM reports that the epoch already moved, the EN drops the entry entirely. Its local `AckQueue` is still active on the old epoch until `RegisterExtent` lands, so the next sweep (200–1000 ms later) re-detects the same stall and issues another `HealReplica` with a 2 s timeout. This is an RPC loop timed against an SM that is concurrently trying to finish the heal it just started.

**Path 2 — `components/extent-node/src/lib.rs:301-304`:**

```rust
let stalled = heal_store.detect_stalled_secondary_streams(heal_grace);
if stalled.is_empty() {
    backoff_map.clear();
    continue;
}
```

The `retain` on the following lines already prunes entries for streams that stopped stalling. The blanket `clear()` additionally resets backoff for streams that merely went quiet for one tick, so a flapping stall restarts at `initial_backoff` every cycle instead of escalating toward `MAX_HEAL_BACKOFF`.

**Fix.** For `SkippedStaleEpoch`, insert a short fixed backoff (e.g. `initial_backoff`) instead of removing the entry, and let the existing `prev_epoch == epoch` guard drop it once the epoch actually advances locally. Delete the `clear()`; `retain` is sufficient.

**Test to add.** Drive the sweeper against a stub SM returning `SkippedStaleEpoch`; assert the number of `HealReplica` requests over N sweeps grows sub-linearly rather than one per tick.

---

## Medium

### M1. Case 1's reachability gate counts the whole cluster and is stricter than the allocator [code-path]

**Path.** `components/stream-manager/src/store.rs:3182-3196`. `reachable_non_stalled` counts every strictly-`Alive`, non-stalled, non-suspect, TCP-reachable node in the cluster, including the current Primary, and the gate is `>= configured_rf`.

**Two consequences:**

1. Passing the gate does not mean the allocator will pick those nodes. `pick_nodes_excluding` re-scores by load and fault domain, so the set you probed and the set that gets chosen can differ. Combined with M2 that is tolerable; alone it just makes the gate optimistic rather than wrong.
2. `configured_rf` is stricter than the allocator's own minimum (`quorum = RF/2+1`). A cluster that could heal into a *degraded* epoch (RF=5 with 4 reachable nodes, say) fails the Case 1 gate, falls into Case 2, and bump-in-place instead of replacing. Per `docs/design.md` degraded placement is a supported outcome for `RF >= 3`, so this is a deliberate-looking choice that deserves a comment; as written it reads like an oversight.

**Fix.** Either document the `>= configured_rf` choice inline ("only replace when full RF capacity exists; otherwise prefer an in-place bump"), or gate on `quorum` and let `select_from_candidates` report degraded placement.

### M2. The concurrent-isolation fallback in the seal path ignores `extra_exclude_addrs` [code-path]

**Path.** `components/stream-manager/src/store.rs:2749-2752`:

```rust
let surviving: Vec<_> = prepicked_alive
    .into_iter()
    .filter(|n| !failed_addrs.iter().any(|f| f == &n.addr))
    .collect();
```

`exclude_addrs` was built a few lines above by merging `failed_addrs` with `extra_exclude_addrs` and is passed to `pick_nodes_excluding` (line 2760) and to the lazy `select_from_candidates` fallback (line 2763) — but **not** to this filter, which is the pre-Phase-1 candidate pruning path.

**Result.** If fresh allocation fails mid-Phase 1 because another node went `Draining`, the fallback can re-select exactly the stalled Secondary the heal was trying to evacuate. `HealReplica` then reports `Healed`, the epoch bumps, placement is unchanged, and the stall reappears at the next grace period. Narrow race, but it defeats the entire purpose of the Case 1 branch.

**Fix.** Filter on `exclude_addrs` here as well. If that empties the candidate set below `quorum`, falling through to `SkippedInsufficientPeers` is the correct outcome — better a skip than a heal that changes nothing.

### M3. Case 2 means "bump the epoch" but routes through full reallocation [code-path]

**Path.** `components/stream-manager/src/store.rs:3228-3233` returns `Some(&[])` and calls `seal_and_advance_epoch_with_mode(stream_id, epoch, SealMode::PlannedEvacuation, &[])`, which unconditionally runs `pick_nodes_excluding(replication_factor, quorum, &[])`.

**Result.** The branch is selected by `reachable_non_stalled < configured_rf`, not by `N == RF`. On a 5-node cluster with 2 unreachable nodes and RF=3, this branch is taken and the "just bump the epoch to clear quarantine" path silently moves replicas — and can move the Primary, which pointlessly deactivates a healthy `AckQueue` and re-registers the topology, exactly the churn the in-place bump exists to avoid.

**Fix.** Either make the predicate explicit (`replicas.len() == configured_rf` for a true `N == RF` in-place bump, with Case 1 semantics otherwise), or add a seal mode/variant that advances the epoch while preserving placement and only rotating the Primary when it is itself involved.

### M4. Integration test's fallback can stop the Secondary it just verified as healed [code-path]

**Path.** `tests/node_isolation_integration.rs:3286-3295`:

```rust
let other_sec_idx = nodes
    .iter()
    .position(|(_, a, _)| a != &healed_primary && a != &s2_addr)
    .unwrap_or_else(|| {
        nodes.iter().position(|(_, a, _)| a != &healed_primary).unwrap()
    });
```

**Result.** If the heal promoted `s2` to Primary on the new epoch, the first predicate matches nothing and the fallback selects `s2_addr` — the node asserted healthy three lines earlier. The test then stops it and measures the `< 350 ms` append against a scenario that is not the one under test. It passes for the wrong reason.

**Fix.** Assert the expected non-Primary set explicitly (`let other = nodes.iter().find(|(_, a, _)| a != &healed_primary && a != &s2_addr).expect(...)`) rather than falling back.

---

## Low

### L1. Stall detection is silently truncated at `MAX_SECONDARIES` [code-path]

`components/extent-node/src/ack_queue.rs:329`: `let limit = num_secondaries.min(MAX_SECONDARIES);`. At `MAX_REPLICATION_FACTOR = 5` the two are equal, so this is dead today. If RF grows, stalls on the tail become invisible with no assertion or log. Prefer `debug_assert!(num_secondaries <= MAX_SECONDARIES)` so the invariant fails loudly.

### L2. `detect_stalled_secondary_streams` holds `role_transition.read()` across the whole scan [code-path]

`components/extent-node/src/store/mod.rs:354`. Same pattern as its neighbours, and cheap in practice, but every heal tick now sits between writer acquisitions while iterating all Primary streams. Taking `streams.pin()` first and narrowing the read lock to the `primary_replica_at` resolution would keep the critical section proportional to one stream rather than one scan.

### L3. Reachability probes run sequentially at 150 ms each [code-path]

`components/stream-manager/src/store.rs:3184-3195` and `:3210-3226`. Worst case on a large cluster is `O(nodes) × 150 ms` on the SM request path. The `probe_cache` is request-scoped, so Case 1 and Case 2 also do not share results — although Case 2 only runs after Case 1 failed, which is rare. A `join_all` fan-out bounds this to one timeout instead of N.

### L4. `heal_poll_interval` derivation is opaque [code-path]

`components/extent-node/src/lib.rs:284-285`:

```rust
let heal_poll_interval =
    Duration::from_millis((config.secondary_heal_grace_secs * 500).clamp(200, 1000));
```

With the default 5 s grace this sits on the 1000 ms cap; with `grace = 1` it is 500 ms. The `500` is unexplained. A comment stating the intent ("sweep at about half the grace so detection latency stays near `grace`, bounded to 200 ms–1 s") would make this reviewable without re-deriving it.

### L5. Unknown `HealReplicaAction` decodes to `SkippedNoSpare` [code-path]

`components/rpc/src/frame/decode.rs:39-41` maps an unrecognised byte to `SkippedNoSpare`, which the EN treats as retryable and backs off. A future action byte would therefore be silently interpreted as "no spare" instead of failing loudly. Consistent with the existing `IsolateMode` fallback, so this is consistency-versus-correctness rather than a clear bug; `InvalidFrame` is the safer default for a value that changes control flow.

### L6. `secondary_heal_grace_secs` is not wired into Helm [code-path]

`deploy/helm/lake-stream/templates/configmap-en.yaml` templates every other `ExtentNodeConfig` field from `values.yaml` (`shutdownIsolateTimeoutSecs`, `flushedCacheTtlSecs`, …). This one relies on the serde default, so operators cannot tune or disable healing in production without a config override. Add `extentNode.secondaryHealGraceSecs` alongside its neighbours.

Worth confirming separately: 5 s of quarantine on a hot stream is 5 s of reduced redundancy. The sweeper only fires after the surviving pair has satisfied quorum, so it does not preempt normal timeout-driven healing, but the default deserves a deliberate choice against `replication_timeout_ms` (500 ms).

---

## What Works

- **`stall_observed_at` does what it claims.** `enqueue`, `update_watermark`, and `drain_quorum` are untouched; `activate` (`ack_queue.rs:213`) and `fail_all_pending` (`:365`) both reset the tracker; the `(observed_acked, since)` pair correctly separates "frozen" from "slowly catching up," and requiring a second observation genuinely avoids the idle-to-active false positive. The unit test covers exactly those cases.
- **Index → address mapping is correct.** `filter_map` over `replica_addrs` matches `secondary_index`'s documented 0-based contract (`store/mod.rs:387-397`), and `update_watermark`'s monotonic guard means a stale extent cannot regress `acked[]` and mask or fabricate a stall.
- **SM revalidates `stalled_addrs`** against Secondary rows of `(stream, epoch)`, deduplicates, and returns `SkippedNoSpare` when nothing survives. A buggy or hostile EN cannot name an arbitrary node for exclusion.
- **`SkippedNoSpare` preserves Model 1.** `Dead`/`Draining`/stale-incarnation targets short-circuit before any Phase 1 fencing, so 0-bump rolling restarts keep working — the property the second integration test is designed to protect.
- **Dedicated task, not the tick loop.** Keeping SM RPC latency off `ack_sweeper` and `system_tick` is the right call, and `heal_rpc_timeout` floored at 2 s stops a slow SM from stalling the sweeper.
- **Frame plumbing is complete.** `opcode()`, `request_id()`, `stream_id()`, `error_code()`, `flags()`, and the error constructor are all updated consistently across `header.rs`, `mod.rs`, `encode.rs`, `decode.rs`, and `error_constructors.rs`, with a round-trip test for all three variants.

## Suggested Coverage Before Merge

1. **Unauthorized heal** (H1): `HealReplica` from a Secondary / arbitrary client must not bump the epoch.
2. **Backoff on `SkippedStaleEpoch`** (H2): request count over N sweeps stays bounded.
3. **Replacement under a concurrent `Draining`** (M2): assert the newly chosen set never contains `stalled_addrs`.
4. **Placement stability on in-place bump** (M3): 5-node/RF=3 case; assert replica set is unchanged by a Case 2 heal.
5. **Run the three new integration tests** against a real MySQL, and fix M4's fallback before trusting the first one.
