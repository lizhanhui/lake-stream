# Code Review (Round 2): Proactive Primary Minority-Secondary Self-Healing (`HealReplica`, `0x1D`)

- **Branch:** `feat/primary-seal-healing` at `20c7354` (clean working tree, `origin` in sync)
- **Range reviewed:** `168372f..20c7354` — 4 commits, 25 files, +2173 / −56
- **Supersedes:** `docs/archive/proactive-primary-self-healing-issues-opus.md` (round 1, reviewed `9f10d10` + working tree)
- **Reviewed against:** `docs/plan/proactive-primary-self-healing.md`, `docs/design.md` §Proactive Primary self-healing, `docs/frame-format.md`, and the pre-existing paths this feature depends on (`seal_and_advance_epoch_with_mode`, `resolve_committed_offset`, `allocator::pick_nodes_excluding` / `select_from_candidates`, `is_alive_peer_reachable_cached`, `AckQueue` activation lifecycle, `quarantine_forwarding`, `bump_epoch_and_seal_allocate_inner`).

## Verification Performed

| Check | Result |
|-------|--------|
| `cargo build --workspace --all-targets` | Clean |
| `cargo clippy --workspace --all-targets` | No warnings |
| `cargo test -p extent-node -p rpc -p stream-manager -p common -p client` | 255 passed, 0 failed (incl. new `detect_stalled_secondaries_distinguishes_progress_idle_rf2_and_quarantine` and `roundtrip_heal_replica_frames`) |
| `cargo test --test node_isolation_integration proactive_heal` | 3/3 passed (7.52 s) |
| `cargo test --test node_isolation_integration h2_heal_sweeper` | 1/1 passed (12.76 s) |

Unlike round 1, the integration suite was executed with a live MySQL-backed StreamManager. All four new tests pass, including `proactive_heal_clears_quarantined_secondary_on_n3_rf3_and_prevents_drain_stall`, whose `< 350 ms` post-heal append assertion is the direct regression check for the 500 ms `replication_timeout_ms` stall the design exists to eliminate.

## Verdict

**Ready to merge with fixes.** The design is sound and the round-1 High/Medium findings (H2, M1–M4, L1–L6) are correctly addressed; round-1 H1 is withdrawn (see below). Three Important issues remain, all confined to `handle_heal_replica` and the `seal_and_advance_epoch_with_mode` branch it drives. None is architectural, and each is a narrow, testable change.

| Severity | Count |
|----------|-------|
| Critical | 0 |
| Important | 3 |
| Minor | 6 |
| Withdrawn | 1 |

---

## Important

### I1. `ReallocateSameCluster` can promote the stalled Secondary to Primary [code-path]

**Location:** `components/stream-manager/src/store.rs:3324` (`HealPlan::ReallocateSameCluster`), reached from `store.rs:3263`.

**What's wrong.** This arm calls `seal_and_advance_epoch_with_mode(stream_id, epoch, PlannedEvacuation, &[], None)` — no `extra_exclude_addrs`, no `preserve_replicas`. It is reached whenever `all_current_reachable` is false, which requires only that *one* of the `configured_rf` replicas fail the 150 ms probe. That one failure can be a replica other than the stalled one: a transiently busy node, a snapshot hiccup, or a peer that `is_node_suspect` for an unrelated reason (`allocator.rs:74`, 60 s TTL). The stalled peer itself is not in `failed_addrs` — its Phase 1 seal probe succeeded, which is why it got here — so `pick_nodes_excluding` is free to re-pick it, and `pick_nodes_excluding` assigns roles by index (`store.rs:2790`), putting the best-scored node at role 0.

**Why it matters.** The allocator scores by load and active-Primary count (`allocator.rs:340`), so the *healthy but lightly loaded* spare/secondary tends to land at role 0 — but nothing excludes the frozen one. A stream can therefore be bumped to `Epoch(E+1)` with the watermark-frozen Secondary as Primary. It will then serve writes with an incomplete extent: every record between its frozen `acked` offset and the seal's `end_offset` exists only on the other replicas' RAM, and nothing replays it within the epoch.

**How to fix.** Pass `valid_stalled` as `extra_exclude_addrs` in this arm. That preserves the arm's intent (same-cluster reallocation, no spare required) while guaranteeing the stalled peer is never chosen for any role. If a same-set bump is still wanted when only a non-stalled peer failed the probe, extend the `preserve_replicas` gate at `store.rs:2743` to tolerate a failed address that is not in `valid_stalled` — but excluding the stalled set is the minimum.

**Test that would confirm it:** quarantine `s2` on `N = 3, RF = 3`, force the *other* secondary to fail the probe (e.g., `SIGSTOP` it just before the sweep), and assert the healed epoch's `role == 0` replica is not `s2`.

---

### I2. `Healed` is counted and logged when no seal actually happened [code-path]

**Location:** `components/stream-manager/src/store.rs:3351`, with the early return at `store.rs:2492`.

**What's wrong.** If a concurrent seal advances the epoch between the handler's `get_stream_epoch` read (`store.rs:3043`) and the seal call, `seal_and_advance_epoch_with_mode` takes the `expected_epoch.0 < current_epoch.0` branch and returns `PlannedSealOutcome::Sealed { new_epoch: current_epoch, end_offset: Offset(0), .. }`. The handler's match arm treats any `Sealed` as success:

```rust
Ok(PlannedSealOutcome::Sealed { new_epoch, .. }) => {
    self.metrics.replica_heals_ok_total.fetch_add(1, Ordering::Relaxed);
    // info!("proactive secondary heal succeeded: ...")
```

**Why it matters.** `sm_replica_heals_total{status="ok"}` and `en_secondary_heals_ok_total` are the two series an operator would alert on ("is healing working?"). They currently increment for calls that sealed nothing, which is precisely the case worth distinguishing — a stream that keeps getting "healed" without progressing is the signature of a heal loop. The EN-side log is equally misleading: it reports `epoch=X -> X`.

**How to fix.** Branch on `new_epoch.0 > epoch.0`. When it isn't, count as `skipped` and return `HealReplicaAction::SkippedStaleEpoch` with `new_epoch` (the EN already handles that action correctly, including fencing `lib.rs:395`). That keeps the counter meaningful and gives the EN a fast path to stop polling a superseded epoch.

**Test that would confirm it:** two concurrent `HealReplica` calls for the same `(stream, epoch)`; assert exactly one `ok` increment and one `SkippedStaleEpoch` response.

---

### I3. No server-side per-stream heal cooldown [design]

**Location:** `components/stream-manager/src/store.rs:3025` (`handle_heal_replica`); EN-side backoff only at `components/extent-node/src/lib.rs:308`.

**What's wrong.** All rate limiting lives in the caller: per-stream exponential backoff `initial_backoff..60s` plus `MAX_HEALS_PER_TICK = 4`. SM accepts an unbounded rate of `HealReplica` for the same `(stream, epoch)` as long as the epoch is current and at least one `stalled_addr` still resolves to a Secondary row. Each accepted call is a full Phase 1 probe (`100 ms` per replica), a DB transaction, and `RF` × `RegisterExtent` (`1 s` timeout each).

**Why it matters.** This is not about authenticating the caller — the RPC is intentionally open to multiple legitimate sources (Primary EN, `lsctl`, future operators), and that decision is correct (see Withdrawn W1). The consequence of that decision is that the budget is *per source*: two ENs that both believe they are Primary for a stream during a partition, plus an operator running `lsctl heal-replica` in a retry loop, each bring an independent budget. Sealing is the expensive operation in this system, and nothing on the receiving side says "you asked 200 ms ago".

**How to fix.** A source-agnostic guard in the handler: reject when the current epoch was published less than a configurable interval ago (e.g. `secondary_heal_grace_secs`-scale, 1–5 s), returning `SkippedNoSpare` (or a new `HealReplicaAction::TooSoon`). This bounds every caller at once, including a buggy new one, without any identity mechanism. The store already has the publish timestamp to key off (`extent.primary_ready` transition / `stream_replica` epoch creation).

**Note:** not a merge blocker — single-source behaviour is correct today, and the EN's own backoff bounds the common case. It becomes load-bearing the moment a second source is added, which is the stated plan.

---

## Minor

### M1. Redundant allocation per stream per sweep
`components/extent-node/src/store/mod.rs:388` — `(epoch, ri.replica_addrs.clone())` clones the full address vector for every local Primary on every tick, including streams with no activity at all. At a 500 ms sweep this is steady allocator churn on a global-ish path. Restructure `detect_stalled_secondaries` to take `&[String]` so the clone only happens when something is actually stalled.

### M2. Duplicated probe batch
`components/stream-manager/src/store.rs:3263` — `all_current_alive` re-probes the replicas already probed into `non_stalled_addrs` two blocks earlier. `probe_cache` makes the TCP cost zero, but it still costs a mutex acquisition per address and reads as if the two checks could disagree. Fold into a single pass that records reachability per address once.

### M3. Backoff map has no size bound
`components/extent-node/src/lib.rs:308` — pruning depends entirely on `is_epoch_sealed(*sid, *ep) || primary_replica_at(*sid, *ep).is_none()`. Correct with a well-behaved store, but a stream deleted mid-sweep while the task is parked in a 2 s RPC leaves the entry until the next tick, and there is no ceiling. A `backoff_map.len() > N` clear-everything guard would remove the "single task holding unbounded state" failure mode for one line.

### M4. Role-contiguity of `preserve_replicas` is implicit
`components/stream-manager/src/store.rs:2743` — the preserved set is passed straight to `bump_epoch_and_seal_allocate_inner`, which inserts each `(addr, role)` verbatim and orders the new epoch's replica rows by role. Correctness depends on `preserved` containing exactly roles `0..RF-1` with the Primary first; today that holds because it comes from `get_replicas_with_node_state` (`ORDER BY r.role`) filtered to `len == configured_rf`. Add a `debug_assert!` on the role set, or validate in the helper, before another caller passes a hand-built vector.

### M5. `MAX_SECONDARIES` truncation is silent in release
`components/extent-node/src/ack_queue.rs:31` (`MAX_SECONDARIES = MAX_REPLICATION_FACTOR - 1 = 4`) — `detect_stalled_secondaries` guards with `debug_assert!` then silently `min()`s. Fine today because `MAX_REPLICATION_FACTOR` is the ceiling, but a release build would drop the tail without a trace. Either make it unreachable by construction or emit a one-shot `warn!` per epoch.

### M6. `verify`-style operator ergonomics are absent
`docs/frame-format.md:790` describes `HealReplica` as "Primary ExtentNode reports…". If `lsctl` and other administrative sources are intended callers (they are), the doc should say so, along with the precondition that `stalled_addrs` must name actual Secondary replicas of the stated epoch and that non-matching addresses are silently dropped (`store.rs:3157`). Otherwise the next reader will assume the handler validates more than it does — as round 1 did.

---

## Withdrawn from Round 1

### W1. "H1: `handle_heal_replica` never verifies the requester is the current Primary" — withdrawn, not a defect

Round 1 flagged the absence of a Primary identity check as High. That framing was wrong: `HealReplica` is a lifecycle/administrative RPC intended to be called from multiple sources (Primary EN sweeper, `lsctl`, future operators), not a Primary-only control message. The handler's actual protection is structural and sufficient for the threat model:

- `configured_rf >= 3` gate (`store.rs:3121`) — no-op on streams where a stalled minority cannot be hidden by quorum.
- `stalled_addrs` filtered to addresses that are Secondary replicas (`role >= 1`) of exactly `(stream_id, epoch)` (`store.rs:3157`); unmatched addresses are dropped, and an empty result short-circuits.
- `epoch < current` returns `SkippedStaleEpoch`, `epoch > current` returns `EpochStale` — a caller cannot target a stale or future epoch.
- The seal itself re-validates the epoch under the DB `WHERE epoch = ?` CAS (`metadata.rs:961`), so concurrent callers cannot double-bump.

This matches the documented posture for `IsolateNode` / `SealStreamManager` / `CreateStream` (`docs/carbon-issues.md:292`), and the cluster-level fix is `NetworkPolicy` or RPC auth, not a per-opcode check. The residual concern about many independent callers is I3 above, which is about rate, not identity.

---

## What Works

- **Hot path is untouched.** `stall_observed_at` is written only by the sweeper; `enqueue`, `update_watermark`, and `drain_quorum` never see it. The "0 ns" claim in the design holds up on inspection.
- **Stall heuristic is well-designed.** Compare-and-reset on `prev_acked == acked` correctly ignores lagging-but-advancing secondaries and idle-to-active transitions; a frozen `u64::MAX` peer is caught, and `quorum_offset() == None` (no quorum yet) correctly suppresses detection.
- **Ordinal mapping is consistent end-to-end.** `secondary_index` is the position in `ReplicaInfo.replica_addrs` (`store/mod.rs:415`); SM builds that vector as `replicas.filter(role != 0)` in role order (`store.rs:611`); `detect_stalled_secondary_streams` maps `idx → replica_addrs[idx]`. No off-by-one.
- **Stale-epoch fencing is race-safe.** `fence_stale_epoch` (`store/mod.rs:304`) checks `stream.epoch() == epoch` before `deactivate_ack_queue`, so a `RegisterExtent(E+1)` that already landed is never clobbered. It deliberately does not authorize S3 flush uploads.
- **`preserve_replicas` is correctly gated.** The "none of the preserved addrs failed Phase 1" condition (`store.rs:2743`) means a genuine Phase 1 failure degrades to normal reallocation rather than pinning a dead set — the right failure direction.
- **Concurrency with other seals is safe.** All seal entry points funnel through the epoch CAS; the handler's read-then-act window is covered by that CAS plus the `new_epoch` reporting.
- **The integration tests assert behaviour, not bookkeeping.** They check replica count and identity, that the healed Secondary actually reads the post-heal records, that the Primary is unchanged (`M3`), and that the following append completes in `< 350 ms` — the actual stall the feature was built to remove.

## Suggested Coverage Before Merge

1. **I1:** stalled Secondary is not chosen for any role when a *non-stalled* replica fails the probe.
2. **I2:** concurrent `HealReplica` for the same epoch → exactly one `ok`, one `SkippedStaleEpoch`.
3. **I3 (when the cooldown lands):** two calls inside the cooldown window; second is a no-op that does not increment `ok`.
4. **Regression:** `RF = 5` stream with two stalled secondaries still within write quorum — assert both are reported and healed in one round, since `required_acks = 2` means `quorum_offset` is the median.
