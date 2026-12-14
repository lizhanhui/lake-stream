# Close the RF=2 Secondary Failover Gap

## Overview

The server heal is already inside the published 18–33 ms budget. The extra 8–15 ms is a second `sm.seal()` on the append that the benchmark is waiting on.

`DescribeStream` only returns extents with `primary_ready = 1`. In `components/stream-manager/src/store/seal_advance.rs`, `spawn_seal_phase2_commits` runs immediately after the MySQL commit and before `register_epoch_replicas` / `mark_extent_primary_ready_if_current`. Phase 2 `SealCommit` calls `deactivate_ack_queue()` on the old primary (`components/extent-node/src/store/seal.rs`), which fails the in-flight append with `NotPrimary` while the successor is still hidden. `handle_stale_route` (`components/client/src/cluster/mod.rs`) then sees the old epoch and calls `sm.seal()`, and `ensure_epoch_primary_ready` (`components/stream-manager/src/store/startup_and_register.rs`) issues a second `RegisterExtent`. On the A1 trace that motivated this plan, that second registration ran from `.517` to `.525`, after `HealReplica` had already registered the new primary.

Precision on which appends are affected:

- An append already enqueued in the old primary's `AckQueue` (forwarded, awaiting the dead secondary's watermark) stays blocked there until Phase 2 deactivates the queue. §1 keeps it blocked until the route is visible.
- An append that arrives after Phase 1 `SealPrepare` has fenced the epoch, or is still in the EN job queue at seal time, instead fails immediately with `EpochSealed`. §1 does not change that; §2 covers it.

```mermaid
sequenceDiagram
    participant Client
    participant OldPrimary
    participant SM
    participant NewPrimary
    SM->>OldPrimary: SealPrepare fences epoch
    SM->>SM: bump_epoch primary_ready=0
    SM->>OldPrimary: SealCommit fails in-flight append
    Client->>SM: DescribeStream still sees old epoch
    Client->>SM: sm.seal stale epoch
    SM->>NewPrimary: second RegisterExtent
    Note over Client,NewPrimary: Append resumes only after this
```

Scope: §1 (SM ordering) + §2 (client helper). No ExtentNode changes expected.

## 1. Fail in-flight appends only after the route is visible

In the `EpochSealResult::Sealed` arm of `seal_and_advance_epoch_with_mode`, move `spawn_seal_phase2_commits` off the commit point and guarantee it on **every** exit from the arm. Recommended shape: compute the arm's outcome first (capturing errors instead of propagating them with `?`), then spawn Phase 2 once, then return the outcome.

Exits that must spawn Phase 2 before returning/propagating:

- Success: `mark_extent_primary_ready_if_current` returned `true`. The `AckQueue`-blocked append wakes on `NotPrimary` when `DescribeStream` already returns the new epoch, so `handle_stale_route` skips `sm.seal()`.
- `register_epoch_replicas` error, classified `StillUnready`: spawn, then return the original error.
- `register_epoch_replicas` error, classified `AlreadyReady`: spawn, then return `Ok(Sealed)`.
- `register_epoch_replicas` error, classified `EpochAdvanced`: spawn before returning the `ensure_epoch_primary_ready` result — and also if `ensure_epoch_primary_ready` itself errors.
- `classify_register_failure` itself errors (`?` on that call today): spawn before propagating.
- `mark_extent_primary_ready_if_current` returned `false` and `latest > new_epoch`: spawn before returning/propagating the `ensure_epoch_primary_ready` result.
- `mark_extent_primary_ready_if_current` returned `false` and `latest == new_epoch` (falls through to the final `Ok(Sealed)` today): spawn before that return. Preserve the existing fallthrough semantics in this change; only the Phase 2 ordering changes.

A missed spawn is not data loss — the sealed tail keeps `commit_pending = 1` and `repair_pending_seal_commits` (heartbeat checker) redelivers — but immediate finalization is the documented guarantee, so enumerate exits rather than relying on the repair loop.

Rationale for spawning on the error path: `SealPrepare` has already fenced the epoch, so the old primary accepts no new appends during the wait. Trade-off to accept consciously: delaying Phase 2 also delays the old primary's S3-flush authorization and producer-state truncation by the registration RTT (~2 ms on the A1 success path; up to the 1 s `RegisterExtent` timeout on the failure path, during which the successor is unwritable anyway).

Explicitly leave unchanged:

- `EpochAlreadyAdvanced` arm: the winning seal owns Phase 2.
- `try_replace_unready_epoch` in `startup_and_register.rs`: it retains the spawn-before-register ordering, but its `expected_epoch` was never published (`primary_ready = 0`), so no client appends target it and there is no in-flight append to fail. Add a brief comment there noting the deliberate difference from `seal_and_advance_epoch_with_mode`.
- `ensure_epoch_primary_ready`'s best-effort prev-epoch Phase 2 spawn: remains the recovery path when the winner crashed between DB commit and Phase 2.

Primary-loss failover is client-visibly unchanged: it flows through this same arm, but Phase 2 is a detached spawn and the seal RPC already waited for readiness, so the `Network` arm still drives a single immediate seal.

Doc updates required with the code:

- `docs/design.md`, Client Seal step 4: rewrite the "Immediately after MySQL commits, SM broadcasts `SealExtentNodeCommit` … SM then dispatches `RegisterExtent`" ordering to the new one (register + `primary_ready = 1` first on success; Phase 2 before returning on failure).
- The `seal_and_advance_epoch_with_mode` doc comment bullet "Dispatches Phase 2 `SealExtentNodeCommit` … as soon as metadata commits so a `RegisterExtent` failure never skips them": restate the invariant as above.

## 2. Refresh once more before a client seal

`EpochSealed` and `SealRequired` in `components/client/src/cluster/append.rs` call `seal_and_update_route` with no `DescribeStream`. A pipelined append that hits the fenced epoch during registration still takes the duplicate-seal path.

Route `NotPrimary`, `EpochStale`, `EpochSealed`, and `SealRequired` through one helper used by `append_entry` (which `append` delegates to), `append_batch`, and `append_entries_with_gate`, replacing both `handle_stale_route` and the direct `seal_and_update_route` call in those arms. Specify the helper as:

```rust
async fn refresh_route_or_seal(
    &self,
    stream_id: StreamId,
    route: &StreamRoute,
) -> Result<(bool, Option<StorageError>), StorageError>
```

Semantics:

- Describe immediately (`refresh_route`, which already caches any route it returns). If `(epoch, primary_addr)` changed, return `Ok((true, None))` without sealing.
- If unchanged, sleep 500 µs and describe again, until a 3 ms deadline from helper entry. Polling with a sleep, not a busy loop: each describe is two MySQL queries at SM.
- If still unchanged at the deadline, delegate to `seal_and_update_route` and return its `(advanced, seal_err)` verbatim, so SM errors are preserved.
- On describe error: remove the cached route and return `Ok((false, Some(err)))` without attempting a seal on this attempt. (A persistent SM failure then surfaces on the next attempt's `refresh_route`.) `seal_and_update_route`'s own `get_sm_client` failure may still propagate via `?`, as today.
- Callers keep their existing `last_err` assignment shape, with the helper's error taking precedence over the synthetic fallback: `NotPrimary`/`EpochStale` fall back to the synthetic `EpochStale` error as today; `EpochSealed`/`SealRequired` fall back to the original EN error. This preserves SM seal-error surfacing (e.g. under-quorum `ResourceExhausted`) instead of masking it as `EpochSealed` after retries exhaust.

Unchanged arms, explicitly:

- `Network`: single describe, seal only if unchanged — a dead primary is sealed immediately with no 3 ms poll.
- `UnknownStream`: refresh-then-maybe-seal logic as today.
- EN connect failure (`get_extent_node_client` error): direct `seal_and_update_route` as today. It is Network-class: on the heal path the old primary is alive so connect succeeds; on primary loss the seal must not wait.

Costs/limits: a true seal that is not a visibility race pays at most 3 ms once; repeated failing seal attempts repeat the poll, bounded by the existing `MAX_ATTEMPTS = 5`. If registration takes longer than 3 ms under load, the helper falls through to `sm.seal()` and today's `ensure_epoch_primary_ready` path — safe degradation, so §2 is opportunistic rather than correctness-critical.

Deferred alternative (recorded, not in this change): polling `primary_ready` briefly inside `ensure_epoch_primary_ready` before re-registering would dedup even the seals that slip through. Revisit only if bench data shows the 3 ms client poll is routinely too short.

## 3. Verify

Client test (needs a seam — there is no fake SM/EN frame harness today, only raw-TCP `StreamClient` tests in `components/client/src/tests.rs`):

- Factor the poll loop so the describe/seal steps are injectable futures/closures (production passes `refresh_route` / `seal_and_update_route`) and the deadline is a parameter. Do not build frame-level fake SM/EN servers for this.
- Scripted-describe test: route advances on the second describe ⇒ seal closure never called, result `(true, None)`. Companion cases: route never advances ⇒ seal called exactly once and its `(advanced, err)` returned; describe errors ⇒ seal not called, `(false, Some(err))`.

SM ordering test (existing MySQL-backed harnesses under `tests/failover_and_readiness/` and `tests/node_isolation/`):

- Failed `RegisterExtent` still finalizes the old epoch: Phase 2 delivered and `commit_pending` cleared without waiting for heartbeat repair. (Guards the §1 error-path spawn; neighboring patterns: `clamped_reads_and_retried_phase2_commit`, `rf1_sigterm_when_phase2_never_arrives_preserves_all_s3_data`.)
- Success-path ordering itself is timing-sensitive to assert in-process; cover it structurally (single spawn point in the arm, per §1) plus the bench log check below.

Live bench (3-host testbed, `failover_bench` per `docs/sla.md` §2):

- A1 and A3 (`en-tx2`): secondary write RTO moves back toward the published 29–34 ms band; no second `confirming primary readiness` line (emitted at the stale-entry and `EpochAlreadyAdvanced` branches in `seal_advance.rs`) attributable to the heal path; primary write RTO stays at or under the current 33–34 ms.
- A5 (graceful `SIGTERM`) required as well: it exercises planned evacuation, where the seal RPC returning lets the draining node stop — confirm the now-delayed detached Phase 2 doesn't lose the old primary's flush (defense in depth: `repair_pending_seal_commits` + DR-flush fallback). B1 default-profile secondary is a worthwhile sanity re-run if time permits.

Regression: `cargo test` for the client crate plus the `failover_and_readiness` / `node_isolation` suites touching seal paths; `cargo fmt`/`clippy` clean per AGENTS.md.
