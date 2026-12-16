# Code review: StreamGate and epoch activation (`5cb0b38..94a0bab`)

- **Reviewed range:** `5cb0b38316c0ac7ec283c94478968d17f8ad71fd..94a0bab4306c819068ec71ba7757d7a0ad4db299` (`bc692f9`, `94a0bab`).
- **References:** Line numbers refer to `94a0bab`. Source paths below are relative to `components/stream-manager/src/`.
- **Scope:** Current behavior on fresh metadata stores. Backward compatibility is not required.

## Verdict

**Hold the merge.** Four findings are open: two P1, one P2, and one P3. Fix both creation races and the unsafe placement fallback before merging. The gate serializes callers within one `StreamManagerStore`, but it cannot protect metadata written before acquisition or coordinate separate leaders.

## P1-1 [Fixed] A failed creator can delete a stream another leader made Ready

**Where:** `store/node_and_stream_handlers.rs:356-369`, `metadata/mysql/streams.rs:140-198`, `metadata/raft/mod.rs:491-532, 854-859`, `metadata/raft/apply.rs` (`apply_delete_stream`).

`handle_create_stream` calls `delete_stream(stream_id)` on any readiness error. This is the same unconditional operation used for an explicit deletion. It does not check whether the initial transition still belongs to the failed attempt. A previous leader can still submit a Raft write through forwarding after stepping down.

**Reproduced:** Simulated a leadership handoff with two `StreamManagerStore` instances using independent gates over one Raft backend.

1. Store A created the stream and recorded a registration failure, leaving `Pending` at activation version 1. Pause A before rollback.
2. Store B ran `reconcile_sweep(16)`. Registration succeeded, the transition became `Ready`, and discovery returned one visible extent.
3. Resume A. It returned `CreateStreamRespError` and removed the stream. Lookup by name returned `None`.

**Fix direction:** Separate failed-create rollback from explicit deletion. Implement `rollback_initial_creation_if_pending` as one MySQL transaction or Raft command. Require the original stream epoch, initial transition identity, `Pending` state, and expected activation version. Account for the version increment from recording the failed attempt. If ownership is uncertain or the condition fails, leave the stream intact. A separate read followed by unconditional deletion would still race.

**Regression test:** Pause the failed creator after recording its failure, let the other store activate the stream, then resume rollback. Assert the name, extent, and `Ready` transition survive. Also verify an uncontested failed create releases its name.

## P1-2 [Fixed] CreateStream uses a stale transition after acquiring the gate

**Where:** `store/node_and_stream_handlers.rs:290-339`, `store/epoch_reconciler.rs:146-198, 515-530`, `metadata/mysql/epoch_transition.rs:792-805`, `metadata/raft/apply.rs:2136-2142`.

The initial `Pending` row becomes visible before the creator acquires `StreamGate`. A sweep can acquire the same gate first. The creator then uses the transition returned by allocation, even if the sweep has already changed its activation version. This race requires only one leader.

**Reproduced:** On standalone Raft with a mock ExtentNode, pause the creator after allocation at version 0. Let the sweep attempt registration and receive a transient error. It records the failure and advances the version to 1. Resume the creator and acknowledge its registration. The version-0 `mark_ready_if_current` fails, the creator reports `InternalError`, and rollback removes the stream despite the ACK.

**Fix direction:** Read the current transition under the permit before using the initial registration inputs. Reuse `ensure_epoch_primary_ready_locked` to handle `Ready`, `Pending`, or a newer epoch. Treat a version mismatch as a reason to reconcile current state, not proof that registration failed. The conditional rollback in P1-1 prevents deletion but does not by itself make this create succeed.

**Regression test:** Force the sweep to win the gate between allocation and initial registration. Fail the first registration and ACK the second. Assert creation succeeds and the original stream is visible. Repeat with a successful sweep and assert the creator does not register the same epoch again.

## P2-1 [Fixed] Failed replacement falls back to registering an unhealthy replica set

**Where:** `store/epoch_reconciler.rs:533-570`, `store/startup_and_register.rs:349-382`, `allocator.rs:319-324`.

When a pending epoch has a draining or dead replica, the sweep attempts replacement. The `.is_ok()` check lets a replacement error fall through to `drive_transition_locked` on the original row. A draining node can still ACK `RegisterExtent`. The same check also counts `Ok(None)` as a repair even when no replacement occurred.

**Reproduced:** Create a pending RF=1 stream on the only ExtentNode, mark that node `Draining`, then run the sweep. No eligible replacement exists. The original node ACKs registration and the epoch becomes `Ready` while the node remains `Draining`.

**Fix direction:** Handle `Ok(Some(_))`, `Ok(None)`, and `Err` explicitly. Once the sweep identifies an unhealthy placement, do not register the original row. On failure, record the reason and retry from fresh metadata on a later pass. Count only confirmed repairs.

**Regression test:** With no eligible replacement, assert zero registration RPCs to the draining node, no repair counted, and activation still `Pending`. Add an `Alive` node and verify the next sweep activates a replacement there.

## P3-1 [Fixed] Cancelling the last waiter can leave a dead gate entry

**Where:** `store/stream_gate.rs:34-47, 78-96, 209-228`.

`StreamPermit::drop` skips removal while another strong reference exists. A waiting `acquire` future owns such a reference but has no permit yet. If cancelled after the holder releases the mutex and before the waiter resumes, it drops the final strong reference without pruning the shard. The dead `Weak` remains until the same stream ID is used again or the gate is dropped.

**Reproduced:** Acquire a permit, poll a second acquisition once to `Pending`, drop the holder, then drop the waiting future without polling it again. `active_entries()` returned **1**, expected **0**.

**Fix direction:** Share an RAII cleanup guard between acquisition and the resulting permit. Ensure cancellation releases the waiter's strong reference before checking the shard for removal. Share the lookup and cleanup logic with `try_acquire`.

**Regression test:** Use the deterministic poll/drop sequence above without sleeps. Repeat across distinct stream IDs and assert the map returns to zero entries.

**Correction to the [earlier review](archive/stream-gate-issues-grok.md):** `try_lock_owned(self: Arc<Self>)` consumes the `Arc`; the earlier claim that the local variable kept it alive in the error arm was incorrect. This finding concerns cancellation of an asynchronous `acquire`, not failure of `try_acquire`.

## Verification and follow-up

- `cargo fmt --all -- --check` and `git diff --check` passed.
- All 34 StreamManager unit tests, 2 Raft conformance tests, and the three-node Raft failover and snapshot recovery test passed.
- Separate diagnostic checks reproduced all four findings. The handoff check simulated independent leaders, not a live election. The checks are not committed regression tests. MySQL integration tests were not rerun.
- For maintainability, remove obsolete activation-claim owner and lease fields once their remaining diagnostic consumers are updated. Keep the per-axis version checks used for handoff safety.
