# Review: Lock-Free Single-Writer Stream Pipeline

Commit reviewed:

- `8927495da6442242fdca6b1025d747448aa99194` — perf(extent-node): lock-free single-writer stream pipeline, AckQueue, and DownstreamPool

Scope: `StreamWriterCell` / `LeaderGuard` / `OwnedLeaderGuard` in `components/extent-node/src/stream/pipeline.rs`, follower draining in `components/extent-node/src/store/append/drain.rs`, Secondary `Forward*` entry in `store/forward.rs`, lock-free `AckQueue`, and `DownstreamPool`. Design note: `docs/pipeline.md`.

The uncontended pipeline is sound. `try_acquire_leader` `fetch_add`s, one queued job matches one increment, `finish` / `release_own_slots` runs before `drain_follower_jobs_on_stream`, and `Acquire` / `Release` on `in_flight` publishes the previous writer's `UnsafeCell` stores to the next leader. `AckQueue` watermark handoff and `DownstreamPool`'s cold-path creation lock close the races they introduce. Production ExtentNode uses `deferred(true)`, so client appends carry a `response_tx`.

Do not merge until PL-001 and PL-002 are fixed. A panic on the inline leader, or an aborted connection task mid-drain, either wedges that stream forever or discards other connections' queued appends and panics the admin waiter.

Reviewed by reading `8927495`. The suites cited in the commit message were not re-run.

## What holds up

- Idle `prev == 0` executes on the caller's stack and releases with `fetch_sub(Release)`. The next `fetch_add(Acquire)` is a read-modify-write on the same atomic, so it observes that store and the `StreamWriterState` writes that happened-before it.
- Contended Primary appends and Secondary forwards enqueue exactly one `StreamJob` per `fetch_add(1)`. `handle_append_batch_inner` `fetch_add`s `batch_len` and pushes that many jobs.
- `drain_follower_jobs_on_stream` drains `admin_rx` before `job_rx`, yields while `in_flight > 0` and both channels are empty, and calls `disarm_idle` only after an `Acquire` load shows `0`.
- `AckQueue::update_watermark` sends the `AckCtrl` before `fetch_add`. If the active drainer has already released, `prev == 0` and the sender becomes the drainer and applies the queued watermark. Timeout expiry still runs inside `drain_quorum_with_max_expired`, including on the watermark drainer.
- `DownstreamPool::get_or_create_sender` publishes the new map only while `ColdSpinGuard` is held, so two cold creates of the same `(addr, shard)` do not drop a writer.

## Summary

| ID | Severity | Area | Title |
|----|----------|------|-------|
| PL-001 | High | `LeaderGuard` | Dropping the inline guard releases the token and leaves followers queued |
| PL-002 | High | `OwnedLeaderGuard` | Cancellation recovery discards queued work, and the admin waiter panics |
| PL-003 | Low | Follower drain | The job loop is correct only while `job_cursor` stays 0 |

---

## PL-001 — Dropping the inline guard releases the token and leaves followers queued

**Severity:** High (one panic in the inline append wedges that stream for the rest of the process)

**Locations:**

- `components/extent-node/src/stream/pipeline.rs` — `LeaderGuard::drop`
- `components/extent-node/src/stream.rs` — `Stream::try_acquire_leader`
- `docs/pipeline.md` — claims `LeaderGuard::drop` spawns a recovery drain

### Root cause

`try_acquire_leader` always `fetch_add`s. A follower that observes `prev > 0` pushes one item to `job_tx` or `admin_tx` and waits. The inline leader is a `LeaderGuard`. Its destructor only subtracts its own slots:

```rust
impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if self.active && self.owned_slots > 0 {
            let slots = self.owned_slots;
            self.owned_slots = 0;
            self.active = false;
            self.stream
                .writer_cell
                .in_flight
                .fetch_sub(slots, Ordering::Release);
        }
    }
}
```

`finish` and `into_owned` set `active = false` before returning, so this `Drop` is a no-op on the success path. It runs when the guard is dropped any other way, including a panic inside `with_state_mut`. Followers already counted in `in_flight` stay above 0. Nobody holds a guard, and nobody drains `job_rx` / `admin_tx`.

`docs/pipeline.md` says `LeaderGuard::drop` spawns a Tokio task that drains `in_flight` back to 0. That spawn is on `OwnedLeaderGuard::drop` (PL-002), and it does not run the jobs.

### How it happens

1. Connection A is the inline leader (`in_flight` went `0 -> 1`) and is inside `do_append_*`.
2. Connection B `fetch_add`s, sees `prev > 0`, and sends `StreamJob::Append` (or a `StreamOps` for seal / register / flush).
3. A's append panics. `LeaderGuard::drop` does `fetch_sub(1)`. `in_flight` is still `>= 1`.
4. The next append also sees `prev > 0` and queues. The queue is never read.

### Impact

That stream accepts no further append, forward, or admin op. Other streams on the process keep running. A restart is the only recovery. The workspace tests do not panic inside `with_state_mut` while a follower is queued.

### Fix

If `Drop` observes `in_flight > 0` after releasing `owned_slots`, spawn the same drainer `drain_follower_jobs_on_stream` uses, and answer every queued oneshot. Do not subtract the token and return. Add a test that panics inside `with_state_mut` after a second task has queued an append: a later append on that stream must complete.

---

## PL-002 — Cancellation recovery discards queued work, and the admin waiter panics

**Severity:** High (aborting the leader's connection task drops other clients' appends on that stream and panics a queued seal, register, or flush)

**Locations:**

- `components/extent-node/src/stream/pipeline.rs` — `OwnedLeaderGuard::drop`
- `components/extent-node/src/store/append/drain.rs` — `submit_stream_op_inline`
- `components/server/src/handler.rs` — connection tasks live in a `JoinSet` that shutdown aborts

### Root cause

`OwnedLeaderGuard` is held across `drain_follower_jobs_on_stream`, which `.await`s `yield_now` while a follower has incremented `in_flight` but has not pushed yet. Server shutdown aborts connection tasks. `Drop` then spawns:

```rust
while stream.admin_rx().try_recv().is_ok() {
    drained += 1;
}
while stream.job_rx().try_recv().is_ok() {
    drained += 1;
}
// fetch_sub(drained) and repeat until in_flight == 0
```

`try_recv().is_ok()` drops the `StreamOps` or `StreamJob`. The task never calls `with_state_mut`, so the append or seal is not applied. Dropping `AppendJob` drops its `response_tx` clone. The client connection's sender is a separate clone, so the client is not woken. The ack is never sent. Dropping `StreamOps` drops the oneshot. The waiter is:

```rust
reply_rx
    .await
    .expect("stream leader always executes queued admin ops")
```

A closed oneshot makes that `expect` panic. The comment on `OwnedLeaderGuard::drop` says blocked callers receive cancellation. Admin callers abort the task instead.

The recovery loop does return `in_flight` to 0 once it has discarded everything queued, so this path does not wedge the stream the way PL-001 does. Work that arrived during the recovery window is discarded with it, because those callers observed `prev > 0` and queued instead of becoming the leader.

### How it happens

1. Connection A finishes its own append, `finish` transfers an `OwnedLeaderGuard`, and A enters `drain_follower_jobs_on_stream`.
2. Connection B has queued an append. A seal or `MarkExtentFlushed` has queued a `StreamOps` and is waiting on the oneshot.
3. Shutdown aborts A's connection task (`JoinSet::abort_all` on the server, or any other drop of the drain future).
4. The recovery task drops B's `AppendJob` and the `StreamOps`. B's data is not written and B gets no ack. The seal or flush task panics on `expect`.

A normal client disconnect does not hit this. The read loop awaits `handle_append` to completion. It does not abort the handler when the peer closes. Shutdown abort, and any other drop of the drain future, does.

### Impact

One cancelled leader fails every op that was queued behind it on that stream. Appends are fail-closed (not written, not acked) but the client waits until its own timeout. Admin ops take down the waiting task. `docs/pipeline.md` describes this `Drop` as draining leadership so queued `StreamOps` never hang. They hang or panic.

### Fix

Run the real admin-then-job drain from the recovery task, or fail each item explicitly: send an error on `AppendJob.response_tx`, and send an error on the `StreamOps` oneshot. Change `submit_stream_op_inline` to return that error instead of `expect`. Add a test that drops `OwnedLeaderGuard` while an admin op is in `admin_tx`. The waiter must return, and a later append must still commit.

---

## PL-003 — The job loop is correct only while `job_cursor` stays 0

**Severity:** Low (quadratic drain, and a one-line edit skips jobs)

**Locations:**

- `components/extent-node/src/store/append/drain.rs` — `drain_follower_jobs_on_stream`, the loop under "Phase 2"

### Root cause

```rust
let job_cursor = 0usize;
while job_cursor < jobs.len() {
    match jobs.remove(0) {
        StreamJob::Forward(fwd) => { /* flush append_run, then execute_forward_job */ }
        StreamJob::Append(aj) => append_run.push(aj),
    }
    let _ = job_cursor;
}
```

`job_cursor` never changes, so the condition is `jobs` non-empty. FIFO order is preserved. `Vec::remove(0)` is `O(n)` per job, so a drained batch of `N` jobs is `O(N²)`. The comment says to keep the cursor at 0. Incrementing it later would skip every other job and leave those appends unapplied while `complete_drained` still subtracts the original `jobs_len`.

### How it happens

A contended burst drains hundreds or thousands of `StreamJob`s in one `with_state_mut`. Each `remove(0)` shifts the tail. Correctness holds. The cost sits on the single writer, which is the thread every other append on that stream is waiting for.

### Fix

Drain by index, or `std::mem::take` the vec and iterate it. Delete `job_cursor`.

---

## Test gaps

These are the cases the current extent-node suites do not lock in. They correspond to PL-001 and PL-002.

- Panic inside `LeaderGuard::with_state_mut` after another task has `fetch_add`ed and pushed a `StreamJob`. A later append on that stream must complete.
- Drop `OwnedLeaderGuard` while `admin_tx` holds a `StreamOps`. `submit_stream_op_inline` must return an error, not panic, and a later append must commit.
- Drop `OwnedLeaderGuard` while `job_tx` holds an `AppendJob` with `response_tx`. The sender must receive an explicit error frame, not silence.
